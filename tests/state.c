/* Only the reference model survives a worker exit. The parent never opens
 * the store or starts a thread, so each fork gets fresh engine state. */
#include "engine/internal.h"
#include <assert.h>
#include <inttypes.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef NDEBUG
#error "State tests require assertions"
#endif
#define OK(expr) assert((expr) == RS_OK)
/* At most 24 random batches, one initial and one final batch per round. */
enum { MAX_ROUNDS = 32, SLOTS = MAX_ROUNDS * 26 * 3, EXIT_CUT = 73 };
typedef struct {
    uint64_t id;
    uint32_t pattern;
    size_t len;
    bool live;
} value;
typedef struct {
    value rows[SLOTS];
    uint64_t seq;
    uint32_t rng;
    unsigned count, step, commits, conflicts, aborts, deletes, checkpoints, retired, moves;
} model;
typedef struct {
    rs_batch *batch;
    value edits[8];
    unsigned count, allocated;
    bool absent;
} txn;

static model *m;
static rs_store *store;
static _Atomic(const char *) cut;
static const char *const points[] = {"before-commit-sync", "after-commit-sync", "frozen",
                                     "before-install",     "after-rename",      "before-unlink"};

void rs_test_point(const char *where) {
    /* In this single-caller workload every relocation batch has live entries
     * and cannot conflict. Count internal commits independently of rs_status. */
    if (!strcmp(where, "before-relocation-commit")) {
        m->seq++;
        m->moves++;
    }
    const char *target = cut;
    if (target && !strcmp(where, target))
        _exit(EXIT_CUT);
}
bool rs_test_fail(const char *where) {
    (void)where;
    return false;
}

static unsigned pick(unsigned n) {
    uint32_t x = m->rng;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    m->rng = x;
    return x % n;
}
static void fill(value v, unsigned char *buf) {
    for (size_t i = 0; i < v.len; i++)
        buf[i] = (unsigned char)((v.pattern >> (8 * (i % 4))) ^ (i * 37));
}
static void audit(unsigned batches) {
    unsigned live = 0;
    /* The driver is single-threaded with background maintenance disabled. */
    uint32_t count = store->segments.count;
    uint32_t *refs = calloc(count, sizeof *refs);
    assert(refs);
    for (unsigned i = 0; i < m->count; i++) {
        value v = m->rows[i];
        unsigned char expected[256], got[256];
        size_t len = sizeof got;
        rs_token token;
        rs_result rc = rs_get(store, v.id, got, &len, &token);
        if (!v.live) {
            assert(rc == RS_NOT_FOUND);
            continue;
        }
        live++;
        fill(v, expected);
        assert(rc == RS_OK && len == v.len && !memcmp(got, expected, len));
        uint32_t pos = 0;
        while (pos < count && store->segments.entries[pos].id != token.addr >> 32)
            pos++;
        assert(pos < count);
        refs[pos]++;
    }
    for (uint32_t i = 0; i < count; i++)
        assert(store->segments.entries[i].live == refs[i]);
    free(refs);
    rs_stats st;
    OK(rs_status(store, &st));
    assert(st.commit_seq == m->seq && st.live_records == live && st.open_batches == batches);
    assert(!st.maintenance_error && (batches || !st.pinned_segments));
}
static value *row(uint64_t id) {
    for (unsigned i = 0; i < m->count; i++)
        if (m->rows[i].id == id)
            return &m->rows[i];
    abort();
}
static void put(txn *t, value *v) {
    static const size_t sizes[] = {0, 1, 7, 8, 9, 31, 32, 33, 128, 255, 256};
    v->live = true;
    v->pattern = pick(UINT32_MAX);
    v->len = sizes[pick(sizeof sizes / sizeof *sizes)];
    unsigned char buf[256];
    fill(*v, buf);
    OK(rs_put(t->batch, v->id, buf, v->len));
    memset(buf, 0, sizeof buf);
}
static txn prepare(bool fresh) {
    txn t = {0};
    OK(rs_begin(store, &t.batch));
    unsigned pool[SLOTS], n = 0;
    for (unsigned i = 0; i < m->count; i++)
        if (m->rows[i].live)
            pool[n++] = i;
    if (fresh || !n || (n < 16 && !pick(3))) {
        t.allocated = 1 + pick(3);
        uint64_t first;
        OK(rs_allocate_range(t.batch, t.allocated, &first));
        assert(!m->count || first > m->rows[m->count - 1].id);
        for (unsigned i = 0; i < t.allocated; i++) {
            assert(m->count < SLOTS);
            m->rows[m->count++] = (value){.id = first + i};
            value *v = &t.edits[t.count++];
            v->id = first + i;
            put(&t, v);
            OK(rs_expect(t.batch, v->id, NULL));
        }
    }
    unsigned changes = fresh ? 0 : 1 + pick(4);
    while (changes-- && n) {
        unsigned k = pick(n);
        value *v = &t.edits[t.count++];
        *v = m->rows[pool[k]];
        pool[k] = pool[--n];
        if (!pick(3)) {
            v->live = false;
            OK(rs_delete(t.batch, v->id));
        } else
            put(&t, v);
        if (!pick(4))
            put(&t, v);
        if (t.count == 1 && !pick(5)) {
            OK(rs_expect(t.batch, v->id, NULL));
            t.absent = true;
        }
    }
    OK(rs_batch_wait(t.batch));
    return t;
}
static void apply(txn *t) {
    for (unsigned i = 0; i < t->count; i++) {
        value v = t->edits[i];
        *row(v.id) = v;
        if (!v.live)
            m->deletes++;
    }
    m->seq++;
    m->commits++;
}
static void finish(txn *t) {
    if (!pick(5)) {
        OK(rs_abort(t->batch));
        m->aborts++;
        return;
    }
    bool conflict = t->absent && row(t->edits[0].id)->live;
    for (unsigned i = t->allocated; i < t->count; i++)
        if (t->edits[i].live && !row(t->edits[i].id)->live)
            conflict = true;
    uint64_t seq;
    rs_result rc = rs_commit(t->batch, &seq);
    if (conflict) {
        assert(rc == RS_CONFLICT);
        m->conflicts++;
    } else {
        apply(t);
        assert(rc == RS_OK && seq == m->seq);
    }
}
static void compact(void) {
    uint32_t retired;
    rs_result rc = rs_compact(store, &retired);
    if (rc != RS_OK && rc != RS_NOT_FOUND)
        fprintf(stderr, "compact rc=%d moves=%u seq=%" PRIu64 "\n", rc, m->moves, m->seq);
    assert((rc == RS_NOT_FOUND && !retired) || (rc == RS_OK && retired));
    if (retired)
        m->retired++;
}
static void worker(const char *path, unsigned epoch, const char *point) {
    alarm(30);
    rs_options options = rs_defaults();
    options.maintenance_ms = 0;
    options.flush_ms = 60000;
    options.buffer_bytes = 4096;
    if (!epoch)
        OK(rs_create_ex(path, &options, &store));
    else
        OK(rs_open_ex(path, &options, &store));
    audit(0);
    if (!point) {
        OK(rs_close(store));
        OK(rs_verify(path));
        return;
    }
    txn pending = prepare(false);
    unsigned steps = 12 + pick(13);
    for (m->step = 0; m->step < steps; m->step++) {
        switch (pick(8)) {
        case 0:
            OK(rs_checkpoint(store));
            m->checkpoints++;
            break;
        case 1:
            compact();
            break;
        case 2:
            finish(&pending);
            pending = prepare(false);
            break;
        default: {
            txn t = prepare(false);
            audit(2);
            finish(&t);
            break;
        }
        }
        audit(1);
    }
    /* Leave pending uncommitted across every crash. With a buffer larger
     * than one segment, the staged Commit is still in RAM before sync. */
    if (!strcmp(point, "before-commit-sync") || !strcmp(point, "after-commit-sync")) {
        txn t = prepare(true);
        if (!strcmp(point, "after-commit-sync"))
            apply(&t);
        cut = point;
        OK(rs_commit(t.batch, NULL));
    } else if (!strcmp(point, "before-unlink")) {
        /* Manufacture a dead sealed segment even if all prior ones are pinned. */
        rs_batch *dead;
        OK(rs_begin(store, &dead));
        uint64_t first;
        OK(rs_allocate(dead, &first));
        assert(m->count < SLOTS && first > m->rows[m->count - 1].id);
        m->rows[m->count++] = (value){.id = first};
        unsigned char data[256] = {0};
        OK(rs_put(dead, first, data, sizeof data));
        OK(rs_abort(dead));
        cut = point;
        compact();
    } else {
        cut = point;
        OK(rs_checkpoint(store));
    }
    assert(!"missed crash point");
}
int main(int argc, char **argv) {
    assert(argc == 4);
    char *end;
    unsigned long seed = strtoul(argv[2], &end, 10);
    assert(!*end && seed && seed <= UINT32_MAX);
    unsigned long rounds = strtoul(argv[3], &end, 10);
    assert(!*end && rounds && rounds <= MAX_ROUNDS);
    m = mmap(NULL, sizeof *m, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    assert(m != MAP_FAILED);
    m->rng = seed;
    for (unsigned i = 0; i <= rounds; i++) {
        const char *point = i == rounds ? NULL : points[i % (sizeof points / sizeof *points)];
        m->step = 0;
        pid_t pid = fork();
        assert(pid >= 0);
        if (!pid) {
            worker(argv[1], i, point);
            _exit(0);
        }
        int status;
        assert(waitpid(pid, &status, 0) == pid);
        if (!WIFEXITED(status) || WEXITSTATUS(status) != (point ? EXIT_CUT : 0)) {
            fprintf(stderr, "seed=%lu epoch=%u step=%u target=%s status=%d\n", seed, i, m->step,
                    point ? point : "verify", status);
            return 1;
        }
    }
    printf("state PASS seed=%lu crashes=%lu commits=%u conflicts=%u aborts=%u deletes=%u "
           "checkpoints=%u retired=%u moves=%u\n",
           seed, rounds, m->commits, m->conflicts, m->aborts, m->deletes, m->checkpoints,
           m->retired, m->moves);
    munmap(m, sizeof *m);
}
