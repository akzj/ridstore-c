#include "blink.h"
#include <assert.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#define OK(expr) do { rs_result rc_ = (expr); if (rc_) { \
    fprintf(stderr, "line %d, %s returned %d\n", __LINE__, #expr, rc_); abort(); \
} } while (0)

enum { N = 1024, THREADS = 4, INCREMENTS = 48 };
static bool present[N];
static uint64_t values[N];
static rs_options options;
static _Thread_local const char *pause_at;
static _Thread_local bool crash_staged;
static atomic_bool waiting, resume;
static atomic_uint conflicts, lateral;

void blink_test_point(const char *event, unsigned level) {
    (void)level;
    if (!strcmp(event, "conflict"))
        conflicts++;
    if (!strcmp(event, "right"))
        lateral++;
    if (pause_at && !strcmp(event, pause_at)) {
        pause_at = NULL;
        waiting = true;
        while (!resume)
            sched_yield();
    }
}

void blink_test_staged(rs_store *s, rs_batch *b) {
    if (crash_staged) {
        OK(rs_batch_wait(b));
        OK(rs_checkpoint(s)); /* Persist the staged PUTs without a Commit. */
        _exit(71);
    }
}

static void put(rs_store *s, unsigned key, uint64_t value) {
    OK(blink_put(s, key, value));
    present[key] = true;
    values[key] = value;
}

typedef struct {
    unsigned next, end;
} cursor;

static rs_result visit(void *arg, uint64_t key, uint64_t value) {
    cursor *c = arg;
    while (c->next <= c->end && !present[c->next])
        c->next++;
    assert(c->next <= c->end && key == c->next && value == values[key]);
    c->next++;
    return RS_OK;
}

static void range(rs_store *s, unsigned lo, unsigned hi) {
    cursor c = {lo, hi};
    OK(blink_scan(s, lo, hi, visit, &c));
    while (c.next <= hi) {
        assert(!present[c.next]);
        c.next++;
    }
}

static blink_stats audit(rs_store *s) {
    blink_stats st;
    OK(blink_check(s, &st));
    unsigned keys = 0;
    for (unsigned i = 0; i < N; i++) {
        uint64_t v;
        rs_result e = blink_get(s, i, &v);
        if (present[i]) {
            assert(!e && v == values[i]);
            keys++;
        } else {
            assert(e == RS_NOT_FOUND);
        }
    }
    assert(st.keys == keys);
    range(s, 0, N - 1);
    for (unsigned i = 0; i < N - 100; i += 37)
        range(s, i, i + 99);
    return st;
}

static rs_store *reopen(const char *path) {
    rs_store *s;
    OK(rs_verify(path));
    OK(rs_open_ex(path, &options, &s));
    audit(s);
    return s;
}

static void *stale_reader(void *arg) {
    pause_at = "down";
    uint64_t v;
    OK(blink_get(arg, 22, &v));
    assert(v == 22);
    return NULL;
}

static void *stale_writer(void *arg) {
    pause_at = "prepared";
    OK(blink_inc(arg, 0));
    return NULL;
}

static void interleave(rs_store *s, void *(*worker)(void *)) {
    pthread_t thread;
    waiting = resume = false;
    assert(!pthread_create(&thread, NULL, worker, s));
    while (!waiting)
        sched_yield();
    if (worker == stale_reader)
        put(s, 23, 23); /* Split the leaf after the reader chose it. */
    else
        OK(blink_inc(s, 0));
    resume = true;
    assert(!pthread_join(thread, NULL));
}

static void split_recovery(void) {
    rs_store *s;
    OK(rs_create_ex("tree", &options, &s));
    OK(blink_init(s));
    for (unsigned i = 0; i < 23; i++)
        put(s, i, i);
    interleave(s, stale_reader);
    assert(lateral);
    interleave(s, stale_writer);
    assert(conflicts == 1);
    values[0] += 2;
    for (unsigned i = 24; i < 127; i++)
        put(s, i, i);
    assert(audit(s).height == 2);
    OK(rs_checkpoint(s));
    OK(rs_close(s));

    /* Key 127 splits both the last leaf and the full root. Never fork
     * with an open store. The child deliberately skips rs_close. */
    for (unsigned committed = 0; committed < 2; committed++) {
        pid_t child = fork();
        assert(child >= 0);
        if (!child) {
            OK(rs_open_ex("tree", &options, &s));
            crash_staged = !committed;
            OK(blink_put(s, 127, 127));
            _exit(72);
        }
        int status;
        assert(waitpid(child, &status, 0) == child && WIFEXITED(status));
        assert(WEXITSTATUS(status) == 71 + (int)committed);
        present[127] = committed;
        values[127] = 127;
        s = reopen("tree");
        blink_stats st;
        OK(blink_check(s, &st));
        assert(st.height == 2 + committed);
        OK(rs_close(s));
    }
}

typedef struct {
    rs_store *s;
    unsigned lane;
} job;
static void *writer(void *arg) {
    job *j = arg;
    for (unsigned i = j->lane; i < N; i += THREADS) {
        unsigned key = (i * 317) % N;
        if (key >= 128)
            OK(blink_put(j->s, key, key * 3));
    }
    for (unsigned i = 0; i < INCREMENTS; i++)
        OK(blink_inc(j->s, 0));
    return NULL;
}

static void exercise(const char *backend) {
    rs_store *s = reopen("tree");
    pthread_t threads[THREADS];
    job jobs[THREADS];
    for (unsigned i = 0; i < THREADS; i++) {
        jobs[i] = (job){s, i};
        assert(!pthread_create(&threads[i], NULL, writer, &jobs[i]));
    }
    for (unsigned i = 0; i < THREADS; i++)
        assert(!pthread_join(threads[i], NULL));
    values[0] += THREADS * INCREMENTS;
    for (unsigned i = 128; i < N; i++) {
        present[i] = true;
        values[i] = i * 3;
    }
    audit(s);
    OK(blink_put(s, UINT64_MAX, UINT64_MAX));
    assert(blink_inc(s, UINT64_MAX) == RS_LIMIT);
    uint64_t v;
    OK(blink_get(s, UINT64_MAX, &v));
    assert(v == UINT64_MAX);
    OK(blink_delete(s, UINT64_MAX));
    assert(blink_delete(s, UINT64_MAX) == RS_NOT_FOUND);
    for (unsigned i = 0; i < N; i++) {
        if (i < 128 || i % 3 == 0) {
            OK(blink_delete(s, i));
            present[i] = false;
        }
    }
    audit(s);
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    s = reopen("tree");
    for (unsigned i = 0; i < 128; i += 2)
        put(s, i, UINT64_MAX - i);
    audit(s);
    OK(rs_checkpoint(s));
    rs_stats st;
    OK(rs_status(s, &st));
    unsigned sealed = st.sealed_segments;
    assert(sealed && !st.gc_copy_bytes);
    for (unsigned i = 0; i < sealed && !st.gc_copy_bytes; i++) {
        uint32_t retired;
        OK(rs_compact(s, &retired));
        assert(retired);
        OK(rs_status(s, &st));
    }
    assert(st.gc_copy_bytes && st.reclaimed_segments && !st.pinned_segments && !st.open_batches);
    audit(s);
    OK(rs_close(s));
    s = reopen("tree");
    blink_stats tree;
    OK(blink_check(s, &tree));
    printf("PASS %s height=%u pages=%" PRIu64 " keys=%" PRIu64 " conflicts=%u "
           "retired=%" PRIu64 " copied=%" PRIu64 " crash_cases=2\n",
           backend, tree.height, tree.pages, tree.keys, atomic_load(&conflicts),
           st.reclaimed_segments, st.gc_copy_bytes);
    OK(rs_close(s));
}

int main(int argc, char **argv) {
    assert(argc == 3 && !chdir(argv[1]));
    options = rs_defaults();
    options.maintenance_ms = 0;
    options.mapping_cache_bytes = 65536;
    split_recovery();
    exercise(argv[2]);
}
