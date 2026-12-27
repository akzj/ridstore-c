/* Check a history of overlapping calls against the order returned by Commit.
 * The two shared records always change together to a unique new value. */
#include "ridstore.h"
#include "live_count.h"
#include <assert.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#ifdef NDEBUG
#error "Concurrent tests require assertions"
#endif
#define OK(expr) assert((expr) == RS_OK)
enum { WRITERS = 4, READERS = 3, SAMPLES = 256, FIRST_MARK = 3, COLD = FIRST_MARK + WRITERS };
typedef struct {
    unsigned start, end;
    uint64_t value;
} call;
typedef struct {
    call span;
    rs_token *condition;
    uint64_t marker, seq;
    rs_result rc;
} job;
typedef struct {
    call samples[SAMPLES];
    unsigned count;
} history;
static rs_store *s;
static atomic_uint ready, clock_tick;
static atomic_bool go, done, frozen;
static atomic_bool pinned, moving, resume_read, resume_move;
static _Thread_local bool slow_reader, slow_gc, slow_checkpoint;
static unsigned reads, commits, conflicts, retired, moves;

static void wait_flag(atomic_bool *flag) {
    while (!*flag)
        nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
}
void rs_test_point(const char *where) {
    if (!strcmp(where, "after-relocation-commit"))
        moves++;
    if (slow_checkpoint && !strcmp(where, "frozen")) {
        frozen = true;
        wait_flag(&done);
    }
    if (slow_reader && !strcmp(where, "reader-pinned")) {
        pinned = true;
        wait_flag(&resume_read);
    }
    if (slow_gc && !strcmp(where, "before-relocation-commit")) {
        moving = true;
        wait_flag(&resume_move);
    }
}
bool rs_test_fail(const char *where) {
    (void)where;
    return false;
}
static uint64_t get(uint64_t id, rs_token *token) {
    uint64_t value;
    size_t n = sizeof value;
    OK(rs_get(s, id, &value, &n, token));
    assert(n == sizeof value);
    return value;
}
static rs_stats stats(void) {
    rs_stats st;
    OK(rs_status(s, &st));
    assert(!st.maintenance_error);
    return st;
}
static void setup(void) {
    rs_batch *b;
    uint64_t first, zero = 0;
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, COLD, &first));
    assert(first == 1);
    /* Fill segment one with both reservations, a hot and a cold value
     * and an obsolete Put. The first GC must copy both live values. */
    OK(rs_put(b, 1, &zero, sizeof zero));
    OK(rs_put(b, COLD, &zero, sizeof zero));
    unsigned char pad[112] = {0};
    OK(rs_put(b, 2, pad, sizeof pad));
    for (unsigned i = 2; i < COLD; i++)
        OK(rs_put(b, i, &zero, sizeof zero));
    OK(rs_commit(b, NULL));
    assert(stats().commit_seq == 1);
}
static void *writer(void *arg) {
    job *j = arg;
    rs_batch *b;
    OK(rs_begin(s, &b));
    for (unsigned id = 1; id <= 2; id++)
        OK(rs_put(b, id, &j->span.value, sizeof(uint64_t)));
    OK(rs_put(b, j->marker, &j->span.value, sizeof(uint64_t)));
    if (j->condition)
        OK(rs_expect(b, 1, j->condition));
    OK(rs_batch_wait(b));
    ready++;
    wait_flag(&go);
    j->span.start = clock_tick++;
    j->rc = rs_commit(b, &j->seq);
    j->span.end = clock_tick++;
    return NULL;
}
static void *reader(void *arg) {
    history *h = arg;
    ready++;
    wait_flag(&go);
    do {
        call *c = &h->samples[h->count++];
        c->start = clock_tick++;
        c->value = get(1 + (h->count % 2), NULL);
        c->end = clock_tick++;
    } while (!done && h->count < SAMPLES);
    return NULL;
}
static void *old_reader(void *arg) {
    (void)arg;
    slow_reader = true;
    assert(get(1, NULL) == 0);
    return NULL;
}
static void *maintain(void *arg) {
    unsigned round = *(unsigned *)arg;
    if (round % 2) {
        slow_checkpoint = true;
        OK(rs_checkpoint(s));
    } else {
        if (round)
            wait_flag(&go);
        slow_gc = !round;
        uint32_t id;
        rs_result rc = rs_compact(s, &id);
        assert((rc == RS_OK && id) || (rc == RS_NOT_FOUND && !id));
        if (!round)
            assert(id == 1);
        if (id)
            retired++;
    }
    return NULL;
}

/* Rank 0 is the prior value. An observation of rank k must occur after
 * commit k starts and before any higher-ranked operation finishes.
 * Encode starts as upper bounds and ends as lower bounds. */
typedef struct {
    unsigned upper, lower;
} event;
static bool consistent(const event *events, unsigned n) {
    unsigned floor = 0;
    for (unsigned i = 0; i < n; i++) {
        if (events[i].upper < floor)
            return false;
        if (events[i].lower > floor)
            floor = events[i].lower;
    }
    return true;
}
static void check_bounds(void) {
    /* A read may finish with the old version after an overlapping commit. */
    const event overlapping[] = {{0, 0}, {0, 0}, {WRITERS, 1}, {WRITERS, 0}};
    const event stale[] = {{0, 0}, {WRITERS, 1}, {0, 0}, {WRITERS, 0}};
    const event premature[] = {{1, 0}, {WRITERS, 1}, {0, 0}, {WRITERS, 1}};
    assert(consistent(overlapping, 4));
    assert(!consistent(stale, 4));
    assert(!consistent(premature, 4));
}
static uint64_t check_history(job *jobs, history *logs, uint64_t old, uint64_t *markers,
                              uint64_t base, unsigned internal, bool conditional) {
    event events[2 * (WRITERS + READERS * SAMPLES)];
    unsigned n = clock_tick;
    assert(n <= sizeof events / sizeof *events);
    for (unsigned i = 0; i < n; i++)
        events[i] = (event){WRITERS, 0};
    uint64_t values[WRITERS + 1] = {old};
    unsigned successes = 0;
    for (unsigned i = 0; i < WRITERS; i++) {
        job *j = &jobs[i];
        if (j->rc == RS_CONFLICT) {
            assert(conditional);
            /* All contenders observed the same token. A conflict needs
             * a winning commit to have started before the rejection. */
            events[j->span.end].lower = 1;
            conflicts++;
            continue;
        }
        OK(j->rc);
        /* A successful GC can consume a sequence number anywhere in this
         * round. Compress only the business commits into visible ranks. */
        assert(j->seq > base && j->seq <= base + (conditional ? 1 : WRITERS) + internal);
        unsigned rank = 1;
        for (unsigned k = 0; k < WRITERS; k++)
            if (jobs[k].rc == RS_OK && jobs[k].seq < j->seq)
                rank++;
        assert(!values[rank]);
        values[rank] = markers[i] = j->span.value;
        events[j->span.start].upper = rank - 1;
        events[j->span.end].lower = rank;
        successes++;
    }
    assert(successes == (conditional ? 1 : WRITERS));
    for (unsigned i = 1; i <= successes; i++)
        assert(values[i]);
    commits += successes;
    for (unsigned i = 0; i < READERS; i++) {
        reads += logs[i].count;
        for (unsigned k = 0; k < logs[i].count; k++) {
            call c = logs[i].samples[k];
            unsigned rank = 0;
            while (rank <= successes && values[rank] != c.value)
                rank++;
            assert(rank <= successes);
            events[c.start].upper = rank;
            events[c.end].lower = rank;
        }
    }
    assert(consistent(events, n));
    return values[successes];
}
static void audit(uint64_t value, const uint64_t *markers, uint64_t seq, unsigned batches) {
    assert(get(1, NULL) == value && get(2, NULL) == value && get(COLD, NULL) == 0);
    for (unsigned i = 0; i < WRITERS; i++)
        assert(get(FIRST_MARK + i, NULL) == markers[i]);
    rs_stats st = stats();
    assert(st.commit_seq == seq && count_live(s) == COLD && st.open_batches == batches &&
           (batches || !st.pinned_segments));
}
static void run_round(unsigned round, uint64_t *value, uint64_t *markers, uint64_t *seq) {
    rs_token token;
    assert(get(1, &token) == *value);
    pthread_t old, maintenance, clients[WRITERS], observers[READERS];
    job jobs[WRITERS] = {0};
    history logs[READERS] = {0};
    unsigned prior_moves = moves;
    ready = clock_tick = 0;
    frozen = false;
    done = go = false;
    if (!round) {
        assert(!pthread_create(&old, NULL, old_reader, NULL));
        wait_flag(&pinned);
    }
    assert(!pthread_create(&maintenance, NULL, maintain, &round));
    if (!round)
        wait_flag(&moving);
    if (round % 2)
        wait_flag(&frozen);
    for (unsigned i = 0; i < WRITERS; i++) {
        jobs[i].span.value = 1 + round * WRITERS + i;
        jobs[i].marker = FIRST_MARK + i;
        jobs[i].condition = round % 2 ? &token : NULL;
        assert(!pthread_create(&clients[i], NULL, writer, &jobs[i]));
    }
    for (unsigned i = 0; i < READERS; i++)
        assert(!pthread_create(&observers[i], NULL, reader, &logs[i]));
    while (ready < WRITERS + READERS)
        nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
    audit(*value, markers, *seq, WRITERS + (!round)); /* staged writes must still be invisible */
    go = true;
    for (unsigned i = 0; i < WRITERS; i++)
        assert(!pthread_join(clients[i], NULL));
    done = true;
    for (unsigned i = 0; i < READERS; i++)
        assert(!pthread_join(observers[i], NULL));
    resume_move = true;
    assert(!pthread_join(maintenance, NULL));
    if (!round) {
        assert(access("db/seg-00000001", F_OK) != 0 && errno == ENOENT);
        resume_read = true;
        assert(!pthread_join(old, NULL));
    }
    unsigned internal = moves - prior_moves;
    if (!round)
        assert(internal == 1);
    *value = check_history(jobs, logs, *value, markers, *seq, internal, round % 2);
    *seq += (round % 2 ? 1 : WRITERS) + internal;
    audit(*value, markers, *seq, 0);
}
int main(int argc, char **argv) {
    assert(argc == 3 && !chdir(argv[1]));
    check_bounds();
    char *end;
    unsigned long rounds = strtoul(argv[2], &end, 10);
    assert(!*end && rounds >= 2 && rounds <= 1000);
    alarm(90);
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.max_open_segments = 8;
    OK(rs_create_ex("db", &o, &s));
    setup();
    uint64_t value = 0, markers[WRITERS] = {0}, seq = 1;
    for (unsigned i = 0; i < rounds; i++)
        run_round(i, &value, markers, &seq);
    OK(rs_close(s));
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &o, &s));
    audit(value, markers, seq, 0);
    OK(rs_close(s));
    printf("concurrent PASS rounds=%lu commits=%u conflicts=%u reads=%u retired=%u moves=%u\n",
           rounds, commits, conflicts, reads, retired, moves);
}
