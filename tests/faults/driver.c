#include "../live_count.h"
#include "ridstore.h"
#include "inject.h"
#if defined(RSI_RADIX) || defined(RSI_LSM)
#include "mapping/runs.h"
#endif
#include <assert.h>
#include <stdio.h>
#include <pthread.h>
#include <time.h>

#ifdef NDEBUG
#error "Fault tests require assertions"
#endif
#define OK(expr) assert((expr) == RS_OK)
static rs_store *s;
static rs_options options;
static char path[40];
static unsigned serial, injections;
static rs_batch *begin(void) {
    rs_batch *b;
    OK(rs_begin(s, &b));
    return b;
}
static void update(char v, uint64_t seq) {
    rs_batch *b = begin();
    OK(rs_put(b, 1, &v, 1));
    uint64_t actual;
    OK(rs_commit(b, &actual));
    assert(actual == seq);
}
static void audit(char v, bool deleted, uint64_t seq) {
    rs_stats st;
    OK(rs_status(s, &st));
    assert(!st.open_batches && !st.pinned_segments && st.commit_seq == seq);
    assert(count_live(s) == (deleted ? 1u : 2u));
    char c;
    size_t n = 1;
    OK(rs_get(s, 1, &c, &n, NULL));
    assert(n == 1 && c == v);
    rs_result rc = rs_get(s, 2, &c, &n, NULL);
    if (deleted)
        assert(rc == RS_NOT_FOUND);
    else
        assert(rc == RS_OK && n == 1 && c == 'b');
}
static void close_store(rs_result expected) {
    assert(rs_close(s) == expected);
    s = NULL;
    balanced();
}
static void reopen(void) {
    OK(rs_open_ex(path, &options, &s));
}
/* Snapshot plus a later commit that references a Put in the preceding
 * segment. RID 2 still lives only in the snapshot. */
static void fixture(void) {
    snprintf(path, sizeof path, "db-%u", ++serial);
    OK(rs_create_ex(path, &options, &s));
    rs_batch *b = begin();
    uint64_t first;
    OK(rs_allocate_range(b, 2, &first));
    assert(first == 1);
    OK(rs_put(b, 1, "a", 1));
    OK(rs_put(b, 2, "b", 1));
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    update('c', 2);
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.active_segment == 2 && st.covered_seq == 1);
}
static void stopped(void) {
    rs_batch *b = NULL;
    assert(rs_begin(s, &b) == RS_IO && !b);
    assert(rs_checkpoint(s) == RS_IO);
    char c;
    size_t n = 1;
    assert(rs_get(s, 1, &c, &n, NULL) == RS_IO);
    close_store(RS_IO);
}
static void verify(void) {
    OK(rs_verify(path));
    balanced();
}
/* Prove both continued service and durability of the next successful write. */
static void resume_store(char v, bool deleted, uint64_t seq) {
    audit(v, deleted, seq);
    update('z', seq + 1);
    OK(rs_checkpoint(s));
    close_store(RS_OK);
    verify();
    reopen();
    audit('z', deleted, seq + 1);
    close_store(RS_OK);
}
static rs_result expected(enum fault kind) {
    if (kind == ALLOC)
        return RS_NOMEM;
    if (kind == FULL)
        return RS_NO_SPACE;
    return RS_IO;
}
static bool recovery(enum fault kind, unsigned nth, bool offline) {
    fixture();
    close_store(RS_OK);
    arm(kind, nth);
    rs_result rc = offline ? rs_verify(path) : rs_open_ex(path, &options, &s);
    bool fired = disarm();
    assert(rc == (fired ? expected(kind) : RS_OK));
    if (!offline && !fired)
        close_store(RS_OK);
    assert(!s);
    balanced();
    verify();
    reopen();
    resume_store('c', false, 2);
    return fired;
}
static bool checkpoint(enum fault kind, unsigned nth) {
    fixture();
#if defined(RSI_RADIX) || defined(RSI_LSM)
    /* Incremental LSM flush performs no reads. Exercise the full merge
     * with a live ancestor, including errors after opening the new file. */
    if (kind == READ)
        for (unsigned i = 1; i < MAX_RUNS; i++)
            OK(rs_checkpoint(s));
#endif
    arm(kind, nth);
    rs_result rc = rs_checkpoint(s);
    bool fired = disarm();
    assert(rc == (fired ? expected(kind) : RS_OK));
    /* Preparation failures before freezing leave the old state usable. */
    if (fired && kind != FULL && !(kind == ALLOC && !frozen())) {
        stopped();
        reopen();
    }
    resume_store('c', false, 2);
    return fired;
}
static bool rotate(enum fault kind, unsigned nth) {
    fixture();
    rs_batch *b = begin();
    char value[256] = {0};
    arm(kind, nth);
    OK(rs_put(b, 1, value, sizeof value));
    rs_result rc = rs_batch_wait(b);
    bool fired = disarm();
    assert(rc == (fired ? expected(kind) : RS_OK));
    if (fired && kind != ALLOC) {
        assert(rs_abort(b) == RS_IO);
        stopped();
        reopen();
    } else
        OK(rs_abort(b));
    resume_store('c', false, 2);
    return fired;
}
/* The fixture leaves 240 bytes in segment 2. Fill it exactly, then
 * deny the directory growth needed for the terminal record. */
static void terminal_rotation(bool commit) {
    fixture();
    rs_batch *b = begin();
    uint64_t id = rs_batch_id(b), seq = 999;
    char data[208] = {0};
    OK(rs_put(b, 1, data, sizeof data));
    OK(rs_batch_wait(b));
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.active_segment == 2 && st.log_bytes == 312 + 352);
    arm(ALLOC, 1);
    rs_result e = commit ? rs_commit(b, &seq) : rs_abort(b);
    assert(disarm() && e == RS_NOMEM && seq == 999);
    injections++;
    OK(rs_status(s, &st));
    assert(!st.failure && st.active_segment == 2 && st.commit_seq == 2);
    rs_batch_info info;
    OK(rs_batch_status(s, id, &info));
    assert(info.state == RS_BATCH_ABORTED && !info.commit_seq);
    audit('c', false, 2);
    update('z', 3);
    close_store(RS_OK);
    verify();
    reopen();
    OK(rs_batch_status(s, id, &info));
    assert(info.state == RS_BATCH_EXPIRED && !info.commit_seq);
    audit('z', false, 3);
    close_store(RS_OK);
}

/* A ends exactly at the old segment boundary. B needs a successor.
 * Sync order: new header, directory, old seal, new Commit.
 * Write order: old tail, new header, old seal, new tail. */
enum rotation_fault { DENY_GROWTH, FAIL_SEAL_SYNC, FAIL_NEW_WRITE, FAIL_NEW_SYNC };
static void grouped_rotation(enum rotation_fault fault) {
    fixture();
    rs_batch *a = begin(), *b = begin();
    uint64_t first = rs_batch_id(a), second = rs_batch_id(b);
    rs_commit_group *g;
    OK(rs_commit_group_create(s, 2, &g));
    char pad[80] = {0};
    OK(rs_delete(a, 1)); /* Allocate both mutation arrays before arming ALLOC. */
    OK(rs_put(b, 1, pad, sizeof pad));
    OK(rs_put(b, 1, "e", 1));
    OK(rs_batch_wait(b));
    hold_writer(true);
    OK(rs_put(a, 1, "d", 1));
    wait_writer();
    /* Both commits will be in the next drain. */
    OK(rs_commit_async(a, g));
    OK(rs_commit_async(b, g));
    switch (fault) {
    case DENY_GROWTH: arm(ALLOC, 1); break;
    case FAIL_SEAL_SYNC: arm(SYNC, 3); break;
    case FAIL_NEW_WRITE: arm(WRITE, 4); break;
    case FAIL_NEW_SYNC: arm(SYNC, 4); break;
    }
    hold_writer(false);
    rs_commit_result results[2];
    size_t n;
    OK(rs_commit_wait(g, results, 2, &n));
    assert(disarm() && n == 2);
    injections++;
    bool sealed = fault == FAIL_NEW_WRITE || fault == FAIL_NEW_SYNC;
    bool proven = sealed || fault == DENY_GROWTH;
    rs_result rejected = fault == DENY_GROWTH ? RS_NOMEM : RS_IO;
    assert(results[0].batch_id == first && results[0].result == (proven ? RS_OK : RS_UNKNOWN) &&
           results[0].commit_seq == (proven ? 3u : 0u));
    assert(results[1].batch_id == second && results[1].result == (sealed ? RS_UNKNOWN : rejected) &&
           !results[1].commit_seq);
    OK(rs_commit_group_destroy(g));
    if (fault == DENY_GROWTH) {
        audit('d', false, 3);
        close_store(RS_OK);
    } else {
        rs_stats st;
        assert(rs_status(s, &st) == RS_IO && st.failure == RS_IO);
        assert(st.commit_seq == (proven ? 3u : 2u) && !st.open_batches && !st.pinned_segments);
        stopped();
    }
    reopen();
    rs_batch_info info;
    OK(rs_batch_status(s, first, &info));
    assert(info.state == RS_BATCH_COMMITTED && info.commit_seq == 3);
    OK(rs_batch_status(s, second, &info));
    /* A failed sync leaves a complete new Commit in the OS cache. */
    bool replayed = fault == FAIL_NEW_SYNC;
    assert(info.state == (replayed ? RS_BATCH_COMMITTED : RS_BATCH_EXPIRED));
    assert(info.commit_seq == (replayed ? 4u : 0u));
    resume_store(replayed ? 'e' : 'd', false, replayed ? 4 : 3);
}

static void *reserve_id(void *batch) {
    uint64_t id;
    OK(rs_allocate(batch, &id));
    assert(id > 2);
    return NULL;
}

/* Reopen exhausts the old RID window. Queue A, RESERVE, B in one drain.
 * The successful RESERVE sync proves only A if the later group sync fails. */
static void grouped_reservation(void) {
    fixture();
    close_store(RS_OK);
    reopen();
    rs_batch *a = begin(), *b = begin(), *c = begin();
    rs_commit_group *g;
    OK(rs_commit_group_create(s, 2, &g));
    OK(rs_delete(b, 2));
    OK(rs_batch_wait(b));
    hold_writer(true);
    OK(rs_put(a, 1, "d", 1));
    wait_writer();
    OK(rs_commit_async(a, g));
    pthread_t thread;
    assert(!pthread_create(&thread, NULL, reserve_id, c));
    rs_stats st;
    do {
        OK(rs_status(s, &st));
        if (st.queued_requests == 3)
            break;
        nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
    } while (true);
    OK(rs_commit_async(b, g));
    arm(SYNC, 2);
    hold_writer(false);
    assert(!pthread_join(thread, NULL));
    rs_commit_result results[2];
    size_t n;
    OK(rs_commit_wait(g, results, 2, &n));
    assert(disarm() && n == 2);
    injections++;
    assert(results[0].result == RS_OK && results[0].commit_seq == 3);
    assert(results[1].result == RS_UNKNOWN && !results[1].commit_seq);
    OK(rs_commit_group_destroy(g));
    assert(rs_status(s, &st) == RS_IO && st.commit_seq == 3 && st.active_segment == 2);
    assert(rs_abort(c) == RS_IO);
    stopped();
    reopen();
    resume_store('d', true, 4);
}

static bool compact(enum fault kind, unsigned nth, bool empty) {
    fixture();
    if (empty) {
        rs_batch *b = begin();
        OK(rs_put(b, 1, "c", 1));
        OK(rs_put(b, 2, "b", 1));
        OK(rs_commit(b, NULL));
        OK(rs_checkpoint(s));
    }
    uint32_t retired;
    arm(kind, nth);
    rs_result rc = rs_compact(s, &retired);
    bool fired = disarm();
    if (!fired)
        assert(rc == RS_OK && retired == 1 && relocated() == !empty);
    else {
        assert(!retired);
        assert(rc == (sync_pending() ? RS_UNKNOWN : expected(kind)));
    }
    /* A complete but unsynced relocation Commit is visible on reopen
     * in the page cache. Its logical values must always be unchanged. */
    uint64_t seq = empty ? 3 : 2 + (relocated() || (rc == RS_UNKNOWN && kind == SYNC));
    rs_stats st;
    rs_result status = rs_status(s, &st);
    if (status == RS_IO) {
        assert(fired);
        stopped();
        reopen();
    } else {
        assert(status == RS_OK && rc != RS_UNKNOWN);
        audit('c', false, seq);
        close_store(RS_OK);
        reopen();
    }
    resume_store('c', false, seq);
    return fired;
}
enum phase { OPEN_STORE, VERIFY_STORE, CHECKPOINT, ROTATE, COMPACT, EMPTY };
static const char *const names[] = {"open", "verify", "checkpoint", "rotate", "compact", "empty"};
static void sweep(enum phase phase, enum fault kind) {
    for (unsigned nth = 1; nth <= 128; nth++) {
        bool fired;
        if (getenv("RS_FAULT_TRACE"))
            fprintf(stderr, "%s fault=%d nth=%u\n", names[phase], kind, nth);
        if (phase >= COMPACT)
            fired = compact(kind, nth, phase == EMPTY);
        else if (phase == ROTATE)
            fired = rotate(kind, nth);
        else if (phase == CHECKPOINT)
            fired = checkpoint(kind, nth);
        else
            fired = recovery(kind, nth, phase == VERIFY_STORE);
        if (!fired) {
            assert(nth > 1);
            injections += nth - 1;
            return;
        }
    }
    assert(!"fault sweep exceeded limit");
}
static void transaction(enum fault kind) {
    fixture();
    rs_batch *b = begin();
    OK(rs_put(b, 1, "d", 1));
    OK(rs_delete(b, 2));
    OK(rs_batch_wait(b));
    uint64_t seq = 999;
    arm(kind, 1);
    rs_result rc = rs_commit(b, &seq);
    assert(disarm());
    injections++;
    if (kind == INTERRUPT || kind == SHORT_WRITE) {
        assert(rc == RS_OK && seq == 3);
        close_store(RS_OK);
    } else {
        assert(rc == RS_UNKNOWN && seq == 999);
        stopped();
    }
    reopen();
    /* Failed fsync leaves a complete record in this real filesystem's
     * cache. Failed or partial pwrite leaves no complete Commit. */
    if (kind == SYNC || kind == INTERRUPT || kind == SHORT_WRITE)
        resume_store('d', true, 3);
    else
        resume_store('c', false, 2);
}
static void close_failure(enum fault kind) {
    fixture();
    rs_batch *b = begin();
    OK(rs_put(b, 1, "x", 1));
    OK(rs_abort(b));
    arm(kind, 1);
    close_store(RS_IO);
    assert(disarm());
    injections++;
    reopen();
    resume_store('c', false, 2);
}
/* A denied operation must never append metadata or poison the store. */
static void metadata_pressure(void) {
    fixture();
    rs_stats before, after;
    OK(rs_status(s, &before));
    rs_batch *b = begin();
    arm(FULL, 1);
    OK(rs_delete(b, 2));
    assert(rs_batch_wait(b) == RS_NO_SPACE && disarm());
    assert(rs_commit(b, NULL) == RS_NO_SPACE);
    OK(rs_status(s, &after));
    assert(before.log_bytes == after.log_bytes && before.commit_seq == after.commit_seq);
    b = begin();
    uint64_t bid = rs_batch_id(b);
    OK(rs_put(b, 1, "x", 1));
    OK(rs_batch_wait(b));
    OK(rs_status(s, &before));
    arm(FULL, 1);
    assert(rs_abort(b) == RS_NO_SPACE && disarm());
    rs_batch_info info;
    OK(rs_batch_status(s, bid, &info));
    assert(info.state == RS_BATCH_ABORTED);
    OK(rs_status(s, &after));
    assert(before.log_bytes == after.log_bytes && before.commit_seq == after.commit_seq);
    audit('c', false, 2);
    close_store(RS_OK);
    reopen();
    OK(rs_batch_status(s, bid, &info));
    assert(info.state == RS_BATCH_EXPIRED);
    audit('c', false, 2);
    OK(rs_status(s, &before));
    b = NULL;
    arm(FULL, 1);
    assert(rs_begin(s, &b) == RS_NO_SPACE && !b && disarm());
    OK(rs_status(s, &after));
    assert(before.log_bytes == after.log_bytes);
    b = begin();
    OK(rs_status(s, &before));
    uint64_t id = 42;
    arm(FULL, 1);
    assert(rs_allocate(b, &id) == RS_NO_SPACE && id == 42 && disarm());
    OK(rs_status(s, &after));
    assert(before.log_bytes == after.log_bytes);
    OK(rs_allocate(b, &id));
    assert(id == 1025);
    OK(rs_abort(b));
    injections += 4;
    resume_store('c', false, 2);
}

static void retryable(void) {
    fixture();
    char c;
    size_t n = 1;
    arm(DESCRIPTOR, 1);
    assert(rs_get(s, 2, &c, &n, NULL) == RS_IO && disarm());
    audit('c', false, 2);
    rs_batch *b = begin();
    arm(FULL, 1);
    OK(rs_put(b, 1, "x", 1));
    assert(rs_batch_wait(b) == RS_NO_SPACE && disarm());
    assert(rs_commit(b, NULL) == RS_NO_SPACE);
    audit('c', false, 2);
    OK(rs_checkpoint(s));
    b = begin();
    OK(rs_put(b, 1, "y", 1));
    OK(rs_batch_wait(b));
    arm(ALLOC, 1);
    assert(rs_commit(b, NULL) == RS_NOMEM && disarm());
    injections += 3;
    resume_store('c', false, 2);
}
int main(int argc, char **argv) {
    assert(argc == 2 && !chdir(argv[1]));
    alarm(90);
    options = rs_defaults();
    options.maintenance_ms = 0;
    options.flush_ms = 60000;
    options.buffer_bytes = 4096;
    options.max_open_segments = 1;
    grouped_reservation();
    grouped_rotation(DENY_GROWTH);
    grouped_rotation(FAIL_SEAL_SYNC);
    grouped_rotation(FAIL_NEW_WRITE);
    grouped_rotation(FAIL_NEW_SYNC);
    terminal_rotation(true);
    terminal_rotation(false);
    metadata_pressure();
    retryable();
    close_failure(SYNC);
    close_failure(WRITE);
    transaction(WRITE);
    transaction(PARTIAL);
    transaction(SHORT_WRITE);
    transaction(SYNC);
    transaction(INTERRUPT);
    for (enum phase phase = OPEN_STORE; phase <= EMPTY; phase++) {
        unsigned before = injections;
        if (phase == EMPTY) {
            /* Reusing the cut must not allocate or publish a manifest. */
            assert(!compact(ALLOC, 1, true));
            /* Even an empty source must pass a complete scan. */
            sweep(phase, DESCRIPTOR);
            assert(!compact(WRITE, 1, true));
            assert(!compact(FULL, 1, true));
        } else {
            sweep(phase, ALLOC);
            sweep(phase, DESCRIPTOR);
        }
        if (phase != ROTATE)
            sweep(phase, READ);
        if (phase != VERIFY_STORE)
            sweep(phase, SYNC);
        if (phase >= CHECKPOINT && phase != EMPTY)
            sweep(phase, WRITE);
        if (phase == ROTATE)
            sweep(phase, PARTIAL);
        if (phase == CHECKPOINT || phase == COMPACT)
            sweep(phase, FULL);
        printf("%s: %u injections\n", names[phase], injections - before);
    }
    printf("faults PASS: %u injections, %u stores\n", injections, serial);
}
