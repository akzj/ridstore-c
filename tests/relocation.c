#include "ridstore.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/wait.h>

#define OK(x) assert((x) == RS_OK)
enum { LIVE = 129 };
static rs_store *store;
static uint64_t ids[LIVE];
static unsigned groups;
static enum { NORMAL, RACE, CRASH, FAIL } scenario;
static bool fail_read;
static unsigned scans;

bool rs_test_fail(const char *where) {
    if (fail_read && !strcmp(where, "read")) {
        fail_read = false;
        return true;
    }
    return false;
}

void rs_test_point(const char *where) {
    if (!strcmp(where, "gc-source-scan"))
        scans++;
    if (!strcmp(where, "relocation-staged") && scenario == FAIL)
        fail_read = true;
    if (strcmp(where, "before-relocation-commit"))
        return;
    groups++;
    if (scenario == CRASH && groups == 2)
        _exit(42);
    if (scenario != RACE || groups > 2)
        return;
    rs_batch *b;
    OK(rs_begin(store, &b));
    if (groups == 1) {
        OK(rs_put(b, ids[0], "new", 3));
        OK(rs_delete(b, ids[1]));
    } else {
        for (unsigned i = 64; i < 128; i++)
            OK(rs_delete(b, ids[i]));
    }
    OK(rs_commit(b, NULL));
}

static rs_options options(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    return o;
}

static void prepare(void) {
    rs_options o = options();
    OK(rs_create_ex("db", &o, &store));
    rs_batch *b;
    for (unsigned i = 0; i < LIVE; i++) {
        if (i % 64 == 0)
            OK(rs_begin(store, &b));
        OK(rs_allocate(b, &ids[i]));
        /* The last relocation group contains only an empty record. */
        OK(rs_put(b, ids[i], &i, i == LIVE - 1 ? 0 : sizeof i));
        if (i % 64 == 63 || i + 1 == LIVE)
            OK(rs_commit(b, NULL));
    }
    OK(rs_begin(store, &b));
    char pad[4096] = {0};
    for (unsigned i = 0; i < 32; i++)
        OK(rs_put(b, ids[0], pad, sizeof pad));
    OK(rs_abort(b));
    OK(rs_checkpoint(store));
    OK(rs_close(store));
}

static void verify(void) {
    OK(rs_verify("db"));
    rs_options o = options();
    OK(rs_open_ex("db", &o, &store));
    for (unsigned i = 0; i < LIVE; i++) {
        unsigned v;
        size_t n = sizeof v;
        rs_result e = rs_get(store, ids[i], &v, &n, NULL);
        if (scenario == RACE && (i == 1 || (i >= 64 && i < 128))) {
            assert(e == RS_NOT_FOUND);
            continue;
        }
        OK(e);
        if (i == LIVE - 1)
            assert(n == 0);
        else if (scenario == RACE && i == 0)
            assert(n == 3 && !memcmp(&v, "new", 3));
        else
            assert(n == sizeof v && v == i);
    }
    OK(rs_close(store));
}

/* Disabling periodic reclamation must leave automatic checkpoints running. */
static void checkpoint_only(void) {
    rs_options o = options();
    o.maintenance_ms = 5;
    o.disable_segment_gc = 1;
    OK(rs_create_ex("checkpoint-only", &o, &store));
    rs_batch *b;
    uint64_t id;
    char value[4096] = {0};
    OK(rs_begin(store, &b));
    OK(rs_allocate(b, &id));
    for (unsigned i = 0; i < 33; i++)
        OK(rs_put(b, id, value, sizeof value));
    OK(rs_commit(b, NULL));
    rs_stats st;
    for (int i = 0; i < 200; i++) {
        OK(rs_status(store, &st));
        if (st.covered_seq == 1)
            break;
        nanosleep(&(struct timespec){0, 5000000}, NULL);
    }
    OK(rs_set_background_gc(store, 0));
    OK(rs_status(store, &st));
    assert(st.covered_seq == 1 && st.sealed_segments == 1 && !st.gc_scans);
    uint32_t retired;
    OK(rs_compact(store, &retired));
    assert(retired == 1);
    OK(rs_close(store));
    OK(rs_verify("checkpoint-only"));
}

static void measure_once(void) {
    rs_options o = options();
    OK(rs_create_ex("measure", &o, &store));
    assert(rs_set_background_gc(store, 1) == RS_INVALID);
    rs_batch *b;
    uint64_t first;
    char payload[4096] = {0};
    OK(rs_begin(store, &b));
    OK(rs_allocate_range(b, 32, &first));
    for (unsigned i = 0; i < 32; i++)
        OK(rs_put(b, first + i, payload, sizeof payload));
    OK(rs_commit(b, NULL));
    scans = 0;
    for (int i = 0; i < 10; i++)
        assert(rs_compact(store, NULL) == RS_NOT_FOUND);
    assert(scans == 1);
    OK(rs_begin(store, &b));
    for (unsigned i = 0; i < 24; i++)
        OK(rs_delete(b, first + i));
    OK(rs_commit(b, NULL));
    uint32_t retired;
    OK(rs_compact(store, &retired));
    assert(retired == 1 && scans == 4);
    OK(rs_close(store));
    OK(rs_verify("measure"));
}
static void throttle(void) {
    char dir[] = "throttle-XXXXXX";
    assert(mkdtemp(dir) && !chdir(dir));
    prepare();
    rs_options o = options();
    o.maintenance_ms = 10;
    o.disable_segment_gc = 1;
    o.gc_bytes_per_second = 80;
    o.gc_batch_bytes = 40;
    OK(rs_open_ex("db", &o, &store));
    rs_stats st;
    nanosleep(&(struct timespec){0, 50000000}, NULL);
    OK(rs_status(store, &st));
    assert(!st.gc_scans && !st.reclaimed_segments);
    OK(rs_set_background_gc(store, 1));
    for (int i = 0; i < 200; i++) {
        OK(rs_status(store, &st));
        if (st.gc_yields)
            break;
        nanosleep(&(struct timespec){0, 5000000}, NULL);
    }
    OK(rs_set_background_gc(store, 0));
    OK(rs_status(store, &st));
    uint64_t scans_before = st.gc_scans;
    nanosleep(&(struct timespec){0, 50000000}, NULL);
    OK(rs_status(store, &st));
    assert(st.gc_scans == scans_before);
    assert(st.gc_yields && st.gc_copy_bytes >= 80 && !st.reclaimed_segments);
    assert(!st.maintenance_error && st.gc_scans >= 2 && st.gc_scan_bytes > st.gc_copy_bytes);
    OK(rs_close(store));
    verify();
    OK(rs_open_ex("db", &o, &store));
    OK(rs_compact(store, NULL));
    OK(rs_close(store));
    verify();
    assert(!chdir(".."));
}
int main(int argc, char **argv) {
    bool bench = argc == 3 && !strcmp(argv[2], "--bench");
    assert((argc == 2 || bench) && !chdir(argv[1]));
    if (!bench) {
        checkpoint_only();
        measure_once();
    }
    if (!bench)
        throttle();
    for (scenario = NORMAL; scenario <= FAIL; scenario++) {
        char dir[] = "case-XXXXXX";
        assert(mkdtemp(dir) && !chdir(dir));
        groups = 0;
        prepare();
        rs_options o = options();
        if (scenario == CRASH) {
            pid_t child = fork();
            assert(child >= 0);
            if (!child) {
                OK(rs_open_ex("db", &o, &store));
                rs_compact(store, NULL);
                _exit(1);
            }
            int status;
            assert(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
                   WEXITSTATUS(status) == 42);
            assert(!access("db/seg-00000001", F_OK));
            verify();
        } else {
            OK(rs_open_ex("db", &o, &store));
            rs_stats a, b;
            OK(rs_status(store, &a));
            assert(a.active_segment == 2);
            struct timespec start, end;
            clock_gettime(CLOCK_MONOTONIC, &start);
            uint32_t retired = 0;
            rs_result rc = rs_compact(store, &retired);
            clock_gettime(CLOCK_MONOTONIC, &end);
            OK(rs_status(store, &b));
            assert(!b.open_batches);
            uint64_t syncs = b.sync_groups - a.sync_groups;
            if (scenario == NORMAL) {
                printf("GC: %d live, %llu sync groups, %.3f ms\n", LIVE, (unsigned long long)syncs,
                       (end.tv_sec - start.tv_sec) * 1000.0 + (end.tv_nsec - start.tv_nsec) / 1e6);
                if (!bench)
                    assert(syncs == 3 && groups == 3);
            } else if (scenario == RACE)
                assert(syncs == 4 && groups == 3);
            if (scenario == FAIL)
                assert(rc == RS_IO && !retired && !access("db/seg-00000001", F_OK));
            else
                assert(rc == RS_OK && retired == 1);
            OK(rs_close(store));
            verify();
        }
        if (bench)
            return 0;
        assert(!chdir(".."));
    }
    puts("relocation PASS");
}
