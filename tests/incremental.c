#include "ridstore.h"
#include "live_count.h"
#include <assert.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#define OK(call) assert((call) == RS_OK)
static bool disable_clone, cloned;
static unsigned pages, lookups, scans;
static const char *crash;

bool rs_test_fail(const char *point) {
    return !strcmp(point, "clone-unavailable") && disable_clone;
}
void rs_test_point(const char *point) {
    if (!strcmp(point, "gc-source-scan"))
        scans++;
    if (!strcmp(point, "snapshot-lookup-page"))
        lookups++;
    if (!strcmp(point, "snapshot-cloned"))
        cloned = true;
    if (!strcmp(point, "snapshot-page"))
        pages++;
    if (crash && !strcmp(point, crash))
        _exit(71);
}
static void checkpoint(rs_store *s) {
    pages = 0;
    cloned = false;
    OK(rs_checkpoint(s));
}
static void check(rs_store *s, uint64_t id, uint64_t expected) {
    uint64_t value;
    size_t n = sizeof value;
    OK(rs_get(s, id, &value, &n, NULL));
    assert(n == sizeof value && value == expected);
}
static void absent(rs_store *s, uint64_t id, unsigned expected_pages) {
    size_t n = 0;
    lookups = 0;
    assert(rs_get(s, id, NULL, &n, NULL) == RS_NOT_FOUND);
    assert(lookups == expected_pages);
}
static void update(rs_store *s, uint64_t id, uint64_t v) {
    rs_batch *b;
    OK(rs_begin(s, &b));
    OK(rs_put(b, id, &v, sizeof v));
    OK(rs_commit(b, NULL));
}
static rs_options options(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    return o;
}
static void crash_reopen(const char *point, uint64_t value) {
    pid_t child = fork();
    assert(child >= 0);
    rs_options o = options();
    rs_store *s;
    if (!child) {
        OK(rs_open_ex("db", &o, &s));
        update(s, 500, value);
        crash = point;
        checkpoint(s);
        _exit(1);
    }
    int status;
    assert(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 71);
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &o, &s));
    check(s, 500, value);
    check(s, 8193, 8193);
    checkpoint(s);
    OK(rs_close(s));
}
int main(int argc, char **argv) {
    assert(argc == 2 && !chdir(argv[1]));
    rs_options o = options();
    rs_store *s;
    OK(rs_create_ex("db", &o, &s));
    rs_batch *late, *b;
    uint64_t id;
    OK(rs_begin(s, &late));
    OK(rs_allocate(late, &id));
    /* Seal a segment containing only a superseded Put and reservations. */
    static uint8_t pad[1u << 20];
    OK(rs_put(late, id, pad, sizeof pad));
    OK(rs_put(late, id, pad, sizeof pad));
    OK(rs_put(late, id, &id, sizeof id));
    for (unsigned i = 0; i < 8192; i++) {
        if (!(i % 256))
            OK(rs_begin(s, &b));
        OK(rs_allocate(b, &id));
        OK(rs_put(b, id, &id, sizeof id));
        if (i % 256 == 255)
            OK(rs_commit(b, NULL));
    }
    checkpoint(s);
    assert(!cloned && pages == 33);
    /* A dense snapshot need not start at one. Outside either boundary
     * the immutable mapping is known to be empty without a page read. */
    absent(s, 1, 0);
    absent(s, 8194, 0);
    absent(s, UINT64_MAX, 0);
    check(s, 2, 2);
    check(s, 8193, 8193);
    /* RID 257 starts page 1. Both the prefix and the partial last page survive. */
    update(s, 257, 9000);
    rs_stats before, after;
    lookups = 0;
    OK(rs_status(s, &before));
    assert(!lookups && count_live(s) == 8192);
    checkpoint(s);
    bool supported = cloned;
    assert(pages == (supported ? 1u : 33u));
    check(s, 257, 9000);
    check(s, 256, 256);
    check(s, 8193, 8193);
    checkpoint(s);
    assert(pages == (supported ? 0u : 33u));
    check(s, 8193, 8193);
    absent(s, 8194, 0);
    /* A late insert before the first page shifts every subsequent slot. */
    OK(rs_commit(late, NULL));
    checkpoint(s);
    assert(pages == 33);
    for (id = 1; id <= 8193; id++)
        check(s, id, id == 257 ? 9000 : id);
    OK(rs_begin(s, &b));
    lookups = 0;
    for (unsigned i = 0; i < 300; i++) {
        OK(rs_allocate(b, &id));
        OK(rs_put(b, id, &id, sizeof id));
    }
    OK(rs_commit(b, NULL));
    checkpoint(s);
    assert(!lookups);
    assert(pages == (supported ? 2u : 34u));
    check(s, id, id);
    pages = 0;
    cloned = false;
    uint32_t retired;
    OK(rs_status(s, &before));
    OK(rs_compact(s, &retired));
    OK(rs_status(s, &after));
    assert(retired == 1 && scans == 1 && !cloned && !pages);
    assert(after.checkpoints == before.checkpoints && count_live(s) == 8493);
    check(s, 1, 1);
    disable_clone = true;
    update(s, 128, 12345);
    checkpoint(s);
    assert(!cloned && pages == 34);
    disable_clone = false;
    OK(rs_begin(s, &b));
    OK(rs_delete(b, 257));
    OK(rs_commit(b, NULL));
    checkpoint(s);
    assert(!cloned && pages == 34);
    OK(rs_close(s));
    OK(rs_verify("db"));
    if (supported)
        crash_reopen("snapshot-cloned", 10000);
    crash_reopen("before-install", 10001);
    crash_reopen("after-rename", 10002);
    OK(rs_open_ex("db", &o, &s));
    absent(s, 257, 1);
    absent(s, 8494, 0);
    check(s, 128, 12345);
    check(s, 8493, 8493);
    /* Grow past 128 pages so two nonadjacent runs qualify for cloning. */
    for (unsigned j = 0; j < 96; j++) {
        OK(rs_begin(s, &b));
        for (unsigned i = 0; i < 256; i++) {
            OK(rs_allocate(b, &id));
            OK(rs_put(b, id, &id, sizeof id));
        }
        OK(rs_commit(b, NULL));
    }
    checkpoint(s);
    update(s, 300, 30000);
    update(s, 8000, 80000);
    checkpoint(s);
    assert(pages == (supported ? 2u : 130u));
    check(s, 300, 30000);
    check(s, 8000, 80000);
    check(s, 7999, 7999);
    check(s, id, id);
    OK(rs_close(s));
    OK(rs_verify("db"));
    /* Rebuild the upper bound after deleting the highest live RID. */
    OK(rs_open_ex("db", &o, &s));
    OK(rs_begin(s, &b));
    OK(rs_delete(b, id));
    OK(rs_commit(b, NULL));
    checkpoint(s);
    assert(pages == (supported ? 1u : 130u));
    absent(s, id, 0);
    check(s, id - 1, id - 1);
    OK(rs_close(s));
    OK(rs_open_ex("db", &o, &s));
    absent(s, id, 0);
    check(s, id - 1, id - 1);
    OK(rs_close(s));
    printf("incremental PASS (clone=%d)\n", supported);
}
