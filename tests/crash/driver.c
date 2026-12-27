#include "../live_count.h"
#include "ridstore.h"
#include <assert.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
extern bool tracing;

#define OK(expr) assert((expr) == RS_OK)
static rs_store *s;

static rs_options options(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.flush_ms = 60000;
    return o;
}
static rs_batch *begin(void) {
    rs_batch *b;
    OK(rs_begin(s, &b));
    return b;
}
static void allocate(rs_batch *b, uint64_t count, uint64_t first) {
    uint64_t id;
    OK(rs_allocate_range(b, (uint32_t)count, &id));
    assert(id == first);
    printf("issued %" PRIu64 "\n", id + count - 1);
}
static void put(rs_batch *b, uint64_t id, char c, size_t n) {
    char value[256];
    assert(n <= sizeof value);
    memset(value, c, n);
    OK(rs_put(b, id, value, n));
}
static void commit(rs_batch *b, const char *expected) {
    printf("intent %s\n", expected);
    uint64_t seq;
    OK(rs_commit(b, &seq));
    printf("ack %" PRIu64 "\n", seq);
}
static void create(bool split) {
    rs_options o = options();
    if (split)
        o.buffer_bytes = 40;
    OK(rs_create_ex("db", &o, &s));
    puts("ready");
    rs_batch *b = begin();
    allocate(b, 2, 1);
    put(b, 1, 'a', 1);
    put(b, 2, 'b', 1);
    commit(b, "1:a:1 2:b:1");
}
static void lifecycle(void) {
    create(false);
    rs_batch *long_tx = begin();
    put(long_tx, 1, 'c', 256);
    put(long_tx, 2, 'd', 256);
    OK(rs_batch_wait(long_tx));
    rs_batch *other = begin();
    allocate(other, 1, 3);
    put(other, 3, 'e', 1);
    commit(other, "1:a:1 2:b:1 3:e:1");
    OK(rs_checkpoint(s));
    uint32_t retired;
    /* Compaction publishes one relocation commit, with unchanged values. */
    puts("intent 1:a:1 2:b:1 3:e:1");
    OK(rs_compact(s, &retired));
    assert(retired == 1);
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.pinned_segments == 2 && st.commit_seq == 3);
    puts("ack 3");
    commit(long_tx, "1:c:256 2:d:256 3:e:1");
    rs_batch *b = begin();
    OK(rs_delete(b, 2));
    put(b, 3, 'f', 1);
    commit(b, "1:c:256 3:f:1");
    OK(rs_checkpoint(s));
    b = begin();
    allocate(b, 1, 4);
    put(b, 4, 'x', 1);
    OK(rs_abort(b));
    OK(rs_close(s));
}
/* Repeated overwrites create a dead prefix. One checkpoint covers
 * all five retirements, so none should republish CURRENT. */
static void sparse_transition(void) {
    rs_options o = options();
    OK(rs_create_ex("db", &o, &s));
    puts("ready");
    rs_batch *b = begin();
    allocate(b, 1, 1);
    for (unsigned i = 0; i < 5; i++)
        put(b, 1, 'a' + i, 256);
    commit(b, "1:e:256");
    OK(rs_checkpoint(s));
    for (unsigned i = 1; i <= 5; i++) {
        uint32_t retired;
        OK(rs_compact(s, &retired));
        assert(retired == i);
    }
    OK(rs_close(s));
}

static void split_writes(void) {
    create(true);
    OK(rs_checkpoint(s));
    rs_batch *b = begin();
    put(b, 1, 'x', 1);
    put(b, 2, 'y', 1);
    commit(b, "1:x:1 2:y:1");
    OK(rs_checkpoint(s));
    b = begin();
    put(b, 1, 'z', 1);
    OK(rs_batch_wait(b));
    OK(rs_abort(b));
    OK(rs_close(s));
}

/* Independently read the state using only public operations. The model
 * compares this response with the allowed logical states at the cut. */
static void report(uint64_t extra) {
    rs_stats st;
    OK(rs_status(s, &st));
    printf("state %" PRIu64, st.commit_seq);
    uint64_t live = extra != 0;
    for (uint64_t id = 1; id <= 4; id++) {
        if (id == extra)
            continue;
        char data[256];
        size_t n = sizeof data;
        rs_result rc = rs_get(s, id, data, &n, NULL);
        if (rc == RS_NOT_FOUND)
            continue;
        OK(rc);
        assert(n);
        for (size_t i = 1; i < n; i++)
            assert(data[i] == data[0]);
        printf(" %" PRIu64 ":%c:%zu", id, data[0], n);
        live++;
    }
    assert(count_live(s) == live && !st.open_batches && !st.pinned_segments);
    putchar('\n');
}
static void probe(uint64_t issued) {
    rs_options o = options();
    rs_result rc = rs_open_ex("db", &o, &s);
    if (rc == RS_CORRUPT) {
        puts("corrupt");
        return;
    }
    OK(rc);
    report(0);
    OK(rs_close(s));
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &o, &s));
    report(0);
    rs_stats st;
    OK(rs_status(s, &st));
    rs_batch *b = begin();
    uint64_t id, seq;
    OK(rs_allocate(b, &id));
    assert(id > issued);
    put(b, id, 'w', 1);
    OK(rs_commit(b, &seq));
    assert(seq == st.commit_seq + 1);
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &o, &s));
    char v;
    size_t n = 1;
    OK(rs_get(s, id, &v, &n, NULL));
    assert(n == 1 && v == 'w');
    report(id);
    OK(rs_close(s));
}

int main(int argc, char **argv) {
    assert(argc >= 2);
    alarm(15);
    tracing = strcmp(argv[1], "probe") != 0;
    if (!strcmp(argv[1], "lifecycle"))
        lifecycle();
    else if (!strcmp(argv[1], "sparse"))
        sparse_transition();
    else if (!strcmp(argv[1], "split"))
        split_writes();
    else if (!strcmp(argv[1], "recover")) {
        rs_options o = options();
        OK(rs_open_ex("db", &o, &s));
        OK(rs_close(s));
    } else if (!tracing && argc == 3)
        probe(strtoull(argv[2], NULL, 10));
    else
        return 2;
    return 0;
}
