#include "ridstore.h"
#include "live_count.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#define OK(x) assert((x) == RS_OK)
enum { N = 2048, ROUNDS = 24 };
static uint64_t model[N];
static void audit(rs_store *s) {
    uint64_t live = 0;
    for (unsigned i = 0; i < N; i++) {
        uint64_t v;
        size_t len = sizeof v;
        rs_result e = rs_get(s, i + 1, &v, &len, NULL);
        if (!model[i])
            assert(e == RS_NOT_FOUND);
        else {
            assert(!e && len == sizeof v && v == model[i]);
            live++;
        }
    }
    rs_stats st;
    OK(rs_status(s, &st));
    assert(count_live(s) == live);
    assert(st.mapping_hits && st.mapping_misses);
    printf("%llu %llu\n", (unsigned long long)st.commit_seq, (unsigned long long)live);
}
int main(int argc, char **argv) {
    assert(argc == 3);
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.mapping_cache_bytes = 65536;
    rs_store *s;
    if (!strcmp(argv[1], "reject")) {
        assert(rs_open(argv[2], &s) == RS_INCOMPATIBLE && !s);
        assert(rs_verify(argv[2]) == RS_INCOMPATIBLE);
        return 0;
    }
    OK(rs_create_ex(argv[2], &o, &s));
    if (!strcmp(argv[1], "empty")) {
        OK(rs_close(s));
        return 0;
    }
    rs_batch *b, *late;
    OK(rs_begin(s, &late));
    uint64_t first;
    OK(rs_allocate(late, &first));
    assert(first == 1);
    OK(rs_put(late, 1, NULL, 0));
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, N - 1, &first));
    assert(first == 2);
    for (unsigned i = 1; i < N; i++) {
        model[i] = i;
        OK(rs_put(b, i + 1, &model[i], 8));
    }
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    OK(rs_abort(late));
    /* Remove one complete radix leaf. Its empty replacement must shadow
     * all older addresses through incremental checkpoints and full merges. */
    OK(rs_begin(s, &b));
    for (unsigned i = 510; i < 1020; i++) {
        model[i] = 0;
        OK(rs_delete(b, i + 1));
    }
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    audit(s);
    /* Multi-page sparse run containing both tombstones and replacements.
     * A filter must include deleted keys, also when rebuilt on open. */
    OK(rs_begin(s, &b));
    for (unsigned i = 1; i < N; i += 3) {
        if (!model[i])
            continue;
        if (i % 2) {
            model[i] = 0;
            OK(rs_delete(b, i + 1));
        } else {
            model[i] += N;
            OK(rs_put(b, i + 1, &model[i], 8));
        }
    }
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    audit(s);
    OK(rs_close(s));
#ifdef RSI_LSM
    /* Keep every required allocation, but remove one byte of the space
     * previously occupied by the optional incremental filters. */
    rs_options tight = o;
    tight.mapping_cache_bytes = 0;
    OK(rs_open_ex(argv[2], &tight, &s));
    rs_stats before, after;
    OK(rs_status(s, &before));
    OK(rs_close(s));
    tight.memory_limit = before.memory_bytes - 1;
    OK(rs_open_ex(argv[2], &tight, &s));
    OK(rs_status(s, &after));
    assert(after.memory_bytes <= tight.memory_limit && after.commit_seq == before.commit_seq);
    for (unsigned i = 0; i < N; i++) {
        uint64_t value;
        size_t len = sizeof value;
        rs_result e = rs_get(s, i + 1, &value, &len, NULL);
        assert(model[i] ? !e && value == model[i] : e == RS_NOT_FOUND);
    }
    OK(rs_close(s));
#endif
    OK(rs_open_ex(argv[2], &o, &s));
    audit(s);
    for (unsigned r = 1; r <= ROUNDS; r++) {
        OK(rs_begin(s, &b));
        for (unsigned j = 0; j < 150; j++) {
            unsigned i = (r * 73 + j * 31) % N;
            /* A deleted RID may be written again or deleted repeatedly. */
            model[i] = j % 5 ? ((uint64_t)r << 32) + i : 0;
            if (model[i])
                OK(rs_put(b, i + 1, &model[i], 8));
            else
                OK(rs_delete(b, i + 1));
        }
        OK(rs_commit(b, NULL));
        if (r % 4 != 0)
            OK(rs_checkpoint(s));
        OK(rs_close(s));
        OK(rs_verify(argv[2]));
        OK(rs_open_ex(argv[2], &o, &s));
        audit(s);
    }
    OK(rs_checkpoint(s));
    OK(rs_close(s));
}
