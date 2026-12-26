/* Compile this caller against both the old and candidate public headers. */
#include "ridstore.h"
#include <assert.h>
#include <string.h>
#define OK(expr) assert((expr) == RS_OK)
int main(int argc, char **argv) {
    assert(argc == 3);
    int create = !strcmp(argv[1], "create");
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    rs_store *s;
    rs_batch *b;
    uint64_t first;
    if (create) {
        OK(rs_create_ex(argv[2], &o, &s));
        OK(rs_begin(s, &b));
        OK(rs_allocate_range(b, 4080, &first));
        assert(first == 1);
        for (uint64_t i = 1; i <= 4080; i++)
            OK(rs_put(b, i, &i, sizeof i));
        OK(rs_commit(b, NULL));
        OK(rs_checkpoint(s));
        OK(rs_begin(s, &b));
        for (uint64_t i = 1; i <= 510; i++)
            OK(rs_delete(b, i));
        OK(rs_commit(b, NULL));
        for (int i = 0; i < 7; i++)
            OK(rs_checkpoint(s));
        OK(rs_begin(s, &b));
        OK(rs_put(b, 1021, NULL, 0));
        OK(rs_commit(b, NULL));
        OK(rs_close(s));
        return 0;
    }
    for (int phase = 0; phase < 2; phase++) {
        OK(rs_verify(argv[2]));
        OK(rs_open_ex(argv[2], &o, &s));
        rs_stats st;
        OK(rs_status(s, &st));
        assert(st.commit_seq == (uint64_t)phase + 3 && st.live_records == 3570);
        for (uint64_t i = 1; i <= 4080; i++) {
            uint64_t v = 0;
            size_t n = sizeof v;
            rs_result rc = rs_get(s, i, &v, &n, NULL);
            if (i <= 510)
                assert(rc == RS_NOT_FOUND);
            else if (i == 1021 || (phase && i == 511))
                assert(rc == RS_OK && !n);
            else
                assert(rc == RS_OK && n == sizeof v && v == i);
        }
        if (!phase) {
            OK(rs_begin(s, &b));
            OK(rs_put(b, 511, NULL, 0));
            OK(rs_commit(b, NULL));
            OK(rs_checkpoint(s));
        }
        OK(rs_close(s));
    }
}
