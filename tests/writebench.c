#include "ridstore.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

static double now(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
    return (double)t.tv_sec + 1e-9 * t.tv_nsec;
}
int main(int argc, char **argv) {
    assert(argc == 2);
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    rs_store *s;
    rs_batch *b;
    uint64_t ids[512];
    unsigned char data[4096] = {0};
    assert(!rs_create_ex(argv[1], &o, &s));
    assert(!rs_begin(s, &b));
    for (int i = 0; i < 512; i++) {
        assert(!rs_allocate(b, &ids[i]));
        assert(!rs_put(b, ids[i], NULL, 0));
    }
    assert(!rs_commit(b, NULL));
    puts("bytes batch put_ns/op begin_to_commit_ns/op");
    for (size_t len = 8; len <= 4096; len *= 512) {
        for (int count = 1; count <= 512; count *= count == 1 ? 128 : 4) {
            double put_time = 0;
            int rounds = count == 1 ? 300 : 8192 / count;
            double start = now();
            for (int j = 0; j < rounds; j++) {
                assert(!rs_begin(s, &b));
                double t = now();
                for (int i = 0; i < count; i++) {
                    data[0] = (unsigned char)i;
                    assert(!rs_put(b, ids[i], data, len));
                }
                put_time += now() - t;
                assert(!rs_commit(b, NULL));
            }
            double scale = 1e9 / (rounds * count);
            printf("%zu %d %.0f %.0f\n", len, count, put_time * scale, (now() - start) * scale);
        }
    }
    assert(!rs_close(s));
    assert(!rs_open_ex(argv[1], &o, &s));
    for (int i = 0; i < 512; i++) {
        size_t n = sizeof data;
        assert(!rs_get(s, ids[i], data, &n, NULL));
        assert(n == sizeof data && data[0] == (unsigned char)i);
    }
    assert(!rs_close(s));
}
