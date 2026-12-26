#include "ridstore.h"
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#ifdef RS_TESTING
#include <string.h>
enum { SAMPLES = 16384 };
void rs_test_point(const char *where) {
    (void)where;
}
bool rs_test_fail(const char *where) {
    if (!strcmp(where, "sync"))
        nanosleep(&(struct timespec){.tv_nsec = 250000}, NULL);
    return false;
}
#else
enum { SAMPLES = 65536 };
#endif
enum { READERS = 4, KEYS = 128 };
typedef struct {
    rs_store *s;
    uint64_t first;
    unsigned seed;
    uint64_t latency[SAMPLES];
} reader;
static reader readers[READERS];
static atomic_uint ready;
static atomic_bool go;
static atomic_uint finished;
static uint64_t now(void) {
    struct timespec t;
#ifdef CLOCK_MONOTONIC_RAW
    assert(!clock_gettime(CLOCK_MONOTONIC_RAW, &t));
#else
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
#endif
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
static void *run(void *arg) {
    reader *r = arg;
    unsigned seed = r->seed;
    uint64_t last[KEYS] = {0};
    ready++;
    while (!go) {
    }
    for (int i = 0; i < SAMPLES; i++) {
        seed = seed * 1664525u + 1013904223u;
        unsigned key = seed >> 25;
        uint64_t value;
        size_t n = sizeof value;
        uint64_t start = now();
        assert(!rs_get(r->s, r->first + key, &value, &n, NULL));
        r->latency[i] = now() - start;
        assert(n == sizeof value && value >= last[key] && value % KEYS == key);
        last[key] = value;
    }
    finished++;
    return NULL;
}
static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}
static void measure(rs_store *s, uint64_t first, unsigned batch) {
    ready = 0;
    go = false;
    finished = 0;
    pthread_t threads[READERS];
    for (int i = 0; i < READERS; i++) {
        readers[i].s = s;
        readers[i].first = first;
        readers[i].seed = i + 1;
        assert(!pthread_create(threads + i, NULL, run, readers + i));
    }
    while (ready < READERS) {
    }
    uint64_t start = now(), seq = 0;
    go = true;
    while (finished < READERS) {
        rs_batch *b;
        assert(!rs_begin(s, &b));
        seq++;
        for (unsigned j = 0; j < batch; j++) {
            unsigned k = (seq + j) % KEYS;
            uint64_t v = seq * KEYS + k;
            assert(!rs_put(b, first + k, &v, sizeof v));
        }
        assert(!rs_commit(b, NULL));
    }
    double duration = (now() - start) / 1e9;
    static uint64_t all[READERS * SAMPLES];
    for (int i = 0; i < READERS; i++) {
        assert(!pthread_join(threads[i], NULL));
        for (int j = 0; j < SAMPLES; j++)
            all[i * SAMPLES + j] = readers[i].latency[j];
    }
    size_t n = READERS * SAMPLES;
    qsort(all, n, sizeof *all, compare);
    printf("%u %.1f %.1f %.1f %.0f %.0f\n", batch, all[n / 2] / 1e3, all[n * 99 / 100] / 1e3,
           all[n * 999 / 1000] / 1e3, n / duration, seq / duration);
}
int main(int argc, char **argv) {
    assert(argc == 2);
    rs_store *s;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    assert(!rs_create_ex(argv[1], &o, &s));
    puts("batch p50_us p99_us p999_us reads/s commits/s");
    for (unsigned batch = 1; batch <= KEYS; batch *= KEYS) {
        rs_batch *b;
        uint64_t first;
        assert(!rs_begin(s, &b));
        assert(!rs_allocate_range(b, KEYS, &first));
        for (uint64_t i = 0; i < KEYS; i++)
            assert(!rs_put(b, first + i, &i, sizeof i));
        assert(!rs_commit(b, NULL));
        measure(s, first, batch);
    }
    assert(!rs_close(s));
    assert(!rs_verify(argv[1]));
}
