#include "ridstore.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

enum { KEYS = 8192, READS = 16384, THREADS = 4 };
typedef struct {
    rs_store *s;
    unsigned seed;
    uint64_t latency[READS];
} reader;

static uint64_t now(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void *run(void *arg) {
    reader *r = arg;
    unsigned seed = r->seed;
    for (unsigned i = 0; i < READS; i++) {
        seed = seed * 1664525u + 1013904223u;
        uint64_t id = 1 + (seed >> 19), value;
        size_t size = sizeof value;
        uint64_t start = now();
        rs_result e = rs_get(r->s, id, &value, &size, NULL);
        r->latency[i] = now() - start;
        assert(e == RS_OK && size == sizeof value && value == id);
    }
    return NULL;
}
static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}
static void measure(rs_store *s, const char *phase, unsigned threads) {
    static reader readers[THREADS];
    static uint64_t samples[THREADS * READS];
    pthread_t pool[THREADS];
    uint64_t start = now();
    for (unsigned i = 0; i < threads; i++) {
        readers[i].s = s;
        readers[i].seed = i + 1;
        assert(!pthread_create(&pool[i], NULL, run, &readers[i]));
    }
    for (unsigned i = 0; i < threads; i++)
        assert(!pthread_join(pool[i], NULL));
    uint64_t elapsed = now() - start;
    unsigned n = threads * READS;
    for (unsigned i = 0; i < n; i++)
        samples[i] = readers[i / READS].latency[i % READS];
    qsort(samples, n, sizeof *samples, compare);
    printf("%s %u %.0f %.3f %.3f\n", phase, threads, n * 1e9 / elapsed, samples[n / 2] / 1e3,
           samples[n * 99 / 100] / 1e3);
}
int main(int argc, char **argv) {
    assert(argc == 2);
    rs_store *s;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    assert(rs_create_ex(argv[1], &o, &s) == RS_OK);
    for (unsigned i = 0; i < KEYS; i += 128) {
        rs_batch *b;
        assert(rs_begin(s, &b) == RS_OK);
        for (unsigned j = 0; j < 128; j++) {
            uint64_t id;
            assert(rs_allocate(b, &id) == RS_OK && id == i + j + 1);
            assert(rs_put(b, id, &id, sizeof id) == RS_OK);
        }
        assert(rs_commit(b, NULL) == RS_OK);
    }
    puts("mapping readers reads/s p50_us p99_us");
    for (int i = 0; i < 2; i++) {
        if (i)
            assert(rs_checkpoint(s) == RS_OK);
        const char *phase = i ? "snapshot" : "active";
        measure(s, phase, 1);
        measure(s, phase, THREADS);
    }
    assert(rs_close(s) == RS_OK);
    return 0;
}
