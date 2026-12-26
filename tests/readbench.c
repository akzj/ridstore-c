#include "ridstore.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#ifdef RS_PROFILE
#include "storage/index.h"
#include "storage/log.h"
#endif

enum { KEYS = 8192, READS = 16384, THREADS = 4 };
typedef struct {
    rs_store *s;
    unsigned seed;
    uint64_t latency[READS];
#ifdef RS_PROFILE
    uint64_t phase[5];
#endif
} reader;

static uint64_t now(void) {
    struct timespec t;
#ifdef CLOCK_MONOTONIC_RAW
    assert(!clock_gettime(CLOCK_MONOTONIC_RAW, &t));
#else
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
#endif
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

#ifdef RS_PROFILE
/* Instrument only this fixed, read-only workload. The ordinary benchmark always
 * calls rs_get, with no extra timers or access to internal APIs. */
static rs_result profile_get(reader *r, uint64_t id, uint64_t *value, size_t *size) {
    rs_store *s = r->s;
    uint64_t addr, epoch;
    record_pin pin;
    uint64_t t0 = now();
    pthread_rwlock_rdlock(&s->lock);
    uint64_t t1 = now();
    assert(rsi_index_read_locked(s, id, &addr) == RS_OK && addr);
    uint64_t t2 = now();
    assert(rsi_segment_pin(&s->segments, s->dir, &s->log, addr, &pin, &epoch) == RS_OK);
    uint64_t t3 = now();
    pthread_rwlock_unlock(&s->lock);
    uint64_t t4 = now();
    rs_result rc = rsi_log_read(&pin, &s->format, id, value, size);
    uint64_t t5 = now();
    rsi_segment_unpin(&s->segments, &pin);
    uint64_t t6 = now();
    r->phase[0] += t1 - t0 + (t4 - t3);
    r->phase[1] += t2 - t1;
    r->phase[2] += t3 - t2;
    r->phase[3] += t5 - t4;
    r->phase[4] += t6 - t5;
    return rc;
}
#endif

static void *run(void *arg) {
    reader *r = arg;
    unsigned seed = r->seed;
    for (unsigned i = 0; i < READS; i++) {
        seed = seed * 1664525u + 1013904223u;
        uint64_t id = 1 + (seed >> 19), value;
        size_t size = sizeof value;
        uint64_t start = now();
#ifdef RS_PROFILE
        rs_result e = profile_get(r, id, &value, &size);
#else
        rs_result e = rs_get(r->s, id, &value, &size, NULL);
#endif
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
#ifdef RS_PROFILE
        for (unsigned k = 0; k < 5; k++)
            readers[i].phase[k] = 0;
#endif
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
    printf("%s %u %.0f %.3f %.3f", phase, threads, n * 1e9 / elapsed, samples[n / 2] / 1e3,
           samples[n * 99 / 100] / 1e3);
#ifdef RS_PROFILE
    for (unsigned k = 0; k < 5; k++) {
        uint64_t total = 0;
        for (unsigned i = 0; i < threads; i++)
            total += readers[i].phase[k];
        printf(" %.0f", (double)total / n);
    }
#endif
    putchar('\n');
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
#ifdef RS_PROFILE
    puts("mapping readers reads/s p50_us p99_us state_ns map_ns pin_ns read_ns unpin_ns");
#else
    puts("mapping readers reads/s p50_us p99_us");
#endif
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
