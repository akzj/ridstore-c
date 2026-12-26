#include "ridstore.h"
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#ifdef RS_MIXED_PROFILE
#include <string.h>
static uint64_t now(void);
static uint64_t locks, wait_start, hold_start, initial_wait, publish_wait, held;
static bool publishing;
void rs_test_point(const char *where) {
    if (!strcmp(where, "drain-wait") || !strcmp(where, "tail-wait") ||
        !strcmp(where, "mapping-wait") || !strcmp(where, "fence-wait")) {
        publishing = !strcmp(where, "fence-wait");
        wait_start = now();
    } else if (!strcmp(where, "writer-lock-start")) {
        hold_start = now();
        if (publishing)
            publish_wait += hold_start - wait_start;
        else
            initial_wait += hold_start - wait_start;
        locks++;
    } else if (!strcmp(where, "writer-lock-end"))
        held += now() - hold_start;
}
bool rs_test_fail(const char *where) {
    (void)where;
    return false;
}
enum { SAMPLES = 65536 };
#elif defined(RS_TESTING)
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
static size_t value_bytes = sizeof(uint64_t);
typedef struct {
    uint64_t value;
    unsigned char padding[4096 - sizeof(uint64_t)];
} payload;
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
        payload data;
        size_t n = value_bytes;
        uint64_t start = now();
        assert(!rs_get(r->s, r->first + key, &data, &n, NULL));
        r->latency[i] = now() - start;
        uint64_t value = data.value;
        assert(n == value_bytes && value >= last[key] && value % KEYS == key);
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
#ifdef RS_MIXED_PROFILE
    /* Wait for the Writer to leave its last publication critical section. */
    rs_stats st;
    assert(!rs_status(s, &st));
    locks = initial_wait = publish_wait = held = 0;
    uint64_t begin = 0;
#endif
    uint64_t start = now(), seq = 0;
    payload v = {0};
    go = true;
    while (finished < READERS) {
        rs_batch *b;
#ifdef RS_MIXED_PROFILE
        uint64_t t = now();
#endif
        assert(!rs_begin(s, &b));
#ifdef RS_MIXED_PROFILE
        begin += now() - t;
#endif
        seq++;
        for (unsigned j = 0; j < batch; j++) {
            unsigned k = (seq + j) % KEYS;
            v.value = seq * KEYS + k;
            assert(!rs_put(b, first + k, &v, value_bytes));
        }
        assert(!rs_commit(b, NULL));
#ifdef RS_MIXED_PACED
        /* Keep submission times anchored to the run start, including time
         * already spent completing the preceding transaction. */
        uint64_t deadline = start + seq * 250000, t_now = now();
        if (deadline > t_now)
            nanosleep(&(struct timespec){.tv_nsec = (long)(deadline - t_now)}, NULL);
#endif
    }
    double duration = (now() - start) / 1e9;
#ifdef RS_MIXED_PROFILE
    assert(!rs_status(s, &st));
    assert(seq);
    double us = 1e-3 / seq;
    printf("per_commit locks=%.2f begin_us=%.2f drain_wait_us=%.2f publish_wait_us=%.2f "
           "held_us=%.2f\n",
           (double)locks / seq, begin * us, initial_wait * us, publish_wait * us, held * us);
#endif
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
    if (getenv("RS_MIXED_4K"))
        value_bytes = sizeof(payload);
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
        for (uint64_t i = 0; i < KEYS; i++) {
            payload initial = {.value = i};
            assert(!rs_put(b, first + i, &initial, value_bytes));
        }
        assert(!rs_commit(b, NULL));
        measure(s, first, batch);
    }
    assert(!rs_close(s));
    assert(!rs_verify(argv[1]));
}
