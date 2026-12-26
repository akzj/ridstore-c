#include "engine/internal.h"
#include <assert.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#define OK(x)                                                                                      \
    do {                                                                                           \
        rs_result status = (x);                                                                    \
        if (status) {                                                                              \
            fprintf(stderr, "line %d result %d\n", __LINE__, status);                              \
            abort();                                                                               \
        }                                                                                          \
    } while (0)
enum { ROUNDS = 16, READS = 4096, CHANGES = 1024 };
static _Thread_local uint64_t reads, writes;
void rs_test_point(const char *name) {
    if (!strcmp(name, "snapshot-page"))
        writes++;
    if (!strcmp(name, "snapshot-lookup-page"))
        reads++;
}
bool rs_test_fail(const char *name) {
    (void)name;
    return false;
}
static uint64_t now(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
    return t.tv_sec * UINT64_C(1000000000) + t.tv_nsec;
}
static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}
static uint32_t random32(uint32_t *seed) {
    *seed = *seed * 1664525u + 1013904223u;
    return *seed;
}
static uint64_t get(rs_store *s, uint64_t id) {
    uint64_t v;
    size_t n = sizeof v;
    OK(rs_get(s, id, &v, &n, NULL));
    assert(n == 8);
    return v;
}
int main(int argc, char **argv) {
    assert(argc == 4);
    uint64_t n = strtoull(argv[2], NULL, 10);
    assert(n >= CHANGES && n <= 100000000);
    bool clustered = !strcmp(argv[3], "clustered");
    rs_options o = rs_defaults();
    o.memory_limit = 32u << 20;
    o.maintenance_ms = 0;
    rs_store *s;
    OK(rs_create_ex(argv[1], &o, &s));
    rs_batch *b;
    for (uint64_t i = 0; i < n;) {
        OK(rs_begin(s, &b));
        uint64_t first;
        uint32_t count = n - i > 512 ? 512 : n - i;
        OK(rs_allocate_range(b, count, &first));
        for (unsigned j = 0; j < count; j++) {
            i++;
            assert(i == first + j);
            OK(rs_put(b, i, &i, 8));
        }
        OK(rs_commit(b, NULL));
    }
    OK(rs_checkpoint(s));
    /* Keep the reference model outside the engine's heap budget. */
    uint8_t *versions = calloc(n, 1);
    assert(versions);
    static uint64_t times[READS * ROUNDS];
    uint64_t checkpoints[ROUNDS], total_write = 0, total_read = 0, total_update = 0;
    uint32_t seed = 42;
    for (unsigned r = 0; r < ROUNDS; r++) {
        uint64_t start = now();
        OK(rs_begin(s, &b));
        for (unsigned j = 0; j < CHANGES; j++) {
            uint64_t pos = clustered ? (r * CHANGES + j) % n
                                     : (j * n / CHANGES + random32(&seed) % (n / CHANGES));
            uint64_t v = pos + 1 + (uint64_t)(r + 1) * n;
            versions[pos] = r + 1;
            OK(rs_put(b, pos + 1, &v, 8));
        }
        OK(rs_commit(b, NULL));
        total_update += now() - start;
        writes = 0;
        start = now();
        OK(rs_checkpoint(s));
        checkpoints[r] = now() - start;
        total_write += 64 + 4096 * writes;
        reads = 0;
        for (unsigned i = 0; i < READS; i++) {
            uint64_t pos = random32(&seed) * n >> 32;
            start = now();
            uint64_t v = get(s, pos + 1);
            times[r * READS + i] = now() - start;
            assert(v == pos + 1 + versions[pos] * n);
        }
        total_read += reads;
    }
    qsort(times, READS * ROUNDS, sizeof *times, compare);
    qsort(checkpoints, ROUNDS, sizeof *checkpoints, compare);
    size_t peak = atomic_load(&s->budget.peak);
    OK(rs_close(s));
    OK(rs_open_ex(argv[1], &o, &s));
    for (uint64_t i = 0; i < n; i++)
        if (versions[i])
            assert(get(s, i + 1) == i + 1 + versions[i] * n);
    OK(rs_close(s));
    free(versions);
    printf("%s,%s,%" PRIu64 ",%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%" PRIu64 ",%zu\n", RSI_FORMAT_TAG,
           argv[3], n, times[READS * ROUNDS / 2] / 1e3, times[READS * ROUNDS * 99 / 100] / 1e3,
           times[READS * ROUNDS * 999 / 1000] / 1e3, (double)total_read / (READS * ROUNDS),
           total_update / (ROUNDS * 1e6), (checkpoints[7] + checkpoints[8]) / 2e6,
           checkpoints[15] / 1e6, total_write, peak);
}
