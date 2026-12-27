/* Synthetic host for the Mapping API. No store, log, segment or worker threads
 * from the engine. Build one immutable root and reuse it across trials. */
#include "base/codec.h"
#include "base/io.h"
#include "mapping/mapping.h"
#include <assert.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef NDEBUG
#error "Mapping matrix requires assertions"
#endif

enum { SAMPLE = 32, MAX_THREADS = 32 };
static const uint8_t uuid[16] = "mapping-matrix";
static const char *const patterns[] = {"sequential", "uniform", "hot", "local"};
static mapping map;
static memory_budget budget = {.limit = 512u << 20};
static uint32_t records;
static uint64_t address(uint32_t id) {
    return 64 + 8ull * id;
}

/* Feed a sorted, dense run directly to the real backend builder. Building
 * 100M keys via thousands of overlapping checkpoints would time compaction. */
static void build(int dir) {
    rsi_mapping_init(&map, dir, uuid, &budget);
    entry *sorted = calloc((size_t)records + 1, sizeof *sorted);
    assert(sorted);
    for (uint32_t i = 0; i < records; i++)
        sorted[i] = (entry){i + 1, address(i + 1)};
    delta_table frozen = {.used = records};
    uint8_t output[SNAPSHOT_BATCH_PAGES * PAGE];
    backend_input in = {.dir = dir,
                        .uuid = uuid,
                        .base = &map.base,
                        .frozen = &frozen,
                        .owner = &map,
                        .output = output};
    map_candidate c = {
        .next = {
            .fd = -1, .generation = 1, .covered = 1, .cut = UINT64_MAX, .reserved_rid = records}};
    assert(!rsi_backend_prepare(&map, &c.next, rsi_backend_bytes(&map.base, records)));
    assert(!rsi_backend_build(&in, sorted, &c.next));
    free(sorted);
    map.seq = 1;
    rsi_mapping_publish(&map, &c);
    rsi_mapping_destroy(&map);
    assert(!atomic_load(&budget.bytes));
    rsi_mapping_init(&map, dir, uuid, &budget);
    map.base.generation = 1;
    map.seq = map.base.covered = 1;
    map.base.reserved_rid = records;
    map.base.cut = UINT64_MAX;
    assert(!rsi_backend_open(&map, NULL, NULL));
    assert(map.base.live == records);
}

typedef struct {
    uint64_t pages, busy, evictions;
} counters;
static _Thread_local counters events;
void rs_test_point(const char *name) {
    if (!strcmp(name, "snapshot-lookup-page"))
        events.pages++;
    else if (!strcmp(name, "cache-busy"))
        events.busy++;
    else if (!strcmp(name, "cache-evict"))
        events.evictions++;
}
bool rs_test_fail(const char *name) {
    (void)name;
    return false;
}
static uint32_t draw(uint64_t *state, uint32_t limit) {
    *state ^= *state >> 12;
    *state ^= *state << 25;
    *state ^= *state >> 27;
    uint64_t v = *state * UINT64_C(2685821657736338717);
    return (uint32_t)(((v >> 32) * limit) >> 32);
}
static uint64_t now(void) {
#ifdef CLOCK_MONOTONIC_RAW
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC_RAW, &t));
    return t.tv_sec * UINT64_C(1000000000) + t.tv_nsec;
#else
    return rsi_now_ns();
#endif
}
static void generate(uint32_t *ids, unsigned n, unsigned pattern, uint64_t seed) {
    uint32_t start = 0;
    for (unsigned i = 0; i < n; i++) {
        if (pattern == 0)
            ids[i] = i % records;
        else if (pattern == 1)
            ids[i] = draw(&seed, records);
        else if (pattern == 2) {
            uint32_t hot = records / 100;
            ids[i] = draw(&seed, 10) < 9 ? draw(&seed, hot) : hot + draw(&seed, records - hot);
        } else {
            if (!(i % 256))
                start = draw(&seed, records - 4096 + 1);
            ids[i] = start + draw(&seed, 4096);
        }
        ids[i]++;
    }
}

static pthread_rwlock_t state = PTHREAD_RWLOCK_INITIALIZER;
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ready = PTHREAD_COND_INITIALIZER;
static unsigned waiting;
static bool go;
static uint8_t *versions;
static uint64_t expected(uint32_t id) {
    return address(id) + ((uint64_t)((versions[id / 8] >> (id % 8)) & 1) << 40);
}
static void lookup(uint32_t id, uint64_t want) {
    uint64_t got;
    assert(!rsi_mapping_get(&map, id, &got) && got == want);
}
typedef struct {
    pthread_t thread;
    const uint32_t *ids;
    const uint8_t *writes;
    unsigned n;
    uint64_t *samples, end, seed;
    counters counts;
} client;
static void *run(void *arg) {
    client *c = arg;
    pthread_mutex_lock(&gate);
    waiting++;
    pthread_cond_broadcast(&ready);
    while (!go)
        pthread_cond_wait(&ready, &gate);
    pthread_mutex_unlock(&gate);
    /* Fixed-stride sampling would overrepresent the first read of each
     * 256-operation locality window. Pick one position per block. */
    unsigned sample = 0;
    uint64_t seed = c->seed;
    for (unsigned i = 0; i < c->n; i++) {
        if (!(i % SAMPLE))
            sample = i + draw(&seed, SAMPLE);
        uint32_t id = c->ids[i];
        uint64_t start = i == sample ? now() : 0;
        if (!c->writes)
            lookup(id, address(id));
        else if (c->writes[i]) {
            pthread_rwlock_wrlock(&state);
            versions[id / 8] ^= 1u << (id % 8);
            uint8_t pair[16];
            rsi_set64(pair, id);
            rsi_set64(pair + 8, expected(id));
            assert(!rsi_mapping_reserve(&map, 1, UINT32_MAX));
            rsi_mapping_apply(&map, pair, sizeof pair);
            pthread_rwlock_unlock(&state);
        } else {
            pthread_rwlock_rdlock(&state);
            lookup(id, expected(id));
            pthread_rwlock_unlock(&state);
        }
        if (i == sample)
            c->samples[i / SAMPLE] = now() - start;
    }
    c->end = now();
    c->counts = events;
    return NULL;
}
static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}
static uint64_t cpu_ns(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &t));
    return t.tv_sec * UINT64_C(1000000000) + t.tv_nsec;
}

static void trial(unsigned pattern, unsigned threads, unsigned mib, unsigned pct, unsigned n,
                  unsigned rep) {
    assert(pattern < 4 && threads && threads <= MAX_THREADS && mib <= 128 && pct <= 100);
    assert(n >= 1024 && n <= 4000000 && !(n % (threads * SAMPLE)));
    size_t directory = atomic_load(&budget.bytes);
    rsi_cache_init(&map, (size_t)mib << 20);
    assert(!mib || map.cache);
    size_t resident = atomic_load(&budget.bytes);
    uint32_t *ids = malloc(n * sizeof *ids);
    uint64_t *lat = malloc(n / SAMPLE * sizeof *lat);
    assert(ids && lat);
    uint64_t seed = 12345 + (uint64_t)rep * 7919;
    generate(ids, n, pattern, seed);
    for (unsigned i = 0; i < n; i++)
        lookup(ids[i], address(ids[i]));
    generate(ids, n, pattern, seed + 13007);
    if (!pattern)
        for (unsigned i = 0; i < n; i++)
            ids[i] = (i + n) % records + 1;
    uint8_t *writes = NULL;
    unsigned nw = 0;
    if (pct) {
        versions = calloc(records / 8 + 1, 1);
        writes = malloc(n);
        assert(versions && writes);
        for (unsigned i = 0; i < n; i++) {
            writes[i] = draw(&seed, 100) < pct;
            nw += writes[i];
        }
    }
    atomic_store(&map.mapping_hits, 0);
    atomic_store(&map.mapping_misses, 0);
    waiting = 0;
    go = false;
    client clients[MAX_THREADS];
    unsigned per = n / threads;
    for (unsigned i = 0; i < threads; i++) {
        clients[i] = (client){.ids = ids + i * per,
                              .writes = writes ? writes + i * per : NULL,
                              .n = per,
                              .seed = 691u + i + 101u * rep,
                              .samples = lat + i * per / SAMPLE};
        assert(!pthread_create(&clients[i].thread, NULL, run, &clients[i]));
    }
    pthread_mutex_lock(&gate);
    while (waiting != threads)
        pthread_cond_wait(&ready, &gate);
    uint64_t cpu = cpu_ns(), start = now(), end = start;
    go = true;
    pthread_cond_broadcast(&ready);
    pthread_mutex_unlock(&gate);
    counters total = {0};
    for (unsigned i = 0; i < threads; i++) {
        client *c = &clients[i];
        assert(!pthread_join(c->thread, NULL));
        if (c->end > end)
            end = c->end;
        total.pages += c->counts.pages;
        total.evictions += c->counts.evictions;
        total.busy += c->counts.busy;
    }
    cpu = cpu_ns() - cpu;
    uint64_t hits = atomic_load(&map.mapping_hits), misses = atomic_load(&map.mapping_misses);
    assert(end > start && (!mib || misses == total.pages));
    assert(pct || hits + total.pages == n);
    size_t samples = n / SAMPLE;
    qsort(lat, samples, sizeof *lat, compare);
    size_t heap = atomic_load(&budget.bytes);
    if (pct) {
        assert(map.seq == 1ull + nw);
        for (unsigned i = 0; i < n; i++)
            if (writes[i])
                lookup(ids[i], expected(ids[i]));
    }
    printf("%s,%u,%s,%u,%u,%u,%u,%u,%u,%.0f,%.2f,%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
           ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%zu,%zu,%zu\n",
           RSI_FORMAT_TAG, records, patterns[pattern], threads, mib, pct, rep, n, nw,
           1e9 * n / (end - start), (double)cpu / n, lat[(samples - 1) / 2],
           lat[(samples * 99 + 99) / 100 - 1], hits, misses, total.pages, total.busy,
           total.evictions, directory, resident - directory, heap - resident);
    fflush(stdout);
    free(lat);
    free(ids);
    free(writes);
    free(versions);
    versions = NULL;
    /* No clients remain. Reset the synthetic host to the same immutable cut. */
    rsi_free(map.active.items);
    map.active = (delta_table){0};
    map.seq = map.base.covered;
    rsi_free(map.cache);
    map.cache = NULL;
    map.cache_slots = 0;
    assert(atomic_load(&budget.bytes) == directory);
}
int main(int argc, char **argv) {
    assert(argc == 3);
    uint64_t n = strtoull(argv[2], NULL, 10);
    assert(n >= 4096 && n <= 100000000);
    records = (uint32_t)n;
    assert(!mkdir(argv[1], 0700));
    int dir = open(argv[1], O_RDONLY | O_DIRECTORY);
    assert(dir >= 0);
    build(dir);
    unsigned pattern, threads, mib, pct, ops, rep;
    while (scanf("%u%u%u%u%u%u", &pattern, &threads, &mib, &pct, &ops, &rep) == 6)
        trial(pattern, threads, mib, pct, ops, rep);
    assert(feof(stdin));
    rsi_mapping_destroy(&map);
    assert(!atomic_load(&budget.bytes));
    assert(!close(dir));
}
