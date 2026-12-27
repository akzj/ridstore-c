#include "blink.h"
#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#define REQUIRE(x) do { if (!(x)) { fprintf(stderr, "line %d: %s\n", __LINE__, #x); abort(); } } while (0)
#define OK(x) do { rs_result rc_ = (x); if (rc_) { fprintf(stderr, "%s: %d\n", #x, rc_); abort(); } } while (0)

enum { N = 50000, READS = 100000, UPDATES = 20000, RANGES = 5000, WIDTH = 100 };
enum op { INSERT, GET, INC, SCAN };
static const char *names[] = {"insert", "get", "inc", "scan100"};
static uint64_t expected[N], latency[READS];
static unsigned keys[READS];
static unsigned ready;
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t start = PTHREAD_COND_INITIALIZER;
static int go;

static uint64_t now(void) {
    struct timespec t;
    REQUIRE(clock_gettime(CLOCK_MONOTONIC, &t) == 0);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static unsigned random32(void) {
    static uint32_t x = 173;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    return x;
}

static rs_result visit(void *arg, uint64_t key, uint64_t value) {
    uint64_t *next = arg;
    REQUIRE(key == *next && key < N && value == expected[key]);
    (*next)++;
    return RS_OK;
}

typedef struct {
    rs_store *store;
    enum op op;
    unsigned lo, hi;
    uint64_t end;
} job;

static void *run(void *arg) {
    job *j = arg;
    pthread_mutex_lock(&mutex);
    ready++;
    pthread_cond_broadcast(&start);
    while (!go)
        pthread_cond_wait(&start, &mutex);
    pthread_mutex_unlock(&mutex);
    for (unsigned i = j->lo; i < j->hi; i++) {
        uint64_t k = keys[i], v = k;
        uint64_t t = now();
        switch (j->op) {
        case INSERT: OK(blink_put(j->store, k, expected[k])); break;
        case GET:
            OK(blink_get(j->store, k, &v));
            REQUIRE(v == expected[k]);
            break;
        case INC: OK(blink_inc(j->store, k)); break;
        case SCAN:
            OK(blink_scan(j->store, k, k + WIDTH - 1, visit, &v));
            REQUIRE(v == k + WIDTH);
            break;
        }
        latency[i] = now() - t;
    }
    j->end = now();
    return NULL;
}

static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static void measure(rs_store *s, enum op op, unsigned threads, unsigned n, unsigned cache) {
    job jobs[8];
    pthread_t ids[8];
    ready = go = 0;
    rs_stats before, after;
    OK(rs_status(s, &before));
    for (unsigned i = 0; i < threads; i++) {
        jobs[i] = (job){s, op, n * i / threads, n * (i + 1) / threads, 0};
        REQUIRE(!pthread_create(ids + i, NULL, run, jobs + i));
    }
    pthread_mutex_lock(&mutex);
    while (ready < threads)
        pthread_cond_wait(&start, &mutex);
    uint64_t t = now(), end = 0;
    go = 1;
    pthread_cond_broadcast(&start);
    pthread_mutex_unlock(&mutex);
    for (unsigned i = 0; i < threads; i++) {
        REQUIRE(!pthread_join(ids[i], NULL));
        if (jobs[i].end > end)
            end = jobs[i].end;
    }
    OK(rs_status(s, &after));
    if (op == INC)
        for (unsigned i = 0; i < n; i++)
            expected[keys[i]]++;
    uint64_t commits = after.commit_seq - before.commit_seq;
    REQUIRE(commits == (op == INC || op == INSERT ? n : 0));
    uint64_t groups = after.sync_groups - before.sync_groups;
    uint64_t hits = after.mapping_hits - before.mapping_hits;
    uint64_t misses = after.mapping_misses - before.mapping_misses;
    qsort(latency, n, sizeof *latency, compare);
    printf("%s,%u,%u,%u,%.0f,%.2f,%.2f,%.2f,%.2f,%" PRIu64 "\n",
           names[op], threads, cache, n, 1e9 * n / (end - t),
           latency[n / 2 - 1] / 1e3, latency[n * 99 / 100 - 1] / 1e3,
           groups ? (double)commits / groups : 0, hits + misses ? 100.0 * hits / (hits + misses) : 0,
           after.log_bytes - before.log_bytes);
    fflush(stdout);
}

static void audit(rs_store *s) {
    blink_stats tree;
    OK(blink_check(s, &tree));
    REQUIRE(tree.keys == N);
    uint64_t next = 0;
    OK(blink_scan(s, 0, UINT64_MAX, visit, &next));
    REQUIRE(next == N);
    fprintf(stderr, "height=%u pages=%" PRIu64 " keys=%" PRIu64 "\n", tree.height, tree.pages, tree.keys);
}

int main(int argc, char **argv) {
    REQUIRE(argc == 2);
    rs_store *s;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    OK(rs_create_ex(argv[1], &o, &s));
    OK(blink_init(s));
    for (unsigned i = 0; i < N; i++) {
        keys[i] = i;
        expected[i] = i * 3;
    }
    for (unsigned i = N; i > 1; i--) {
        unsigned j = random32() % i, k = keys[i - 1];
        keys[i - 1] = keys[j];
        keys[j] = k;
    }
    measure(s, INSERT, 1, N, 0);
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    for (unsigned i = 0; i < READS; i++)
        keys[i] = random32() % N;
    for (unsigned cache = 0; cache <= 1; cache++) {
        o.mapping_cache_bytes = cache << 20;
        OK(rs_open_ex(argv[1], &o, &s));
        audit(s);
        for (unsigned t = 1; t <= 8; t *= t == 1 ? 4 : 2)
            measure(s, GET, t, READS, cache);
        OK(rs_close(s));
    }
    o.mapping_cache_bytes = 0;
    OK(rs_open_ex(argv[1], &o, &s));
    for (unsigned i = 0; i < RANGES; i++)
        keys[i] = random32() % (N - WIDTH + 1);
    measure(s, SCAN, 1, RANGES, 0);
    for (unsigned i = 0; i < UPDATES; i++)
        keys[i] = random32() % N;
    for (unsigned t = 1; t <= 8; t *= t == 1 ? 4 : 2) {
        measure(s, INC, t, UPDATES, 0);
        if (t < 8)
            OK(rs_checkpoint(s));
    }
    OK(rs_close(s));
    OK(rs_verify(argv[1]));
    OK(rs_open_ex(argv[1], &o, &s));
    audit(s);
    OK(rs_close(s));
}
