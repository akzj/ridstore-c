#include "live_count.h"
#include "ridstore.h"
#include "engine/internal.h"
#include "mapping/mapping.h"
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <inttypes.h>
#include <string.h>
#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

/* Count encoded pages in this single-checkpoint workload. */
static uint64_t written_pages, lookup_pages;
static bool cloned;
void rs_test_point(const char *point) {
    if (!strcmp(point, "snapshot-lookup-page"))
        lookup_pages++;
    if (!strcmp(point, "snapshot-page"))
        written_pages++;
    if (!strcmp(point, "snapshot-cloned"))
        cloned = true;
}
bool rs_test_fail(const char *point) {
    return !strcmp(point, "clone-unavailable") && getenv("RS_SCALE_FULL") != NULL;
}

#define CHECK(x)                                                                                   \
    do {                                                                                           \
        if (!(x)) {                                                                                \
            fprintf(stderr, "line %d: %s failed\n", __LINE__, #x);                                 \
            exit(1);                                                                               \
        }                                                                                          \
    } while (0)
#define OK(x)                                                                                      \
    do {                                                                                           \
        rs_result rc = (x);                                                                        \
        if (rc) {                                                                                  \
            fprintf(stderr, "line %d: %s returned %d\n", __LINE__, #x, rc);                        \
            exit(1);                                                                               \
        }                                                                                          \
    } while (0)
static uint64_t now(void) {
    struct timespec ts;
    CHECK(!clock_gettime(CLOCK_MONOTONIC, &ts));
    return ts.tv_sec * UINT64_C(1000000000) + ts.tv_nsec;
}
static double ms(uint64_t start) {
    return (now() - start) / 1e6;
}

static rs_options options(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    const char *limit = getenv("RS_SCALE_MEMORY_MIB");
    if (limit) {
        char *end;
        unsigned long mib = strtoul(limit, &end, 10);
        CHECK(!*end && mib && mib <= SIZE_MAX / (1u << 20));
        o.memory_limit = (size_t)mib << 20;
    }
    return o;
}

static void load(uint64_t count, bool range) {
    rs_store *s;
    rs_options o = options();
    OK(rs_create_ex("db", &o, &s));
    uint64_t start = now();
    for (uint64_t i = 0; i < count;) {
        rs_batch *b;
        OK(rs_begin(s, &b));
        uint32_t n = count - i < 512 ? (uint32_t)(count - i) : 512;
        uint64_t first = 0;
        if (range)
            OK(rs_allocate_range(b, n, &first));
        for (unsigned j = 0; j < n; j++) {
            uint64_t id = first + j;
            if (!range)
                OK(rs_allocate(b, &id));
            CHECK(id == i + 1);
            OK(rs_put(b, id, &id, sizeof id));
            i++;
        }
        OK(rs_commit(b, NULL));
        if (i % 250000 < 512 || i == count)
            printf("load %" PRIu64 " %.1f s\n", i, ms(start) / 1000);
    }
    printf("insert_ms=%.3f lookup_pages=%" PRIu64 "\n", ms(start), lookup_pages);
    OK(rs_checkpoint(s));
    rs_stats st;
    OK(rs_status(s, &st));
    CHECK(count_live(s) == count && !st.delta_entries);
    printf("checkpoints=%" PRIu64 " log_bytes=%" PRIu64 "\n", st.checkpoints, st.log_bytes);
    OK(rs_close(s));
}
enum { READS = 32768, CHANGES = 1024, ROUNDS = 5 };

static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static uint64_t snapshot_bytes(void) {
    DIR *d = opendir("db");
    CHECK(d);
    uint64_t bytes = 0;
    struct dirent *p;
    while ((p = readdir(d))) {
        if (strncmp(p->d_name, "map-", 4))
            continue;
        struct stat st;
        CHECK(!fstatat(dirfd(d), p->d_name, &st, 0));
        bytes += st.st_size;
    }
    CHECK(!closedir(d) && bytes);
    return bytes;
}

static uint64_t read_value(rs_store *s, uint64_t id) {
    uint64_t value;
    size_t n = sizeof value;
    OK(rs_get(s, id, &value, &n, NULL));
    CHECK(n == sizeof value);
    return value;
}

static uint64_t update_stride(uint64_t count) {
    return getenv("RS_SCALE_CLUSTERED") ? 1 : count / CHANGES;
}

static void random_reads(rs_store *s, uint64_t count, uint64_t version) {
    static uint64_t elapsed[READS];
    uint64_t stride = update_stride(count);
    uint32_t seed = 1;
    uint64_t start = now();
    for (unsigned i = 0; i < READS; i++) {
        seed = seed * 1664525u + 1013904223u;
        uint64_t offset = ((uint64_t)seed * count) >> 32;
        uint64_t t = now();
        uint64_t v = read_value(s, offset + 1);
        elapsed[i] = now() - t;
        bool changed = offset % stride == 0 && offset / stride < CHANGES;
        CHECK(v == offset + 1 + (changed ? version : 0));
    }
    double rate = READS * 1000.0 / ms(start);
    qsort(elapsed, READS, sizeof *elapsed, compare);
    printf(" reads_s=%.0f p50_us=%.3f p99_us=%.3f", rate, elapsed[READS / 2] / 1e3,
           elapsed[READS * 99 / 100] / 1e3);
}

/* Reuse the same random sequence after Get. The read-only phase holds
 * one state lock for the loop and checks the addresses against Get tokens
 * outside the timed path. No other caller runs with maintenance disabled. */
static void mapping_reads(rs_store *s, uint64_t count) {
    static uint64_t ids[READS], expected[READS], actual[READS];
    uint32_t seed = 1;
    for (unsigned i = 0; i < READS; i++) {
        seed = seed * 1664525u + 1013904223u;
        ids[i] = 1 + (((uint64_t)seed * count) >> 32);
        rs_token token;
        uint64_t v;
        size_t n = sizeof v;
        OK(rs_get(s, ids[i], &v, &n, &token));
        expected[i] = token.addr;
    }
    CHECK(!pthread_rwlock_rdlock(&s->lock));
    uint64_t start = now();
    for (unsigned i = 0; i < READS; i++)
        OK(rsi_mapping_get(&s->index, ids[i], actual + i));
    double ns = (double)(now() - start) / READS;
    CHECK(!pthread_rwlock_unlock(&s->lock));
    CHECK(!memcmp(expected, actual, sizeof actual));
    printf(" mapping_ns=%.1f", ns);
}

static void check_changes(rs_store *s, uint64_t stride, uint64_t version) {
    for (unsigned i = 0; i < CHANGES; i++) {
        uint64_t id = 1 + i * stride;
        CHECK(read_value(s, id) == id + version);
    }
}

static void measure(uint64_t count) {
    rs_options o = options();
    uint64_t stride = update_stride(count);
    for (unsigned round = 1; round <= ROUNDS; round++) {
        rs_store *s;
        uint64_t start = now();
        OK(rs_open_ex("db", &o, &s));
        double clean = ms(start);
        rs_stats st;
        OK(rs_status(s, &st));
        CHECK(count_live(s) == count && !st.delta_entries);
        uint64_t version = read_value(s, 1) - 1;
        check_changes(s, stride, version);
        printf("records=%" PRIu64 " round=%u clean_ms=%.3f heap=%zu", count, round, clean,
               st.memory_bytes);
        random_reads(s, count, version);
        if (getenv("RS_SCALE_MAPPING"))
            mapping_reads(s, count);
        version += count;
        rs_batch *b;
        OK(rs_begin(s, &b));
        for (unsigned j = 0; j < CHANGES; j++) {
            uint64_t id = 1 + j * stride, v = id + version;
            OK(rs_put(b, id, &v, sizeof v));
        }
        OK(rs_commit(b, NULL));
        OK(rs_close(s));
        start = now();
        OK(rs_open_ex("db", &o, &s));
        double replay = ms(start);
        OK(rs_status(s, &st));
        CHECK(st.delta_entries == CHANGES && count_live(s) == count);
        check_changes(s, stride, version);
        written_pages = 0;
        cloned = false;
        start = now();
        OK(rs_checkpoint(s));
        double checkpoint = ms(start);
        uint64_t bytes = snapshot_bytes();
        uint64_t written = 64 + 4096 * written_pages;
        CHECK(written <= bytes);
#if !defined(RSI_RADIX) && !defined(RSI_LSM)
        CHECK(cloned || written == bytes);
#endif
        printf(" replay_ms=%.3f replay_heap=%zu checkpoint_ms=%.3f snapshot=%" PRIu64
               " cloned=%d written=%" PRIu64 " amp=%.2f\n",
               replay, st.memory_bytes, checkpoint, bytes, cloned, written,
               written / (8.0 * CHANGES));
        check_changes(s, stride, version);
        OK(rs_close(s));
    }
}

int main(int argc, char **argv) {
    setbuf(stdout, NULL);
    CHECK(argc == 4 && !chdir(argv[1]));
    char *end;
    uint64_t count = strtoull(argv[2], &end, 10);
    CHECK(!*end && count >= CHANGES && count <= 100000000);
    if (!strcmp(argv[3], "load"))
        load(count, true);
    else if (!strcmp(argv[3], "single"))
        load(count, false);
    else if (!strcmp(argv[3], "measure"))
        measure(count);
    else if (!strcmp(argv[3], "mapping")) {
        rs_options o = options();
        rs_store *s;
        OK(rs_open_ex("db", &o, &s));
        rs_stats st;
        OK(rs_status(s, &st));
        CHECK(count_live(s) == count && !st.delta_entries);
        printf("records=%" PRIu64, count);
        mapping_reads(s, count);
        putchar('\n');
        OK(rs_close(s));
    } else
        return 2;
}
