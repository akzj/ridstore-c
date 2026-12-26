#undef pwrite
#include "engine/internal.h"
#include <assert.h>
#include <dirent.h>
#include <errno.h>
#include <inttypes.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

#ifdef NDEBUG
#error "Steady workload requires assertions"
#endif
#define OK(expr) assert((expr) == RS_OK)
enum { KEYS = 512, BYTES = 1024, BATCH = 8, WINDOW = 128 };
static atomic_uint_fast64_t written, manifest_bytes;
ssize_t steady_pwrite(int fd, const void *p, size_t n, off_t off) {
    ssize_t rc = pwrite(fd, p, n, off);
    if (rc > 0) {
        atomic_fetch_add_explicit(&written, (uint64_t)rc, memory_order_relaxed);
        /* CURRENT is submitted in one transfer. Attribute its requested
         * length once, including any retries after a short first write. */
        if (!off && n >= 8 && !memcmp(p, RSI_FORMAT_TAG "0", 7))
            atomic_fetch_add_explicit(&manifest_bytes, n, memory_order_relaxed);
    }
    return rc;
}

typedef struct {
    uint64_t id, version;
} row;
static row rows[KEYS];
static uint64_t deleted[WINDOW];
static rs_store *s;
static uint64_t now(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
static void fill(row r, uint64_t *data) {
    for (unsigned i = 0; i < BYTES / sizeof *data; i++)
        data[i] = r.id * UINT64_C(11400714819323198485) + r.version + i;
}
static void put(rs_batch *b, row r) {
    uint64_t data[BYTES / 8];
    fill(r, data);
    OK(rs_put(b, r.id, data, sizeof data));
}
static void seed(void) {
    for (unsigned i = 0; i < KEYS; i += BATCH) {
        rs_batch *b;
        OK(rs_begin(s, &b));
        uint64_t first;
        OK(rs_allocate_range(b, BATCH, &first));
        for (unsigned j = 0; j < BATCH; j++) {
            rows[i + j].id = first + j;
            put(b, rows[i + j]);
        }
        OK(rs_commit(b, NULL));
    }
    OK(rs_checkpoint(s));
}
static uint64_t mutate(unsigned step) {
    rs_batch *b;
    OK(rs_begin(s, &b));
    uint64_t replacement;
    OK(rs_allocate(b, &replacement));
    /* Each sweep replaces a different lane. All slots eventually churn. */
    for (unsigned j = 0; j < BATCH; j++) {
        row *r = &rows[((step * BATCH + j) * 73) % KEYS];
        if (j == (step / (KEYS / BATCH)) % BATCH) {
            deleted[step % WINDOW] = r->id;
            OK(rs_delete(b, r->id));
            r->id = replacement;
        }
        r->version++;
        put(b, *r);
    }
    uint64_t start = now();
    OK(rs_commit(b, NULL));
    return now() - start;
}
static rs_stats status(void) {
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.live_records == KEYS && st.maintenance_error == RS_OK);
    return st;
}
static void audit(void) {
    uint64_t want[BYTES / 8], got[BYTES / 8];
    for (unsigned i = 0; i < KEYS; i++) {
        size_t n = sizeof got;
        fill(rows[i], want);
        OK(rs_get(s, rows[i].id, got, &n, NULL));
        assert(n == sizeof want && !memcmp(got, want, n));
    }
    for (unsigned i = 0; i < WINDOW; i++) {
        size_t n = 0;
        assert(rs_get(s, deleted[i], NULL, &n, NULL) == RS_NOT_FOUND);
    }
}
static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}
static uint64_t disk_bytes(uint64_t *manifest) {
    DIR *dir = opendir("db");
    assert(dir);
    uint64_t bytes = 0;
    *manifest = 0;
    for (;;) {
        errno = 0;
        struct dirent *d = readdir(dir);
        if (!d) {
            assert(!errno);
            break;
        }
        if (d->d_name[0] == '.')
            continue;
        struct stat st;
        if (fstatat(dirfd(dir), d->d_name, &st, 0)) {
            assert(errno == ENOENT);
            continue; /* Background maintenance retired this name. */
        }
        bytes += st.st_size;
        if (!strcmp(d->d_name, "CURRENT"))
            *manifest = st.st_size;
    }
    assert(!closedir(dir));
    return bytes;
}
static void compact(void) {
    rs_result rc = rs_compact(s, NULL);
    assert(rc == RS_OK || rc == RS_NOT_FOUND);
}
int main(int argc, char **argv) {
    assert(argc == 4 && !chdir(argv[1]));
    char *end;
    unsigned long windows = strtoul(argv[2], &end, 10);
    assert(!*end && windows && windows <= 4096);
    unsigned long ms = strtoul(argv[3], &end, 10);
    assert(!*end && ms <= 60000);
    rs_options options = rs_defaults();
    options.maintenance_ms = (uint32_t)ms;
    OK(rs_create_ex("db", &options, &s));
    seed();
    rs_stats base = status();
    uint64_t start = now(), initial = written, prior = initial, prior_manifest = manifest_bytes;
    const size_t samples = windows * WINDOW;
    uint64_t *times = calloc(samples, sizeof *times);
    assert(times);
    puts("window,elapsed_s,active,sealed,retired,checkpoints,log_bytes,dir_bytes,current_bytes,"
         "heap_bytes,write_amp,manifest_amp,commit_p50_us,commit_p99_us,work_ms");
    for (unsigned w = 0; w < windows; w++) {
        uint64_t *window = times + w * WINDOW, t = now();
        for (unsigned k = 0; k < WINDOW; k++) {
            window[k] = mutate(w * WINDOW + k);
            if (!ms && k % 8 == 7)
                compact();
        }
        uint64_t elapsed = now() - t;
        audit();
        rs_stats st = status();
        uint64_t current, bytes = disk_bytes(&current), total = written;
        uint64_t manifest = manifest_bytes;
        qsort(window, WINDOW, sizeof *window, compare);
        if (!ms) {
            /* This controlled workload rewrites the live set twice per window.
             * Allow one extra live set of slack for partially occupied segments. */
            assert(st.reclaimed_segments > base.reclaimed_segments);
            assert(st.log_bytes <= 2ull * KEYS * BYTES);
            assert(current <= 88 + 8ull * (st.sealed_segments + 1));
            assert(st.reclaimed_segments + st.sealed_segments + 1 == st.active_segment);
        }
        printf("%u,%.3f,%u,%u,%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
               ",%zu,%.4f,%.4f,%.1f,%.1f,%.1f\n",
               w + 1, (now() - start) / 1e9, st.active_segment, st.sealed_segments,
               st.reclaimed_segments - base.reclaimed_segments, st.checkpoints - base.checkpoints,
               st.log_bytes, bytes, current, st.memory_bytes,
               (double)(total - prior) / (WINDOW * BATCH * BYTES),
               (double)(manifest - prior_manifest) / (WINDOW * BATCH * BYTES),
               window[(WINDOW - 1) / 2] / 1e3, window[(WINDOW * 99 + 99) / 100 - 1] / 1e3,
               elapsed / 1e6);
        fflush(stdout);
        prior = total;
        prior_manifest = manifest;
    }
    OK(rs_close(s));
    uint64_t end_write = written, current;
    uint64_t bytes = disk_bytes(&current);
    OK(rs_verify("db"));
    options.maintenance_ms = 0;
    OK(rs_open_ex("db", &options, &s));
    audit();
    rs_stats before = status();
    /* Separate backlog from the live set. Keep catch-up out of foreground WA. */
    uint64_t drain_start = now();
    rs_result rc;
    while ((rc = rs_compact(s, NULL)) == RS_OK) {
    }
    assert(rc == RS_NOT_FOUND);
    OK(rs_checkpoint(s));
    uint64_t drain = now() - drain_start;
    audit();
    rs_stats after = status();
    assert(!after.pinned_segments && !after.open_batches && after.covered_seq == after.commit_seq);
    OK(rs_close(s));
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &options, &s));
    audit();
    assert(status().commit_seq == after.commit_seq);
    OK(rs_close(s));
    uint64_t final = disk_bytes(&current);
    assert(after.active_segment >= before.active_segment);
    assert(after.reclaimed_segments + after.sealed_segments ==
           after.active_segment - before.active_segment + before.sealed_segments);
    qsort(times, samples, sizeof *times, compare);
    printf("# PASS ms=%lu commits=%lu dir_before=%" PRIu64 " dir_after=%" PRIu64
           " sealed_before=%u sealed_after=%u catchup=%" PRIu64
           " wa=%.4f wa_incl_catchup=%.4f catchup_ms=%.1f p50_us=%.1f p99_us=%.1f\n",
           ms, windows * WINDOW, bytes, final, before.sealed_segments, after.sealed_segments,
           after.reclaimed_segments, (double)(end_write - initial) / (samples * BATCH * BYTES),
           (double)(written - initial) / (samples * BATCH * BYTES), drain / 1e6,
           times[(samples - 1) / 2] / 1e3, times[(samples * 99 + 99) / 100 - 1] / 1e3);
    free(times);
}
