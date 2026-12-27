#include "engine/internal.h"
#include "mapping/snapshot.h"
#include "base/budget.h"
#include "base/codec.h"
#include "live_count.h"
#include <assert.h>
#include <fcntl.h>
#include <inttypes.h>
#include <sys/stat.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef NDEBUG
#error "Reuse tests require assertions"
#endif
#define OK(expr) assert((expr) == RS_OK)
enum { TAIL = 17 };
static bool fallback, cloned, fail_trim, crash_trim, corrupt_clone, compare_reads;
static unsigned pages, scans, corrupt_page, fail_read;
static unsigned char pad[1 << 20];
static rs_options options;
static uint64_t keep;
static rs_store *s;
static uint64_t now(void);
static _Thread_local struct {
    uint64_t output_start, output_ready, check_start, check_ns, sync_start, sync_end;
    unsigned reads;
} profile;

void rs_test_point(const char *point) {
    if (!strncmp(point, "retire-", 7)) {
        if (!strcmp(point, "retire-output-start"))
            profile.output_start = now();
        if (!strcmp(point, "retire-output-ready"))
            profile.output_ready = now();
        if (!strcmp(point, "retire-check-start"))
            profile.check_start = now();
        if (!strcmp(point, "retire-check-end")) {
            profile.check_ns += now() - profile.check_start;
            profile.check_start = 0;
        }
        if (!strcmp(point, "retire-sync-start"))
            profile.sync_start = now();
        if (!strcmp(point, "retire-sync-end"))
            profile.sync_end = now();
    }
    if (!strcmp(point, "gc-source-scan"))
        scans++;
    if (!strcmp(point, "snapshot-page"))
        pages++;
    if (!strcmp(point, "snapshot-cloned"))
        cloned = true;
    if (corrupt_clone && !strcmp(point, "snapshot-cloned")) {
        char name[32];
        rsi_backend_name(name, s->index.base.generation + 1);
        int fd = openat(s->dir, name, O_RDWR);
        uint8_t page[PAGE];
        off_t offset = PREFIX + (off_t)corrupt_page * PAGE;
        assert(fd >= 0 && pread(fd, page, PAGE, offset) == PAGE);
        page[16] ^= 1;
        if (corrupt_page == SNAPSHOT_BATCH_PAGES) {
            /* A self-consistent wrong page must still fail the directory check. */
            rsi_set32(page + 12, 0);
            rsi_set32(page + 12, rsi_crc(page, PAGE));
        }
        assert(pwrite(fd, page, PAGE, offset) == PAGE && !close(fd));
    }
    if (crash_trim && !strcmp(point, "snapshot-truncated"))
        _exit(77);
}
bool rs_test_fail(const char *point) {
    if (profile.check_start && !strcmp(point, "read")) {
        profile.reads++;
        return profile.reads == fail_read;
    }
    return (fallback && !strcmp(point, "clone-unavailable")) ||
           (fail_trim && !strcmp(point, "snapshot-truncate"));
}
static uint64_t now(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
static void check(uint64_t id) {
    uint64_t v;
    size_t n = sizeof v;
    OK(rs_get(s, id, &v, &n, NULL));
    assert(n == sizeof v && v == id);
}
static void audit(void) {
    rs_stats st;
    OK(rs_status(s, &st));
    assert(count_live(s) == keep);
    check(1);
    check(2);
    check(keep);
    for (uint64_t id = keep + 1; id <= keep + TAIL; id++) {
        size_t n = 0;
        assert(rs_get(s, id, NULL, &n, NULL) == RS_NOT_FOUND);
    }
}
static void seed(void) {
    OK(rs_create_ex("db", &options, &s));
    /* Only RID 1 survives in the first segment. Relocation changes page 0. */
    for (uint64_t first = 1; first <= keep + TAIL;) {
        rs_batch *b;
        OK(rs_begin(s, &b));
        uint64_t start;
        uint32_t n = keep + TAIL + 1 - first < 512 ? keep + TAIL + 1 - first : 512;
        OK(rs_allocate_range(b, n, &start));
        assert(first == start);
        for (unsigned j = 0; j < n; j++, first++) {
            if (first == 2) {
                /* Leave segment 2 with only an obsolete Put. */
                for (unsigned i = 0; i < 3; i++)
                    OK(rs_put(b, first, pad, sizeof pad));
            }
            OK(rs_put(b, first, &first, sizeof first));
        }
        OK(rs_commit(b, NULL));
    }
    OK(rs_checkpoint(s));
    assert(s->index.base.pages == keep / ITEMS + 1);
}
/* Negative control: attempt a retirement before moving RID 1. The builder
 * must reject the reference even if the entire snapshot would be reused. */
static void refuse_live(void) {
    delta_table empty = {0};
    backend_input in = {.dir = s->dir,
                        .uuid = s->format.uuid,
                        .base = &s->index.base,
                        .frozen = &empty,
                        .retire = 1};
    backend_state out = {.fd = -1, .generation = s->index.base.generation + 1};
    OK(rsi_snapshot_directory(&s->index, &out, s->index.base.pages));
    entry scratch;
    cloned = false;
    assert(rsi_backend_build(&in, &scratch, &out) == RS_BUSY);
    assert(!close(out.fd));
    if (cloned) {
        corrupt_clone = true;
        assert(rsi_backend_build(&in, &scratch, &out) == RS_CORRUPT);
        corrupt_clone = false;
        assert(!close(out.fd));
    }
    if (cloned && s->index.base.pages == 33) {
        /* Only segment 2 is dead. Force the scan through the short final group. */
        in.retire = 2;
        profile.reads = 0;
        OK(rsi_backend_build(&in, &scratch, &out));
        assert(profile.reads == 33 && !close(out.fd));
        in.output = rsi_alloc(&s->budget, SNAPSHOT_BATCH_PAGES, PAGE);
        assert(in.output);
        unsigned bad[] = {15, 16, 32};
        corrupt_clone = true;
        for (unsigned i = 0; i < 3; i++) {
            corrupt_page = bad[i];
            profile.reads = 0;
            assert(rsi_backend_build(&in, &scratch, &out) == RS_CORRUPT);
            assert(profile.reads == i + 1 && !close(out.fd));
        }
        corrupt_clone = false;
        corrupt_page = 0;
        fail_read = 2;
        profile.reads = 0;
        assert(rsi_backend_build(&in, &scratch, &out) == RS_IO);
        assert(profile.reads == fail_read && !close(out.fd));
        fail_read = 0;
        /* Read 16 pages, emit one identical page, then read another 16.
         * Reusing the output buffer must not overwrite a pending write. */
        entry middle = {.id = s->index.base.first[16]};
        OK(rsi_backend_lookup(&s->index.base, middle.id, &middle.addr));
        delta_table delta = {.items = &middle, .slots = 1, .used = 1};
        in.frozen = &delta;
        scratch = middle;
        profile.reads = pages = 0;
        OK(rsi_backend_build(&in, &scratch, &out));
        assert(profile.reads == 2 && pages == 1 && out.pages == 33);
        assert(!memcmp(out.checksums, s->index.base.checksums, out.pages * 4));
        uint64_t addr;
        OK(rsi_backend_lookup(&out, middle.id, &addr));
        assert(addr == middle.addr && !close(out.fd));
        rsi_free(in.output);
    }
    if (cloned && compare_reads) {
        /* Alternate the order within each pair on one immutable snapshot.
         * Warm both modes before recording ten pairs. Never install the output. */
        in.retire = 2;
        in.frozen = &empty;
        uint8_t *buffer = rsi_alloc(&s->budget, SNAPSHOT_BATCH_PAGES, PAGE);
        assert(buffer);
        for (unsigned pair = 0; pair <= 10; pair++) {
            for (unsigned j = 0; j < 2; j++) {
                in.output = ((pair + j) % 2) ? buffer : NULL;
                unsigned width = in.output ? SNAPSHOT_BATCH_PAGES : 1;
                memset(&profile, 0, sizeof profile);
                OK(rsi_backend_build(&in, &scratch, &out));
                assert(out.pages == s->index.base.pages && out.live == s->index.base.live);
                assert(profile.reads == (out.pages + width - 1) / width);
                assert(!memcmp(out.checksums, s->index.base.checksums, out.pages * 4ull));
                assert(!close(out.fd));
                if (pair)
                    printf("pair=%u width=%u reads=%u check_ms=%.3f\n", pair, width, profile.reads,
                           profile.check_ns / 1e6);
            }
        }
        rsi_free(buffer);
    }
    rsi_free(out.first);
    check(1);
}
static void trim(void) {
    rs_batch *b;
    OK(rs_begin(s, &b));
    for (uint64_t id = keep + 1; id <= keep + TAIL; id++)
        OK(rs_delete(b, id));
    OK(rs_commit(b, NULL));
}
/* Leave the old CURRENT intact after a failed or interrupted truncate. */
static void interrupted(void) {
    OK(rs_close(s));
    pid_t pid = fork();
    assert(pid >= 0);
    if (!pid) {
        OK(rs_open_ex("db", &options, &s));
        trim();
        crash_trim = true;
        rs_checkpoint(s);
        _exit(1);
    }
    int status;
    assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 77);
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &options, &s));
    audit();
    fail_trim = true;
    assert(rs_checkpoint(s) == RS_IO);
    fail_trim = false;
    assert(rs_close(s) == RS_IO);
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &options, &s));
    audit();
}
static void report(const char *op, uint64_t start, unsigned expected) {
    double ms = (now() - start) / 1e6;
    assert(pages == (cloned ? expected : s->index.base.pages));
    printf("%s clone=%d pages=%u bytes=%" PRIu64 " ms=%.3f\n", op, cloned, pages,
           (uint64_t)PREFIX + (uint64_t)PAGE * pages, ms);
}
/* Removing the first key of the fourth page from the end shifts the
 * following pages. Reopen and verify every surviving key, including edges. */
static void shift_suffix(bool supported) {
    uint64_t hole = keep - 4 * ITEMS + 1;
    rs_batch *b;
    OK(rs_begin(s, &b));
    OK(rs_delete(b, hole));
    OK(rs_commit(b, NULL));
    pages = 0;
    cloned = false;
    OK(rs_checkpoint(s));
    assert(cloned == supported && pages == (supported ? 4 : keep / ITEMS));
    OK(rs_close(s));
    OK(rs_verify("db"));
    OK(rs_open_ex("db", &options, &s));
    for (uint64_t id = 1; id <= keep; id++) {
        if (id == hole) {
            size_t n = 0;
            assert(rs_get(s, id, NULL, &n, NULL) == RS_NOT_FOUND);
        } else
            check(id);
    }
}
/* A Commit after the cut can still depend on a pre-cut Put, even if the
 * RID has already been overwritten. Reopening must replay neither Commit. */
static void replay_dependency(bool checkpoint) {
    const char *path = checkpoint ? "precut" : "uncut";
    OK(rs_create_ex(path, &options, &s));
    rs_batch *long_batch, *other;
    uint64_t id, unused;
    OK(rs_begin(s, &long_batch));
    OK(rs_allocate(long_batch, &id));
    OK(rs_put(long_batch, id, pad, sizeof pad));
    OK(rs_begin(s, &other));
    OK(rs_allocate(other, &unused));
    OK(rs_put(other, unused, pad, sizeof pad));
    OK(rs_abort(other));
    if (checkpoint)
        OK(rs_checkpoint(s));
    uint32_t retired;
    scans = 0;
    assert(rs_compact(s, &retired) == RS_NOT_FOUND && !retired && !scans);
    OK(rs_commit(long_batch, NULL));
    OK(rs_begin(s, &other));
    OK(rs_put(other, id, &id, sizeof id));
    OK(rs_commit(other, NULL));
    OK(rs_close(s));
    OK(rs_open_ex(path, &options, &s));
    assert(count_live(s) == 1 && !s->segments.entries[0].verified_empty);
    uint64_t generation = s->index.base.generation;
    OK(rs_compact(s, &retired));
    assert(retired == 1 && scans == 1 && s->index.base.generation == generation + 1);
    assert(s->index.base.covered == 2);
    OK(rs_close(s));
    OK(rs_verify(path));
    OK(rs_open_ex(path, &options, &s));
    check(id);
    OK(rs_close(s));
}
/* 22,528 empty Put frames plus their Commits occupy over 1 MiB.
 * Scan their headers and check that the source is too dense to reclaim. */
static void dense_segment(void) {
    OK(rs_create_ex("dense", &options, &s));
    rs_batch *b;
    uint64_t first;
    for (unsigned i = 0; i < 22; i++) {
        OK(rs_begin(s, &b));
        OK(rs_allocate_range(b, 1024, &first));
        for (unsigned j = 0; j < 1024; j++)
            OK(rs_put(b, first + j, NULL, 0));
        OK(rs_commit(b, NULL));
    }
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &first));
    OK(rs_put(b, first, pad, sizeof pad));
    OK(rs_abort(b));
    assert(s->segments.count == 2 && count_live(s) == 22528);
    scans = 0;
    uint32_t retired;
    assert(rs_compact(s, &retired) == RS_NOT_FOUND && !retired && scans == 1);
    OK(rs_close(s));
}

static void run(bool full, bool bench) {
    fallback = full;
    if (!bench) {
        replay_dependency(false);
        replay_dependency(true);
    }
    seed();
    refuse_live();
    bool supported = cloned;
    if (compare_reads && !full && !supported)
        puts("SKIP paired reads: snapshot cloning unavailable");
    pages = 0;
    cloned = false;
    uint32_t retired;
    memset(&profile, 0, sizeof profile);
    uint64_t start = now();
    OK(rs_compact(s, &retired));
    assert(retired == 1 && cloned == supported);
    assert(profile.reads ==
           (supported ? (keep / ITEMS + SNAPSHOT_BATCH_PAGES - 1) / SNAPSHOT_BATCH_PAGES : 0));
    report("retire", start, 1);
    printf("phase_ms prepare=%.3f output=%.3f check=%.3f sync=%.3f reads=%u\n",
           (profile.output_start - start) / 1e6,
           (profile.output_ready - profile.output_start) / 1e6, profile.check_ns / 1e6,
           (profile.sync_end - profile.sync_start) / 1e6, profile.reads);
    uint64_t generation = s->index.base.generation;
    pages = scans = 0;
    cloned = false;
    start = now();
    OK(rs_compact(s, &retired));
    assert(retired == 2 && scans == 1 && !pages && !cloned && generation == s->index.base.generation);
    printf("empty scans=%u pages=%u ms=%.3f\n", scans, pages, (now() - start) / 1e6);
    check(1);
    if (supported && !bench)
        interrupted();
    else
        trim();
    pages = 0;
    cloned = false;
    start = now();
    OK(rs_checkpoint(s));
    assert(cloned == supported && s->index.base.pages == keep / ITEMS);
    report("trim", start, 0);
    audit();
    OK(rs_close(s));
    if (!bench)
        OK(rs_verify("db"));
    OK(rs_open_ex("db", &options, &s));
    audit();
    if (!bench)
        shift_suffix(supported);
    OK(rs_close(s));
}
int main(int argc, char **argv) {
    assert(argc == 3 && !chdir(argv[1]));
    options = rs_defaults();
    options.maintenance_ms = 0;
    char *end;
    unsigned long count = strtoul(argv[2], &end, 10);
    assert(!*end && count >= 32 && count <= 400000);
    keep = count * ITEMS;
    compare_reads = getenv("RS_COMPARE_READS") != NULL;
    if (count == 32)
        dense_segment();
    for (unsigned i = 0; i < 2; i++) {
        const char *dir = i ? "auto" : "full";
        assert(!mkdir(dir, 0700) && !chdir(dir));
        run(!i, count > 32);
        assert(!chdir(".."));
    }
    puts("reuse PASS");
}
