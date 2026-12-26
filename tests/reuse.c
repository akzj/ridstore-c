#include "snapshot.h"
#include "budget.h"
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
static bool fallback, cloned, fail_trim, crash_trim, corrupt_clone;
static unsigned pages;
static rs_options options;
static uint64_t keep;
static rs_store *s;

void rs_test_point(const char *point) {
    if (!strcmp(point, "snapshot-page"))
        pages++;
    if (!strcmp(point, "snapshot-cloned"))
        cloned = true;
    if (corrupt_clone && !strcmp(point, "snapshot-cloned")) {
        char name[32];
        rsi_snapshot_name(name, s->base.generation + 1);
        int fd = openat(s->dir, name, O_RDWR);
        unsigned char byte;
        assert(fd >= 0 && pread(fd, &byte, 1, PREFIX + 16) == 1);
        byte ^= 1;
        assert(pwrite(fd, &byte, 1, PREFIX + 16) == 1 && !close(fd));
    }
    if (crash_trim && !strcmp(point, "snapshot-truncated"))
        _exit(77);
}
bool rs_test_fail(const char *point) {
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
    assert(st.live_records == keep);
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
    static unsigned char pad[1 << 20];
    for (uint64_t first = 1; first <= keep + TAIL;) {
        rs_batch *b;
        OK(rs_begin(s, &b));
        uint64_t start;
        uint32_t n = keep + TAIL + 1 - first < 512 ? keep + TAIL + 1 - first : 512;
        OK(rs_allocate_range(b, n, &start));
        assert(first == start);
        for (unsigned j = 0; j < n; j++, first++) {
            if (first == 2) {
                OK(rs_put(b, first, pad, sizeof pad));
                OK(rs_put(b, first, pad, sizeof pad));
            }
            OK(rs_put(b, first, &first, sizeof first));
        }
        OK(rs_commit(b, NULL));
    }
    OK(rs_checkpoint(s));
    assert(s->base.pages == keep / ITEMS + 1);
}
/* Negative control: attempt a retirement before moving RID 1. The builder
 * must reject the reference even if the entire snapshot would be reused. */
static void refuse_live(void) {
    delta_table empty = {0};
    snapshot_input in = {
        .dir = s->dir, .uuid = s->format.uuid, .base = &s->base, .frozen = &empty, .retire = 1};
    snapshot_state out = {.fd = -1, .generation = s->base.generation + 1};
    OK(rsi_snapshot_directory(s, &out, s->base.pages));
    entry scratch;
    cloned = false;
    assert(rsi_snapshot_build(&in, &scratch, &out) == RS_BUSY);
    assert(!close(out.fd));
    if (cloned) {
        corrupt_clone = true;
        assert(rsi_snapshot_build(&in, &scratch, &out) == RS_CORRUPT);
        corrupt_clone = false;
        assert(!close(out.fd));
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
    assert(pages == (cloned ? expected : s->base.pages));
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
static void run(bool full, bool bench) {
    fallback = full;
    seed();
    refuse_live();
    bool supported = cloned;
    pages = 0;
    cloned = false;
    uint32_t retired;
    uint64_t start = now();
    OK(rs_compact(s, &retired));
    assert(retired == 1 && cloned == supported);
    report("retire", start, 1);
    check(1);
    if (supported && !bench)
        interrupted();
    else
        trim();
    pages = 0;
    cloned = false;
    start = now();
    OK(rs_checkpoint(s));
    assert(cloned == supported && s->base.pages == keep / ITEMS);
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
    for (unsigned i = 0; i < 2; i++) {
        const char *dir = i ? "auto" : "full";
        assert(!mkdir(dir, 0700) && !chdir(dir));
        run(!i, count > 32);
        assert(!chdir(".."));
    }
    puts("reuse PASS");
}
