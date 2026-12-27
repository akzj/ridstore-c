#include "ridstore.h"
#include "base/codec.h"
#include "engine/internal.h"
#include "mapping/backend.h"
#include <assert.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define OK(expr) assert((expr) == RS_OK)
static atomic_bool hold, paused, hold_seal;
static _Atomic(const char *) crash;
static atomic_bool watch, syncing, release_sync;
static int remaining = -1;

static void tick(void) {
    nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
}
void rs_test_point(const char *where) {
    const char *point = crash;
    if (point && !strcmp(where, point))
        _exit(73);
    if (hold_seal && !strcmp(where, "before-seal")) {
        paused = true;
        while (hold_seal)
            tick();
        paused = false;
    }
    if (watch && !strcmp(where, "before-commit-sync"))
        syncing = true;
    if (!strcmp(where, "writer-drained") && hold) {
        paused = true;
        while (hold)
            tick();
        paused = false;
    }
}
/* Make each real pwrite transfer one byte. Fail the next transfer, or
 * fail sync if the entire group was written. */
bool rs_test_fail(const char *where) {
    if (syncing && !strcmp(where, "sync")) {
        paused = true;
        while (!release_sync)
            tick();
        paused = false;
    }
    if (remaining < 0)
        return false;
    if (!strcmp(where, "short"))
        return true;
    if (!strcmp(where, "sync"))
        return true;
    if (!strcmp(where, "write")) {
        if (!remaining)
            return true;
        remaining--;
    }
    return false;
}
static rs_options opts(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.flush_ms = 60000;
    return o;
}
static rs_stats stats(rs_store *s) {
    rs_stats st;
    OK(rs_status(s, &st));
    return st;
}
static void value(rs_store *s, uint64_t id, int want) {
    unsigned char data[256];
    size_t n = sizeof data;
    rs_result rc = rs_get(s, id, data, &n, NULL);
    if (!want) {
        assert(rc == RS_NOT_FOUND);
        return;
    }
    OK(rc);
    assert(n == (want > 9 ? 256 : 1));
    for (size_t i = 0; i < n; i++)
        assert(data[i] == want);
}
static rs_store *seed(const char *path) {
    rs_store *s;
    rs_options o = opts();
    OK(rs_create_ex(path, &o, &s));
    rs_batch *b;
    uint64_t id;
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, 2, &id));
    assert(id == 1);
    OK(rs_put(b, 1, "\1", 1));
    OK(rs_put(b, 2, "\2", 1));
    OK(rs_commit(b, NULL));
    return s;
}
typedef struct {
    rs_batch *b;
    pthread_t thread;
    rs_result result;
} job;
static void *submit(void *p) {
    job *j = p;
    j->result = rs_commit(j->b, NULL);
    return NULL;
}
static void enqueue(rs_store *s, job *j, unsigned depth) {
    assert(!pthread_create(&j->thread, NULL, submit, j));
    while (stats(s).queued_requests < depth)
        tick();
}

/* Segment 1 ends exactly at 352. A checkpoint drains Abort at offset 64
 * of segment 2. The next 248 bytes form two independent transactions. */
static void prefix(int cut) {
    char path[48], file[80];
    snprintf(path, sizeof path, "cut-%03d", cut);
    snprintf(file, sizeof file, "%s/seg-00000002", path);
    rs_store *s = seed(path);
    rs_batch *b;
    unsigned char pad[48] = {0};
    OK(rs_begin(s, &b));
    OK(rs_put(b, 1, pad, sizeof pad));
    OK(rs_abort(b));
    OK(rs_checkpoint(s));
    assert(stats(s).active_segment == 2 && stats(s).log_bytes == 352 + 88);
    job j[2] = {0};
    for (int i = 0; i < 2; i++)
        OK(rs_begin(s, &j[i].b));
    uint64_t bids[] = {rs_batch_id(j[0].b), rs_batch_id(j[1].b)};
    uint64_t id;
    OK(rs_allocate(j[1].b, &id));
    assert(id == 3);
    OK(rs_begin(s, &b));
    hold = true;
    OK(rs_delete(b, 1));
    while (!paused)
        tick();
    OK(rs_put(j[0].b, 1, "\3", 1));
    OK(rs_delete(j[0].b, 2));
    enqueue(s, &j[0], 4);
    OK(rs_put(j[1].b, 1, "\4", 1));
    OK(rs_put(j[1].b, 3, "\5", 1));
    enqueue(s, &j[1], 7);
    remaining = cut;
    hold = false;
    for (int i = 0; i < 2; i++) {
        assert(!pthread_join(j[i].thread, NULL));
        assert(j[i].result == RS_UNKNOWN);
    }
    assert(!remaining);
    remaining = -1;
    rs_batch_info info;
    assert(rs_batch_status(s, bids[0], &info) == RS_IO);
    assert(rs_abort(b) == RS_IO);
    assert(rs_close(s) == RS_IO);
    struct stat st;
    assert(!stat(file, &st) && st.st_size == 88 + cut);
    bool boundary = cut == 0 || cut == 40 || cut == 104 || cut == 144 || cut == 184 || cut == 248;
    assert(rs_verify(path) == (boundary ? RS_OK : RS_CORRUPT));
    assert(!stat(file, &st) && st.st_size == 88 + cut);
    for (int round = 0; round < 2; round++) {
        OK(rs_open(path, &s));
        value(s, 1, cut < 104 ? 1 : cut < 248 ? 3 : 4);
        value(s, 2, cut < 104 ? 2 : 0);
        value(s, 3, cut == 248 ? 5 : 0);
        assert(stats(s).commit_seq == (uint64_t)(1 + (cut >= 104) + (cut == 248)));
        for (unsigned i = 0; i < 2; i++) {
            bool replayed = !round && cut >= (i ? 248 : 104);
            OK(rs_batch_status(s, bids[i], &info));
            assert(info.state == (replayed ? RS_BATCH_COMMITTED : RS_BATCH_EXPIRED));
            assert(info.commit_seq == (replayed ? 2 + i : 0));
        }
        if (!round)
            OK(rs_checkpoint(s));
        OK(rs_close(s));
        OK(rs_verify(path));
    }
}

static void reject_input(const char *file) {
    rs_store *s;
    assert(!rename(file, "inputs/saved"));
    /* No peer will ever open the FIFO. Bound a regression in blocking open. */
    assert(!mkfifo(file, 0600));
    alarm(5);
    assert(rs_verify("inputs") == RS_CORRUPT);
    assert(rs_open("inputs", &s) == RS_CORRUPT && !s);
    alarm(120);
    assert(!unlink(file));
    assert(!mkdir(file, 0700));
    assert(rs_verify("inputs") == RS_CORRUPT);
    assert(rs_open("inputs", &s) == RS_CORRUPT && !s);
    assert(!rmdir(file));
    assert(!symlink("saved", file));
    assert(rs_verify("inputs") == RS_CORRUPT);
    assert(rs_open("inputs", &s) == RS_CORRUPT && !s);
    assert(!unlink(file));
    assert(rs_verify("inputs") == RS_CORRUPT);
    assert(rs_open("inputs", &s) == RS_CORRUPT && !s);
    assert(!rename("inputs/saved", file));
    OK(rs_verify("inputs"));
}

static void checkpoint_inputs(void) {
    rs_store *s = seed("inputs");
    OK(rs_checkpoint(s));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    reject_input("inputs/map-0000000000000002");
#if defined(RSI_RADIX) || defined(RSI_LSM)
    reject_input("inputs/map-0000000000000001");
#endif
    reject_input("inputs/CURRENT");
    reject_input("inputs/seg-00000001");
    OK(rs_open("inputs", &s));
    value(s, 1, 1);
    value(s, 2, 2);
    OK(rs_close(s));
}

/* Deliberately bypass GC's source scan. A newly encoded page must
 * reject a live source address even if it came from an older leaf. */
static void reject_retired_output(void) {
    rs_store *s = seed("excluded");
    OK(rs_checkpoint(s));
    mapping *m = &s->index;
    delta_table frozen = {.used = 1};
    backend_input in = {.dir = s->dir, .owner = m, .uuid = m->uuid, .base = &m->base,
                        .frozen = &frozen, .retire = 1};
    backend_state out = {.fd = -1, .generation = 2, .covered = m->seq};
    entry change = {.id = 2};
    OK(rsi_backend_lookup(&m->base, 2, &change.addr));
    assert(change.addr >> 32 == 1);
    OK(rsi_backend_prepare(m, &out, rsi_backend_bytes(&m->base, 1)));
    assert(rsi_backend_build(&in, &change, &out) == RS_BUSY);
    rsi_backend_close(&out);
#ifdef RSI_RADIX
    /* Deleting RID 2 still copies RID 1 into the replacement leaf. */
    change.addr = 0;
    out = (backend_state){.fd = -1, .generation = 2, .covered = m->seq};
    OK(rsi_backend_prepare(m, &out, rsi_backend_bytes(&m->base, 1)));
    assert(rsi_backend_build(&in, &change, &out) == RS_BUSY);
    rsi_backend_close(&out);
#endif
    OK(rs_close(s));
    OK(rs_verify("excluded"));
    OK(rs_open("excluded", &s));
    value(s, 1, 1);
    value(s, 2, 2);
    OK(rs_close(s));
}

/* A stale page from the same file position has a valid page CRC and
 * still points at a valid Put for the same RID. */
static void stale_page(void) {
    rs_store *s = seed("stale");
    OK(rs_checkpoint(s));
    unsigned char page[4096];
    int fd = open("stale/map-0000000000000001", O_RDONLY);
    assert(fd >= 0 && pread(fd, page, sizeof page, 64) == sizeof page && !close(fd));
    rs_batch *b;
    OK(rs_begin(s, &b));
    OK(rs_put(b, 1, "\3", 1));
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    value(s, 1, 3);
    fd = open("stale/map-0000000000000002", O_RDWR);
    assert(fd >= 0 && pwrite(fd, page, sizeof page, 64) == sizeof page && !close(fd));
    unsigned char buf;
    size_t n = 1;
    assert(rs_get(s, 1, &buf, &n, NULL) == RS_CORRUPT);
    OK(rs_close(s));
    rs_result verify = rs_verify("stale"), opened = rs_open("stale", &s);
    assert(verify == RS_CORRUPT && opened == RS_CORRUPT);
}

#if !defined(RSI_RADIX) && !defined(RSI_LSM)
static void legacy(void) {
    rs_store *s = seed("legacy");
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    unsigned char h[64];
    int fd = open("legacy/map-0000000000000001", O_RDWR);
    assert(fd >= 0 && pread(fd, h, sizeof h, 0) == sizeof h);
    assert(!memcmp(h + 52, "CRC1", 4));
    memset(h + 52, 0, 8);
    rsi_set32(h + 60, rsi_crc(h, 60));
    assert(pwrite(fd, h, sizeof h, 0) == sizeof h && !close(fd));
    OK(rs_verify("legacy"));
    OK(rs_open("legacy", &s));
    value(s, 1, 1);
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    fd = open("legacy/map-0000000000000002", O_RDONLY);
    assert(fd >= 0 && pread(fd, h, sizeof h, 0) == sizeof h && !close(fd));
    assert(!memcmp(h + 52, "CRC1", 4));
    OK(rs_verify("legacy"));
}

#else
#include "mapping/runs.h"
static void merge_crash(const char *path, const char *point) {
    rs_store *s = seed(path);
    for (unsigned i = 0; i < MAX_RUNS; i++)
        OK(rs_checkpoint(s));
    OK(rs_close(s));
    pid_t pid = fork();
    assert(pid >= 0);
    if (!pid) {
        rs_options o = opts();
        OK(rs_open_ex(path, &o, &s));
        rs_batch *b;
        OK(rs_begin(s, &b));
        OK(rs_delete(b, 1));
        OK(rs_commit(b, NULL));
        crash = point;
        rs_checkpoint(s);
        _exit(1);
    }
    int status;
    assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 73);
    OK(rs_verify(path));
    OK(rs_open(path, &s));
    value(s, 1, 0);
    value(s, 2, 2);
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    OK(rs_verify(path));
    char file[80];
    snprintf(file, sizeof file, "%s/map-0000000000000001", path);
    assert(access(file, F_OK) != 0);
}
static void missing_parent(void) {
    rs_store *s = seed("missing");
    OK(rs_checkpoint(s));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    assert(!unlink("missing/map-0000000000000001"));
    assert(rs_open("missing", &s) == RS_CORRUPT && !s);
    assert(rs_verify("missing") == RS_CORRUPT);
}
#endif
/* With just the active segment the 02 array is one zero word, at
 * the same offset as the 04 legacy boundary. */
static void upgrade_exit(const char *path, const char *point) {
    rs_store *s = seed(path);
    assert(stats(s).active_segment == 1);
    OK(rs_close(s));
    char file[64];
    snprintf(file, sizeof file, "%s/CURRENT", path);
    uint8_t h[92];
    int fd = open(file, O_RDWR);
    assert(fd >= 0 && read(fd, h, sizeof h) == sizeof h);
    memcpy(h + 6, "02", 2);
    rsi_set32(h + 88, rsi_crc(h, 88));
    assert(pwrite(fd, h, sizeof h, 0) == sizeof h && !close(fd));
    pid_t child = fork();
    assert(child >= 0);
    if (!child) {
        crash = point;
        OK(rs_open(path, &s));
        _exit(1);
    }
    int status;
    assert(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 73);
    OK(rs_verify(path));
    fd = open(file, O_RDONLY);
    assert(fd >= 0 && read(fd, h, sizeof h) == sizeof h && !close(fd));
    assert(!memcmp(h + 6, !strcmp(point, "before-install") ? "02" : "04", 2));
    OK(rs_open(path, &s));
    value(s, 1, 1);
    value(s, 2, 2);
    OK(rs_close(s));
    OK(rs_verify(path));
}

static void long_batch(const char *point, bool committed) {
    pid_t child = fork();
    assert(child >= 0);
    if (!child) {
        alarm(15);
        rs_store *s = seed(point);
        job j = {0};
        OK(rs_begin(s, &j.b));
        unsigned char block[256];
        for (unsigned i = 1; i <= 2; i++) {
            memset(block, 10 + i, sizeof block);
            OK(rs_put(j.b, i, block, sizeof block));
        }
        rs_batch *b;
        uint64_t id;
        OK(rs_begin(s, &b));
        OK(rs_allocate(b, &id));
        OK(rs_put(b, id, "\3", 1));
        OK(rs_commit(b, NULL));
        OK(rs_checkpoint(s));
        uint32_t retired;
        assert(stats(s).pinned_segments == 2);
        OK(rs_compact(s, &retired));
        assert(retired == 1 && stats(s).pinned_segments == 2);
        assert(rs_compact(s, NULL) == RS_NOT_FOUND);
        value(s, 1, 1);
        value(s, 2, 2);
        if (!strcmp(point, "abort")) {
            OK(rs_abort(j.b));
            OK(rs_checkpoint(s));
        } else if (!strcmp(point, "ack")) {
            hold_seal = watch = true;
            assert(!pthread_create(&j.thread, NULL, submit, &j));
            while (!paused)
                tick();
            /* Reads remain available while the successor is unpublished. */
            value(s, 1, 1);
            value(s, 2, 2);
            hold_seal = false;
            while (!syncing || !paused)
                tick();
            /* Both addresses must stay pinned after the Batch is recycled. */
            assert(stats(s).pinned_segments == 2);
            assert(rs_compact(s, NULL) == RS_NOT_FOUND);
            value(s, 1, 1);
            value(s, 2, 2);
            release_sync = true;
            assert(!pthread_join(j.thread, NULL));
            OK(j.result);
            assert(!stats(s).pinned_segments);
        } else {
            crash = point;
            OK(rs_commit(j.b, NULL));
            _exit(1);
        }
        _exit(73);
    }
    int status;
    assert(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 73);
    for (int pass = 0; pass < 2; pass++) {
        OK(rs_verify(point));
        rs_store *s;
        OK(rs_open(point, &s));
        value(s, 1, committed ? 11 : 1);
        value(s, 2, committed ? 12 : 2);
        value(s, 3, 3);
        rs_stats st = stats(s);
        assert(st.commit_seq == (committed ? 4u : 3u) && !st.pinned_segments && !st.open_batches);
        if (!pass)
            OK(rs_checkpoint(s));
        OK(rs_close(s));
    }
}

int main(int argc, char **argv) {
    assert(argc == 2 && !chdir(argv[1]));
    alarm(120);
    upgrade_exit("upgrade-pre", "before-install");
    upgrade_exit("upgrade-post", "after-rename");
    checkpoint_inputs();
    reject_retired_output();
    stale_page();
#if !defined(RSI_RADIX) && !defined(RSI_LSM)
    legacy();
#else
    missing_parent();
    merge_crash("pre", "before-install");
    merge_crash("post", "after-rename");
    merge_crash("partial", "merge-unlink");
#endif
    long_batch("abort", false);
    long_batch("before-seal", false);
    long_batch("after-seal", false);
    long_batch("before-commit-sync", false);
    long_batch("after-commit-sync", true);
    long_batch("ack", true);
    for (int cut = 0; cut <= 248; cut++)
        prefix(cut);
    puts("PASS snapshot generations, 6 long-batch exits, 249 group write prefixes");
}
