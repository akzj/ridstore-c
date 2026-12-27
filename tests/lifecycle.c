#include "base/codec.h"
#include "engine/channel.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define OK(expr) assert((expr) == RS_OK)
static _Atomic(const char *) fault;
bool rs_test_fail(const char *where) {
    const char *name = atomic_load(&fault);
    return name && !strcmp(name, where) && atomic_compare_exchange_strong(&fault, &name, NULL);
}
/* Hold a due tick outside serial until Close has published stop. */
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static bool intercept, due, stopped, late_freeze;
static _Thread_local rs_store *during_cut;
static void write_during_cut(rs_store *s);
void rs_test_point(const char *where) {
    if (during_cut && !strcmp(where, "frozen")) {
        rs_store *s = during_cut;
        during_cut = NULL;
        write_during_cut(s);
    }
    if (!intercept)
        return;
    if (!strcmp(where, "maintenance-due")) {
        pthread_mutex_lock(&gate);
        due = true;
        pthread_cond_signal(&changed);
        while (!stopped)
            pthread_cond_wait(&changed, &gate);
        pthread_mutex_unlock(&gate);
    } else if (!strcmp(where, "maintenance-stop")) {
        pthread_mutex_lock(&gate);
        stopped = true;
        pthread_cond_signal(&changed);
        pthread_mutex_unlock(&gate);
    } else if (!strcmp(where, "frozen"))
        late_freeze = true;
}

static rs_options options(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    return o;
}

static uint64_t put(rs_store *s, uint64_t id, size_t n, char value) {
    rs_batch *b;
    char data[256];
    memset(data, value, sizeof data);
    OK(rs_begin(s, &b));
    if (!id)
        OK(rs_allocate(b, &id));
    OK(rs_put(b, id, data, n));
    OK(rs_commit(b, NULL));
    return id;
}

static rs_token read_value(rs_store *s, uint64_t id, size_t n, char value) {
    rs_token t;
    char data[256];
    size_t len = sizeof data;
    OK(rs_get(s, id, data, &len, &t));
    assert(len == n);
    for (size_t i = 0; i < n; ++i)
        assert(data[i] == value);
    return t;
}

static void reopen(void) {
    rs_store *s;
    rs_options o = options();
    OK(rs_create_ex("tokens", &o, &s));
    rs_store *other = s;
    assert(rs_open(NULL, &other) == RS_INVALID && !other);
    other = s;
    assert(rs_create_ex(NULL, &o, &other) == RS_INVALID && !other);
    uint64_t id = put(s, 0, 1, 'A');
    rs_token old = read_value(s, id, 1, 'A');
    OK(rs_close(s));
    OK(rs_open_ex("tokens", &o, &s));
    rs_token now = read_value(s, id, 1, 'A');
    assert(old.addr == now.addr);
    rs_batch *b;
    OK(rs_begin(s, &b));
    assert(rs_expect(b, id, &old) == RS_INVALID);
    OK(rs_expect(b, id, &now));
    OK(rs_put(b, id, "B", 1));
    OK(rs_commit(b, NULL));
    OK(rs_close(s));
}

static void reclaim(const char *path, const char *failure, bool removed) {
    rs_store *s;
    rs_options o = options();
    OK(rs_create_ex(path, &o, &s));
    uint64_t live = put(s, 0, 100, 'A');
    uint64_t other = put(s, 0, 200, 'B');
    for (int i = 0; i < 3; ++i)
        put(s, other, 200, 'C');
    OK(rs_close(s));
    o.queue_bytes = sizeof(request);
    OK(rs_open_ex(path, &o, &s));
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.sealed_segments == 1);
    uint32_t retired = 0;
    fault = failure;
    assert(rs_compact(s, &retired) == RS_IO && !fault && !retired);
    OK(rs_status(s, &st));
    assert(!st.reclaimed_segments && st.sealed_segments == 1 && !st.open_batches);
    char file[128];
    snprintf(file, sizeof file, "%s/seg-00000001", path);
    assert((access(file, F_OK) != 0) == removed);
    read_value(s, live, 100, 'A');
    uint64_t scans = st.gc_scans;
    uint64_t checkpoints = st.checkpoints;
    OK(rs_compact(s, &retired));
    assert(retired == 1);
    OK(rs_status(s, &st));
    assert(st.reclaimed_segments == 1 && !st.sealed_segments);
    assert(st.gc_scans == scans && st.checkpoints == checkpoints);
    OK(rs_close(s));
    OK(rs_verify(path));
    OK(rs_open_ex(path, &o, &s));
    read_value(s, live, 100, 'A');
    read_value(s, other, 200, 'C');
    OK(rs_close(s));
}

/* Run on the compactor thread after the cut. The real Writer and Flusher
 * finish these commits before the builder can install its new root. */
static void write_during_cut(rs_store *s) {
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.frozen_entries == 1 && st.sealed_segments == 1);
    for (int i = 0; i < 10; i++)
        put(s, 1, 200, 'a' + i);
    OK(rs_status(s, &st));
    assert(st.delta_entries == 1 && st.sealed_segments >= 4);
}

static void reclaim_race(const char *path, const char *failure, bool installed) {
    rs_options o = options();
    rs_store *s;
    OK(rs_create_ex(path, &o, &s));
    uint64_t live = put(s, 0, 100, 'A');
    assert(live == 1);
    uint64_t other = put(s, 0, 200, 'B');
    for (int i = 0; i < 3; i++)
        put(s, other, 200, 'C');
    OK(rs_checkpoint(s)); /* Next cut follows relocation of RID 1. */
    rs_stats before, after;
    OK(rs_status(s, &before));
    assert(before.sealed_segments == 1);
    during_cut = s;
    fault = failure;
    uint32_t retired;
    assert(rs_compact(s, &retired) == RS_IO && !retired && !fault && !during_cut);
    assert(rs_status(s, &after) == (installed ? RS_OK : RS_IO));
    assert(after.commit_seq == before.commit_seq + 11 && !after.reclaimed_segments);
    assert(after.covered_seq == before.commit_seq + installed);
    assert(!after.pinned_segments && !after.open_batches);
    if (installed) {
        read_value(s, live, 200, 'j');
        uint64_t scans = after.gc_scans;
        OK(rs_compact(s, &retired));
        assert(retired == 1);
        OK(rs_status(s, &after));
        assert(after.gc_scans == scans && after.checkpoints == before.checkpoints + 1);
    } else {
        assert(rs_compact(s, &retired) == RS_IO && !retired);
    }
    assert(rs_close(s) == (installed ? RS_OK : RS_IO));
    OK(rs_verify(path));
    OK(rs_open_ex(path, &o, &s));
    rs_stats recovered;
    OK(rs_status(s, &recovered));
    assert(recovered.commit_seq == after.commit_seq && recovered.covered_seq == after.covered_seq);
    assert(recovered.sealed_segments == after.sealed_segments);
    read_value(s, live, 200, 'j');
    read_value(s, other, 200, 'C');
    OK(rs_close(s));
}

static int run_tool(const char *tool, const char *op, const char *from, const char *to) {
    pid_t pid = fork();
    assert(pid >= 0);
    if (!pid) {
        execl(tool, tool, op, from, to, (char *)NULL);
        _exit(127);
    }
    int status;
    assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status));
    return WEXITSTATUS(status);
}

static void restore_branch(const char *tool) {
    rs_options o = options();
    rs_store *s;
    OK(rs_create_ex("source", &o, &s));
    uint64_t id = put(s, 0, 1, 'A');
    assert(run_tool(tool, "backup", "source", "backup") == 1);
    assert(access("backup", F_OK) != 0);
    OK(rs_close(s));
    assert(!run_tool(tool, "backup", "source", "backup"));
    OK(rs_open_ex("source", &o, &s));
    put(s, id, 1, 'B');
    rs_token old = read_value(s, id, 1, 'B');
    OK(rs_close(s));
    assert(!run_tool(tool, "restore", "backup", "restored"));
    OK(rs_open_ex("restored", &o, &s));
    put(s, id, 1, 'C');
    rs_token now = read_value(s, id, 1, 'C');
    assert(old.addr == now.addr && memcmp(old.instance, now.instance, sizeof old.instance));
    rs_batch *b;
    OK(rs_begin(s, &b));
    assert(rs_expect(b, id, &old) == RS_INVALID);
    OK(rs_abort(b));
    read_value(s, id, 1, 'C');
    OK(rs_close(s));
}

/* A caller can store pages ending in their own CRC32C. Such pages have
 * the same outer CRC even when their contents differ. */
static void backup_branch(const char *tool) {
    rs_options o = options();
    for (unsigned i = 0; i < 2; i++) {
        const char *branch = i ? "right" : "left";
        assert(!run_tool(tool, "restore", "backup", branch));
        rs_store *s;
        OK(rs_open_ex(branch, &o, &s));
        uint8_t page[8];
        rsi_set32(page, i);
        rsi_set32(page + 4, rsi_crc(page, 4));
        rs_batch *b;
        OK(rs_begin(s, &b));
        OK(rs_put(b, 1, page, sizeof page));
        OK(rs_commit(b, NULL));
        OK(rs_close(s));
        assert(!run_tool(tool, "backup", branch, i ? "right-bak" : "left-bak"));
    }
    assert(!rename("left-bak/seg-00000001", "right-bak/seg-00000001"));
    OK(rs_verify("right-bak"));
    assert(run_tool(tool, "restore", "right-bak", "mixed") == 1);
    assert(access("mixed", F_OK) != 0);
}

static void watermark(void) {
    rs_options o = options();
    rs_store *s;
    OK(rs_create_ex("tail", &o, &s));
    uint64_t id = put(s, 0, 1, 'A');
    OK(rs_checkpoint(s));
    const char *path = "tail/seg-00000001";
    struct stat st;
    assert(!stat(path, &st));
    off_t cut = st.st_size;
    put(s, id, 1, 'B');
    OK(rs_close(s));
    o.minimum_commit_seq = 2;
    OK(rs_open_ex("tail", &o, &s));
    read_value(s, id, 1, 'B');
    OK(rs_close(s));
    /* A short tail below the caller's floor must not be repaired. */
    assert(!truncate(path, cut + 1));
    assert(rs_open_ex("tail", &o, &s) == RS_CORRUPT && !s);
    assert(!stat(path, &st) && st.st_size == cut + 1);
    assert(!truncate(path, cut));
    assert(rs_open_ex("tail", &o, &s) == RS_CORRUPT && !s);
    /* Structural verification alone cannot detect a complete missing suffix. */
    OK(rs_verify("tail"));
    o.minimum_commit_seq = 1;
    OK(rs_open_ex("tail", &o, &s));
    read_value(s, id, 1, 'A');
    OK(rs_close(s));
}

/* Both databases have valid frames at the same RID and offset. Only
 * the segment header distinguishes the two payloads on a fresh open. */
static void foreign_segment(void) {
    rs_options o = options();
    o.max_open_segments = 1;
    rs_store *s;
    for (unsigned i = 0; i < 2; ++i) {
        OK(rs_create_ex(i ? "local" : "foreign", &o, &s));
        assert(put(s, 0, 100, i ? 'A' : 'X') == 1);
        uint64_t other = put(s, 0, 200, 'B');
        for (int j = 0; j < 3; j++)
            put(s, other, 200, 'C');
        OK(rs_checkpoint(s));
        OK(rs_close(s));
    }
    OK(rs_open_ex("local", &o, &s));
    read_value(s, 1, 100, 'A');
    read_value(s, 2, 200, 'C'); /* Evict the sealed segment. */
    const char *local = "local/seg-00000001", *foreign = "foreign/seg-00000001";
    assert(!rename(local, "original") && !rename(foreign, local));
    char data[100] = {0};
    size_t len = sizeof data;
    assert(rs_get(s, 1, data, &len, NULL) == RS_CORRUPT && !data[0]);
    uint32_t retired;
    assert(rs_compact(s, &retired) == RS_CORRUPT && !retired);
    rs_stats st;
    OK(rs_status(s, &st));
    assert(!st.open_segments && !st.gc_copy_bytes && !st.reclaimed_segments);
    assert(!rename(local, foreign));
    /* Non-regular files must not block a reader holding the state lock. */
    assert(!mkfifo(local, 0600));
    assert(rs_get(s, 1, data, &len, NULL) == RS_CORRUPT);
    assert(!unlink(local) && !rename("original", local));
    read_value(s, 1, 100, 'A');
    OK(rs_compact(s, &retired));
    assert(retired == 1);
    read_value(s, 1, 100, 'A');
    OK(rs_close(s));
    OK(rs_verify("local"));
    OK(rs_verify("foreign"));
}

/* Segment 1 needs relocation. Later segments are empty and already
 * excluded by the checkpoint. No new log record can be admitted. */
static void low_space_gc(void) {
    rs_store *s;
    rs_options o = options();
    OK(rs_create_ex("low-space", &o, &s));
    uint64_t live = put(s, 0, 100, 'A');
    uint64_t other = put(s, 0, 200, 'B');
    for (int i = 0; i < 14; i++)
        put(s, other, 200, 'C');
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    o.reserve_bytes = o.gc_reserve_bytes = UINT64_MAX;
    OK(rs_open_ex("low-space", &o, &s));
    rs_stats before, after;
    OK(rs_status(s, &before));
    assert(before.sealed_segments >= 2);
    uint32_t id;
    for (uint32_t i = 2; i <= before.sealed_segments; i++) {
        OK(rs_compact(s, &id));
        assert(id == i);
    }
    assert(rs_compact(s, &id) == RS_NO_SPACE && !id);
    OK(rs_status(s, &after));
    assert(after.sealed_segments == 1 && !after.checkpoints && !after.open_batches);
    assert(after.commit_seq == before.commit_seq && after.space_rejections);
    assert(after.log_bytes < before.log_bytes && after.buffer_writes == 0);
    read_value(s, live, 100, 'A');
    read_value(s, other, 200, 'C');
    OK(rs_close(s));
    OK(rs_verify("low-space"));
    o = options();
    OK(rs_open_ex("low-space", &o, &s));
    OK(rs_compact(s, &id));
    assert(id == 1);
    read_value(s, live, 100, 'A');
    OK(rs_close(s));
}

/* Replace an obsolete name with a directory to force a real unlinkat
 * failure while the old root remains readable through its open fd. */
enum cleanup_retry { NEXT_CHECKPOINT, CLEAN_CLOSE, REOPEN };
static void mapping_cleanup(const char *path, enum cleanup_retry retry) {
    rs_store *s;
    rs_options o = options();
    OK(rs_create_ex(path, &o, &s));
    uint64_t id = put(s, 0, 1, 'A');
    OK(rs_checkpoint(s));
#if defined(RSI_LSM) || defined(RSI_RADIX)
    /* The ninth generation replaces the first eight runs. */
    for (unsigned i = 2; i <= 8; ++i)
        OK(rs_checkpoint(s));
#endif
    char old[128], saved[128];
    snprintf(old, sizeof old, "%s/map-0000000000000001", path);
    snprintf(saved, sizeof saved, "%s/saved", path);
    assert(!rename(old, saved) && !mkdir(old, 0700));
    put(s, id, 1, 'B');
    OK(rs_checkpoint(s));
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.mapping_cleanup_error == RS_IO && st.covered_seq == 2 && !st.failure);
    read_value(s, id, 1, 'B');
    uint64_t checkpoints = st.checkpoints;
    put(s, id, 1, 'C');
    assert(rs_checkpoint(s) == RS_IO);
    OK(rs_status(s, &st));
    assert(st.mapping_cleanup_error == RS_IO && st.checkpoints == checkpoints);
    assert(st.covered_seq == 2 && st.commit_seq == 3 && !st.frozen_entries);
    read_value(s, id, 1, 'C');
    if (retry == REOPEN)
        assert(rs_close(s) == RS_IO);
    assert(!rmdir(old) && !rename(saved, old));
    if (retry == NEXT_CHECKPOINT) {
        OK(rs_checkpoint(s));
        OK(rs_status(s, &st));
        assert(!st.mapping_cleanup_error && st.covered_seq == 3);
        assert(access(old, F_OK) != 0);
    }
    if (retry != REOPEN)
        OK(rs_close(s));
    OK(rs_verify(path));
    assert((access(old, F_OK) == 0) == (retry == REOPEN));
    OK(rs_open_ex(path, &o, &s));
    assert(access(old, F_OK) != 0);
    read_value(s, id, 1, 'C');
    OK(rs_close(s));
}

static void pressure(void) {
    rs_store *s;
    rs_options o = options();
    o.memory_limit = 1u << 20;
    o.queue_bytes = sizeof(request) + 256;
    o.buffer_bytes = 1024;
    OK(rs_create_ex("pressure", &o, &s));
    uint64_t id = put(s, 0, 32, 'P');
    uint64_t other = put(s, 0, 200, 'B');
    for (unsigned i = 0; i < 3; ++i)
        put(s, other, 200, 'C');
    /* Keep a later segment pinned while GC moves the first live RID.
     * A full-sized Put occupies the entire Channel. */
    rs_batch *held;
    OK(rs_begin(s, &held));
    uint64_t first;
    OK(rs_allocate_range(held, 7, &first));
    char page[256] = {0};
    OK(rs_put(held, other, page, sizeof page));
    OK(rs_batch_wait(held));
    rs_commit_group *groups[256];
    size_t n = 0;
    while (n < 256) {
        rs_result e = rs_commit_group_create(s, 128, &groups[n]);
        if (e == RS_NOMEM)
            break;
        OK(e);
        n++;
    }
    assert(n && n < 256);
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.memory_reserve_bytes && st.memory_bytes <= o.memory_limit - st.memory_reserve_bytes);
    OK(rs_checkpoint(s));
    for (unsigned i = 0; i < 7; ++i)
        OK(rs_put(held, first + i, page, sizeof page));
    OK(rs_batch_wait(held));
    OK(rs_status(s, &st));
    assert(st.pinned_segments && st.open_batches == 1);
    uint32_t retired;
    OK(rs_compact(s, &retired));
    assert(retired == 1);
    OK(rs_status(s, &st));
    assert(st.gc_copy_bytes && st.memory_bytes <= o.memory_limit && !st.failure);
    OK(rs_abort(held));
    OK(rs_status(s, &st));
    assert(!st.pinned_segments && !st.open_batches && !st.frozen_entries);
    read_value(s, other, 200, 'C');
    while (n)
        OK(rs_commit_group_destroy(groups[--n]));
    read_value(s, id, 32, 'P');
    OK(rs_close(s));
    OK(rs_verify("pressure"));
}

static void terminal_error(void) {
    rs_options o = options();
    rs_store *s;
    OK(rs_create_ex("failure", &o, &s));
    rs_commit_group *existing;
    OK(rs_commit_group_create(s, 1, &existing));
    uint64_t id = put(s, 0, 1, 'A');
    rs_batch *b;
    OK(rs_begin(s, &b));
    OK(rs_put(b, id, "B", 1));
    OK(rs_batch_wait(b));
    fault = "sync";
    assert(rs_commit(b, NULL) == RS_UNKNOWN && !fault);
    rs_stats st;
    assert(rs_status(s, &st) == RS_IO && st.failure == RS_IO && !st.open_batches);
    assert(rs_begin(s, &b) == RS_IO && !b);
    rs_commit_group *other = existing;
    assert(rs_commit_group_create(s, 1, &other) == RS_IO && !other);
    assert(rs_status(s, &st) == RS_IO && st.open_commit_groups == 1);
    assert(rs_close(s) == RS_BUSY);
    OK(rs_commit_group_destroy(existing));
    assert(rs_status(s, &st) == RS_IO && !st.open_commit_groups);
    assert(rs_close(s) == RS_IO);
    OK(rs_open_ex("failure", &o, &s));
    OK(rs_status(s, &st));
    assert(!st.failure);
    OK(rs_close(s));
}

/* Simulate a lost retirement proof. Internal BUSY during final cleanup
 * must never invite a second Close on an already released store. */
static void close_cleanup_error(void) {
    rs_options o = options();
    rs_store *s;
    OK(rs_create_ex("close-cleanup", &o, &s));
    pthread_rwlock_wrlock(&s->lock);
    s->segments.unlinked = UINT32_MAX;
    pthread_rwlock_unlock(&s->lock);
    assert(rs_close(s) == RS_IO);
    OK(rs_open_ex("close-cleanup", &o, &s));
    OK(rs_close(s));
}

static void close_with_due_tick(void) {
    rs_options o = options();
    o.maintenance_ms = 1;
    rs_store *s;
    intercept = true;
    OK(rs_create_ex("shutdown", &o, &s));
    pthread_mutex_lock(&gate);
    while (!due)
        pthread_cond_wait(&changed, &gate);
    pthread_mutex_unlock(&gate);
    rs_batch *open;
    OK(rs_begin(s, &open));
    assert(rs_close(s) == RS_BUSY && !stopped);
    OK(rs_abort(open));
    /* Rotate with a dirty delta so a late pass would freeze it. */
    uint64_t id = put(s, 0, 200, 'A');
    for (int i = 0; i < 4; i++)
        put(s, id, 200, 'B');
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.sealed_segments && st.delta_entries && !st.checkpoints);
    OK(rs_close(s));
    intercept = false;
    assert(stopped && !late_freeze);
    OK(rs_verify("shutdown"));
    o.maintenance_ms = 0;
    OK(rs_open_ex("shutdown", &o, &s));
    read_value(s, id, 200, 'B');
    OK(rs_close(s));
}

int main(int argc, char **argv) {
    assert(argc == 3 && !chdir(argv[1]));
    reopen();
    restore_branch(argv[2]);
    backup_branch(argv[2]);
    watermark();
    foreign_segment();
    low_space_gc();
    mapping_cleanup("retry-root", NEXT_CHECKPOINT);
    mapping_cleanup("retry-close", CLEAN_CLOSE);
    mapping_cleanup("retry-open", REOPEN);
    pressure();
    terminal_error();
    reclaim("unlink", "segment-unlink", false);
    reclaim("sync", "segment-dir-sync", true);
    reclaim_race("race-install", "rename", false);
    reclaim_race("race-unlink", "segment-unlink", true);
    reclaim_race("race-sync", "segment-dir-sync", true);
    close_cleanup_error();
    close_with_due_tick();
    puts("PASS lifecycle");
}
