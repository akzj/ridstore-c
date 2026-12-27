#include "ridstore.h"
#include <pthread.h>
#include <stdatomic.h>
#include <time.h>
#include "base/codec.h"
#include "base/deadline.h"
#include "engine/channel.h"
#include "live_count.h"
#include <assert.h>
#include <dirent.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define OK(x)                                                                                      \
    do {                                                                                           \
        rs_result rc_ = (x);                                                                       \
        if (rc_) {                                                                                 \
            fprintf(stderr, "%s:%d: %s returned %d\n", __FILE__, __LINE__, #x, rc_);               \
            abort();                                                                               \
        }                                                                                          \
    } while (0)

static void check(rs_store *s, uint64_t id, const char *v) {
    char p[64];
    size_t n = sizeof p;
    if (!v) {
        assert(rs_get(s, id, p, &n, NULL) == RS_NOT_FOUND);
        return;
    }
    OK(rs_get(s, id, p, &n, NULL));
    assert(n == strlen(v) && !memcmp(p, v, n));
}

static void transactions(void) {
    rs_store *s, *other;
    rs_batch *a, *b;
    uint64_t x, y, z, seq;
    OK(rs_create("db", &s));
    assert(rs_open("db", &other) == RS_BUSY);
    OK(rs_begin(s, &a));
    OK(rs_allocate(a, &x));
    OK(rs_allocate(a, &y));
    OK(rs_put(a, x, "before", 6));
    OK(rs_put(a, y, NULL, 0));
    check(s, x, NULL);
    assert(rs_close(s) == RS_BUSY);
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &z));
    unsigned char *data = malloc(RIDSTORE_MAX_RECORD_SIZE);
    assert(data);
    memset(data, 0x55, RIDSTORE_MAX_RECORD_SIZE);
    assert(rs_put(b, z, data, RIDSTORE_MAX_RECORD_SIZE + 1) == RS_LIMIT);
    OK(rs_put(b, z, data, RIDSTORE_MAX_RECORD_SIZE));
    OK(rs_commit(b, &seq));
    if (RIDSTORE_SEGMENT_SIZE == 352) {
        struct stat st;
        assert(!stat("db/seg-00000002", &st) && st.st_size == 352 + 16);
    }
    assert(seq == 1);
    check(s, x, NULL);
    OK(rs_put(a, x, "after", 5));
    OK(rs_commit(a, &seq));
    assert(seq == 2);
    OK(rs_close(s));
    OK(rs_open("db", &s));
    check(s, x, "after");
    check(s, y, "");
    size_t n = 0;
    assert(rs_get(s, z, NULL, &n, NULL) == RS_SMALL && n == RIDSTORE_MAX_RECORD_SIZE);
    memset(data, 0, n);
    OK(rs_get(s, z, data, &n, NULL));
    for (size_t i = 0; i < n; i++)
        assert(data[i] == 0x55);
    free(data);
    rs_token t;
    char buf[8];
    n = sizeof buf;
    OK(rs_get(s, x, buf, &n, &t));
    OK(rs_begin(s, &a));
    OK(rs_put(a, x, "stale", 5));
    OK(rs_expect(a, x, &t));
    OK(rs_delete(a, y));
    OK(rs_begin(s, &b));
    OK(rs_put(b, x, "winner", 6));
    OK(rs_commit(b, &seq));
    assert(seq == 3);
    assert(rs_commit(a, NULL) == RS_CONFLICT);
    OK(rs_begin(s, &a));
    OK(rs_delete(a, x));
    OK(rs_abort(a));
    OK(rs_begin(s, &b));
    OK(rs_delete(b, z));
    OK(rs_commit(b, &seq));
    assert(seq == 4);
    OK(rs_close(s));
    OK(rs_open("db", &s));
    check(s, x, "winner");
    check(s, y, "");
    check(s, z, NULL);
    OK(rs_begin(s, &a));
    OK(rs_put(a, z, "x", 1));
    OK(rs_batch_wait(a));
    OK(rs_commit(a, NULL));
    OK(rs_close(s));
    OK(rs_open("db", &s));
    check(s, z, "x");
    for (int i = 0; i < 2; i++) {
        OK(rs_begin(s, &a));
        OK(rs_delete(a, z));
        OK(rs_commit(a, NULL));
    }
    check(s, z, NULL);
    OK(rs_close(s));
}

static void ranges(void) {
    rs_store *s;
    rs_batch *a, *b;
    uint64_t first = 99, next;
    OK(rs_create("ranges", &s));
    OK(rs_begin(s, &a));
    assert(rs_allocate_range(NULL, 1, &first) == RS_INVALID);
    assert(rs_allocate_range(a, 0, &first) == RS_INVALID);
    assert(rs_allocate_range(a, 1, NULL) == RS_INVALID);
    assert(rs_allocate_range(a, UINT32_MAX, &first) == RS_LIMIT);
    assert(first == 99);
    OK(rs_allocate_range(a, 3, &first));
    assert(first == 1);
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, 2, &next));
    assert(next == 4);
    OK(rs_abort(b));
    OK(rs_put(a, 3, "last", 4));
    OK(rs_put(a, 1, "first", 5));
    assert(rs_allocate_range(a, RIDSTORE_MAX_BATCH_MUTATIONS, &next) == RS_LIMIT);
    assert(next == 4);
    OK(rs_allocate(a, &next));
    assert(next == 6);
    OK(rs_put(a, next, "mixed", 5));
    OK(rs_commit(a, NULL));
    OK(rs_begin(s, &a));
    OK(rs_delete(a, 8));
    assert(rs_allocate_range(a, 2, &next) == RS_NOT_FOUND && next == 6);
    OK(rs_abort(a));
    OK(rs_begin(s, &a));
    OK(rs_allocate(a, &next));
    assert(next == 7);
    OK(rs_put(a, next, "ok", 2));
    OK(rs_commit(a, NULL));
    OK(rs_begin(s, &a));
    OK(rs_put(a, 2, "unused", 6));
    OK(rs_batch_wait(a));
    OK(rs_put(a, 8, "future", 6));
    assert(rs_allocate_range(a, 2, &next) == RS_NOT_FOUND && next == 7);
    OK(rs_abort(a));
    /* Allocation only chooses an ID. Even its allocator must honor a
     * guard if another batch commits a value for the ID first. */
    OK(rs_begin(s, &a));
    OK(rs_allocate(a, &next));
    OK(rs_expect(a, next, NULL));
    OK(rs_put(a, next, "stale", 5));
    OK(rs_begin(s, &b));
    OK(rs_put(b, next, "other", 5));
    OK(rs_commit(b, NULL));
    assert(rs_commit(a, NULL) == RS_CONFLICT);
    OK(rs_close(s));
    OK(rs_verify("ranges"));
    OK(rs_open("ranges", &s));
    check(s, 1, "first");
    check(s, 2, NULL);
    check(s, 3, "last");
    check(s, 4, NULL);
    check(s, 6, "mixed");
    check(s, 7, "ok");
    check(s, next, "other");
    OK(rs_close(s));
}

static void range_crash(void) {
    if (RIDSTORE_MAX_BATCH_MUTATIONS < 2050)
        return;
    pid_t pid = fork();
    assert(pid >= 0);
    if (!pid) {
        rs_store *s;
        rs_batch *b;
        uint64_t first;
        OK(rs_create("range-crash", &s));
        OK(rs_begin(s, &b));
        OK(rs_allocate_range(b, 1023, &first));
        assert(first == 1);
        OK(rs_put(b, 1023, "ok", 2));
        OK(rs_commit(b, NULL));
        OK(rs_checkpoint(s));
        OK(rs_begin(s, &b));
        OK(rs_allocate_range(b, 2050, &first));
        assert(first == 1024);
        _exit(0);
    }
    int status;
    assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && !WEXITSTATUS(status));
    rs_store *s;
    rs_batch *b;
    uint64_t first;
    OK(rs_open("range-crash", &s));
    check(s, 1023, "ok");
    check(s, 3073, NULL);
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, 2, &first));
    assert(first == 4097);
    OK(rs_abort(b));
    OK(rs_close(s));
}

static void crash(void) {
    pid_t pid = fork();
    assert(pid >= 0);
    if (!pid) {
        rs_store *s;
        rs_batch *a, *b;
        uint64_t x, y;
        OK(rs_create("crash", &s));
        OK(rs_begin(s, &a));
        OK(rs_allocate(a, &x));
        OK(rs_put(a, x, "orphan", 6));
        OK(rs_begin(s, &b));
        OK(rs_allocate(b, &y));
        OK(rs_put(b, y, "yes", 3));
        OK(rs_commit(b, NULL));
        _exit(0);
    }
    int status;
    assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && !WEXITSTATUS(status));
    rs_store *s;
    OK(rs_open("crash", &s));
    check(s, 1, NULL);
    check(s, 2, "yes");
    rs_batch *b;
    uint64_t id;
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &id));
    assert(id > 2);
    OK(rs_abort(b));
    OK(rs_close(s));
}

static void integrity(void) {
    rs_store *s;
    rs_batch *b;
    uint64_t id;
    OK(rs_create("bad", &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &id));
    OK(rs_put(b, id, "X", 1));
    OK(rs_commit(b, NULL));
    OK(rs_close(s));
    int fd = open("bad/seg-00000001", O_RDWR);
    assert(fd >= 0);
    off_t end = lseek(fd, 0, SEEK_END);
    uint8_t prefix[4];
    rsi_set32(prefix, 1); /* First four bytes of a possible Put. */
    assert(end > 0 && pwrite(fd, prefix, 4, end) == 4);
    close(fd);
    OK(rs_open("bad", &s));
    check(s, id, "X");
    OK(rs_close(s));
    struct stat st;
    fd = open("bad/seg-00000001", O_RDWR);
    assert(fd >= 0 && !fstat(fd, &st) && st.st_size == end);
    /* Two Reserve records precede the first Put. */
    assert(pwrite(fd, "Y", 1, 64 + 32 + 32 + 32) == 1);
    close(fd);
    assert(rs_open("bad", &s) == RS_CORRUPT);
}

static void limits(void) {
    if (RIDSTORE_MAX_BATCH_MUTATIONS > 8)
        return;
    rs_store *s;
    rs_batch *b;
    uint64_t id;
    OK(rs_create("limits", &s));
    OK(rs_begin(s, &b));
    for (int i = 0; i < 8; i++) {
        OK(rs_allocate(b, &id));
        OK(rs_put(b, id, "a", 1));
    }
    assert(rs_allocate(b, &id) == RS_LIMIT);
    OK(rs_put(b, 1, "b", 1));
    OK(rs_commit(b, NULL));
    OK(rs_close(s));
    OK(rs_open("limits", &s));
    check(s, 1, "b");
    for (int i = 2; i <= 8; i++)
        check(s, i, "a");
    OK(rs_close(s));
}

static void snapshot(void) {
    rs_store *s;
    rs_batch *a, *b;
    uint64_t first, id;
    OK(rs_create("snap", &s));
    OK(rs_begin(s, &a));
    OK(rs_allocate(a, &first));
    OK(rs_put(a, first, "pending", 7));
    /* Exactly 16 full pages, then a pending RID forces the next group. */
    int total = RIDSTORE_SEGMENT_SIZE == 352 ? 32 : 16 * 255;
    for (int j = 0; j < total; j += 8) {
        OK(rs_begin(s, &b));
        for (int k = 0; k < 8; k++) {
            OK(rs_allocate(b, &id));
            OK(rs_put(b, id, "v", 1));
        }
        OK(rs_commit(b, NULL));
    }
    OK(rs_checkpoint(s));
    OK(rs_commit(a, NULL));
    OK(rs_close(s));
    OK(rs_verify("snap"));
    OK(rs_open("snap", &s));
    check(s, first, "pending");
    if (total == 16 * 255) {
        OK(rs_checkpoint(s));
        OK(rs_close(s));
        OK(rs_verify("snap"));
        OK(rs_open("snap", &s));
        rs_stats base;
        OK(rs_status(s, &base));
        OK(rs_close(s));
        /* Room for directory and scratch, but not another 64 KiB. */
        rs_options o = rs_defaults();
        o.memory_limit = base.memory_bytes + 4096;
        o.maintenance_ms = 0;
        OK(rs_open_ex("snap", &o, &s));
        OK(rs_checkpoint(s));
        OK(rs_close(s));
        OK(rs_verify("snap"));
        OK(rs_open("snap", &s));
        check(s, first, "pending");
    }
    for (uint64_t i = 2; i <= id; i++)
        check(s, i, "v");
    OK(rs_begin(s, &b));
    OK(rs_delete(b, id));
    OK(rs_put(b, 2, "modified", 8));
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    OK(rs_open("snap", &s));
    check(s, 2, "modified");
    check(s, id, NULL);
    rs_stats st;
    OK(rs_status(s, &st));
    assert(count_live(s) == (uint64_t)total);
    OK(rs_close(s));
    OK(rs_verify("snap"));
}

static void reclamation(void) {
    if (RIDSTORE_SEGMENT_SIZE != 352)
        return;
    rs_store *s;
    rs_batch *a, *b;
    rs_stats st;
    uint64_t x, y, z;
    OK(rs_create("gc", &s));
    OK(rs_begin(s, &a));
    OK(rs_allocate(a, &x));
    OK(rs_put(a, x, "pending", 7));
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &y));
    OK(rs_put(b, y, "live", 4));
    OK(rs_commit(b, NULL));
    rs_token old;
    char v[256] = {0};
    size_t n = sizeof v;
    OK(rs_get(s, y, v, &n, &old));
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &z));
    OK(rs_put(b, z, v, sizeof v));
    OK(rs_commit(b, NULL));
    OK(rs_status(s, &st));
    assert(st.pinned_segments == 1);
    assert(rs_compact(s, NULL) == RS_NOT_FOUND);
    OK(rs_abort(a));
    uint32_t retired;
    OK(rs_compact(s, &retired));
    assert(retired == 1);
    assert(access("gc/seg-00000001", F_OK) != 0);
    /* Within one instance the token is valid but its address has moved. */
    OK(rs_begin(s, &b));
    OK(rs_expect(b, y, &old));
    OK(rs_put(b, y, "stale", 5));
    assert(rs_commit(b, NULL) == RS_CONFLICT);
    OK(rs_close(s));
    OK(rs_verify("gc"));
    OK(rs_open("gc", &s));
    check(s, y, "live");
    check(s, x, NULL);
    OK(rs_begin(s, &b));
    OK(rs_put(b, y, "stale", 5));
    assert(rs_expect(b, y, &old) == RS_INVALID);
    OK(rs_abort(b));
    OK(rs_close(s));
}

typedef struct {
    rs_store *s;
    uint64_t id;
} worker;
static void *concurrent(void *ctx) {
    worker *w = ctx;
    for (int i = 0; i < 12; i++) {
        rs_batch *b;
        OK(rs_begin(w->s, &b));
        if (!i)
            OK(rs_allocate_range(b, 3, &w->id));
        OK(rs_put(b, w->id, &i, sizeof i));
        OK(rs_commit(b, NULL));
        int val = 0;
        size_t len = sizeof val;
        OK(rs_get(w->s, w->id, &val, &len, NULL));
        assert(val == i);
    }
    return NULL;
}
static void threads(void) {
    rs_store *s;
    OK(rs_create("mt", &s));
    enum { N = 6 };
    worker w[N];
    pthread_t pool[N];
    for (int i = 0; i < N; i++) {
        w[i] = (worker){s, 0};
        assert(!pthread_create(&pool[i], NULL, concurrent, &w[i]));
    }
    for (int i = 0; i < 5; i++)
        OK(rs_checkpoint(s));
    for (int i = 0; i < N; i++)
        assert(!pthread_join(pool[i], NULL));
    rs_stats st;
    OK(rs_status(s, &st));
    for (int i = 0; i < N; i++)
        for (int j = 0; j < i; j++)
            assert(w[i].id + 2 < w[j].id || w[j].id + 2 < w[i].id);
    assert(count_live(s) == N && st.commit_seq == N * 12 && st.sync_groups <= N * 12);
    printf("threads: %llu commits, %llu sync groups\n", (unsigned long long)st.commit_seq,
           (unsigned long long)st.sync_groups);
    OK(rs_close(s));
    OK(rs_verify("mt"));
    OK(rs_open("mt", &s));
    for (int i = 0; i < N; i++) {
        int v;
        size_t n = sizeof v;
        OK(rs_get(s, w[i].id, &v, &n, NULL));
        assert(v == 11);
    }
    OK(rs_close(s));
}

static void cleanup(const char *path) {
    DIR *d = opendir(path);
    if (!d)
        return;
    int fd = dirfd(d);
    assert(fd >= 0);
    struct dirent *ent;
    while ((ent = readdir(d))) {
        if (ent->d_name[0] == '.')
            continue;
        assert(!unlinkat(fd, ent->d_name, 0));
    }
    closedir(d);
    assert(!rmdir(path));
}
#ifdef RS_TESTING
static void pause_point(const char *);
static atomic_bool queued_wait;
static _Atomic(const char *) crash_at;
static _Atomic(const char *) inject;
static _Thread_local unsigned reads;
bool rs_test_fail(const char *point) {
    if (!strcmp(point, "read"))
        reads++;
    const char *name = atomic_load(&inject);
    return name && !strcmp(point, name) && atomic_compare_exchange_strong(&inject, &name, NULL);
}
void rs_test_point(const char *where) {
    if (!strcmp(where, "queue-wait")) {
        atomic_store(&queued_wait, true);
        return;
    }
    pause_point(where);
    if (crash_at && !strcmp(where, crash_at))
        _exit(73);
}

static void failpoints(void) {
    const char *points[] = {"after-commit-sync", "before-install", "after-rename", "before-unlink"};
    for (size_t i = 0; i < 4; i++) {
        pid_t pid = fork();
        assert(pid >= 0);
        if (!pid) {
            rs_store *s;
            rs_batch *b;
            uint64_t id;
            OK(rs_create("fault", &s));
            OK(rs_begin(s, &b));
            OK(rs_allocate(b, &id));
            OK(rs_put(b, id, "ok", 2));
            if (!i)
                crash_at = points[i];
            OK(rs_commit(b, NULL));
            if (i == 3) {
                char block[256] = {0};
                OK(rs_begin(s, &b));
                OK(rs_allocate(b, &id));
                OK(rs_put(b, id, block, sizeof block));
                OK(rs_abort(b));
                OK(rs_checkpoint(s));
            }
            crash_at = points[i];
            if (i == 3)
                OK(rs_compact(s, NULL));
            else
                OK(rs_checkpoint(s));
            _exit(1);
        }
        int status;
        assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 73);
        rs_store *s;
        OK(rs_verify("fault"));
        OK(rs_open("fault", &s));
        check(s, 1, "ok");
        if (!i) {
            rs_batch_info info;
            OK(rs_batch_status(s, 1, &info));
            assert(info.state == RS_BATCH_COMMITTED && info.commit_seq == 1);
        }
        OK(rs_checkpoint(s));
        OK(rs_close(s));
        OK(rs_verify("fault"));
        cleanup("fault");
    }
}
#endif

#ifdef RS_TESTING
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t event;
static const char *pause_at;
static bool paused;
static void pause_on(const char *where) {
    pthread_mutex_lock(&gate);
    pause_at = where;
    paused = false;
    pthread_mutex_unlock(&gate);
}
static void wait_pause(void) {
    pthread_mutex_lock(&gate);
    struct timespec until = rsi_after_ms(10000);
    while (!paused)
        assert(!rsi_wait_until(&event, &gate, &until));
    pthread_mutex_unlock(&gate);
}
static void resume(void) {
    pthread_mutex_lock(&gate);
    pause_at = NULL;
    pthread_cond_broadcast(&event);
    pthread_mutex_unlock(&gate);
}
static void pause_point(const char *name) {
    pthread_mutex_lock(&gate);
    if (pause_at && !paused && !strcmp(name, pause_at)) {
        paused = true;
        pthread_cond_broadcast(&event);
        while (pause_at)
            pthread_cond_wait(&event, &gate);
    }
    pthread_mutex_unlock(&gate);
}
static void *snap_worker(void *arg) {
    OK(rs_checkpoint(arg));
    return NULL;
}
static void *gc_worker(void *arg) {
    OK(rs_compact(arg, NULL));
    return NULL;
}
static void *reader(void *arg) {
    check(arg, 1, "old");
    return NULL;
}
static void write_value(rs_store *s, const char *data, bool create) {
    rs_batch *b;
    uint64_t id = 1;
    OK(rs_begin(s, &b));
    if (create)
        OK(rs_allocate(b, &id));
    OK(rs_put(b, id, data, strlen(data)));
    OK(rs_commit(b, NULL));
}
static void races(void) {
    for (int i = 0; i < 4; i++) {
        rs_store *s;
        rs_options o = rs_defaults();
        o.maintenance_ms = 0;
        if (i == 3)
            o.max_open_segments = 1;
        OK(rs_create_ex("race", &o, &s));
        write_value(s, "old", true);
        pthread_t t;
        if (i == 3) {
            /* Pin while active, then force rotation, overwrite and retirement. */
            OK(rs_checkpoint(s));
            pause_on("reader-pinned");
            assert(!pthread_create(&t, NULL, reader, s));
            wait_pause();
        }
        rs_batch *b;
        uint64_t id;
        OK(rs_begin(s, &b));
        OK(rs_allocate(b, &id));
        char v[256] = {0};
        OK(rs_put(b, id, v, sizeof v));
        OK(rs_abort(b));
        if (i == 0) {
            pause_on("frozen");
            assert(!pthread_create(&t, NULL, snap_worker, s));
            wait_pause();
            check(s, 1, "old");
            write_value(s, "new", false);
            rs_stats st;
            OK(rs_status(s, &st));
            assert(st.frozen_entries == 1 && st.delta_entries == 1 && count_live(s) == 1);
        } else if (i == 1 || i == 3) {
            if (i == 1) {
                pause_on("reader-pinned");
                assert(!pthread_create(&t, NULL, reader, s));
                wait_pause();
            }
            write_value(s, "new", false);
            OK(rs_compact(s, NULL));
            assert(access("race/seg-00000001", F_OK) != 0);
            if (i == 3) {
                /* A retired pin still counts against the one-slot limit. */
                size_t len = 0;
                struct timespec earliest = rsi_after_ms(90);
                assert(rs_get(s, 1, NULL, &len, NULL) == RS_BUSY);
                assert(rsi_expired(earliest));
                rs_stats st;
                OK(rs_status(s, &st));
                assert(st.open_segments == 1 && st.segment_waits == 1);
            }
        } else {
            pause_on("before-relocate");
            assert(!pthread_create(&t, NULL, gc_worker, s));
            wait_pause();
            write_value(s, "new", false);
        }
        resume();
        assert(!pthread_join(t, NULL));
        if (i == 3) {
            rs_stats st;
            OK(rs_status(s, &st));
            assert(!st.open_segments);
        }
        check(s, 1, "new");
        OK(rs_close(s));
        OK(rs_verify("race"));
        OK(rs_open("race", &s));
        check(s, 1, "new");
        OK(rs_close(s));
        cleanup("race");
    }
}
static void *waiting_reader(void *arg) {
    check(arg, 2, "latest");
    return NULL;
}
static void *replacement_reader(void *arg) {
    check(arg, 1, "new");
    return NULL;
}

/* With only one slot, readers of the replacement must wait for the last
 * retired pin. All waiters can then share the new descriptor. */
static void retired_waiters(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.max_open_segments = 1;
    rs_store *s;
    OK(rs_create_ex("retired-waiters", &o, &s));
    write_value(s, "old", true);
    pthread_t held, waiting[3];
    pause_on("reader-pinned");
    assert(!pthread_create(&held, NULL, reader, s));
    wait_pause();
    rs_batch *b;
    char pad[256] = {0};
    OK(rs_begin(s, &b));
    OK(rs_put(b, 1, pad, sizeof pad));
    OK(rs_abort(b));
    write_value(s, "new", false);
    uint32_t retired;
    OK(rs_compact(s, &retired));
    assert(retired == 1 && access("retired-waiters/seg-00000001", F_OK) != 0);
    for (unsigned i = 0; i < 3; i++)
        assert(!pthread_create(&waiting[i], NULL, replacement_reader, s));
    rs_stats st;
    do {
        OK(rs_status(s, &st));
    } while (st.segment_waits < 3);
    resume();
    assert(!pthread_join(held, NULL));
    for (unsigned i = 0; i < 3; i++)
        assert(!pthread_join(waiting[i], NULL));
    OK(rs_status(s, &st));
    assert(st.open_segments == 1 && st.segment_misses == 2 && st.segment_hits == 2);
    OK(rs_close(s));
    OK(rs_verify("retired-waiters"));
    cleanup("retired-waiters");
}

static void segment_cache(void) {
    rs_store *s;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.max_open_segments = 1;
    OK(rs_create_ex("cache", &o, &s));
    write_value(s, "old", true);
    pause_on("reader-pinned");
    pthread_t held, waiting;
    assert(!pthread_create(&held, NULL, reader, s));
    wait_pause();
    check(s, 1, "old"); /* A second reader can share even the sole pinned FD. */
    rs_batch *b;
    char block[256] = {0};
    OK(rs_begin(s, &b));
    OK(rs_put(b, 1, block, sizeof block));
    OK(rs_abort(b));
    write_value(s, "second", true);
    assert(!pthread_create(&waiting, NULL, waiting_reader, s));
    rs_stats st;
    do {
        OK(rs_status(s, &st));
    } while (!st.segment_waits);
    /* The blocked reader must release the state lock and resolve RID 2 again. */
    OK(rs_begin(s, &b));
    OK(rs_put(b, 2, "latest", 6));
    OK(rs_commit(b, NULL));
    resume();
    assert(!pthread_join(held, NULL));
    assert(!pthread_join(waiting, NULL));
    OK(rs_status(s, &st));
    assert(st.open_segments == 1 && st.segment_evictions == 1 && st.segment_hits == 1 &&
           st.segment_misses == 2);
    size_t len = 0;
    assert(rs_get(s, 2, NULL, &len, NULL) == RS_SMALL);
    atomic_store(&inject, "read");
    char buf[8];
    len = sizeof buf;
    assert(rs_get(s, 2, buf, &len, NULL) == RS_IO);
    check(s, 1, "old");
    check(s, 2, "latest");
    OK(rs_status(s, &st));
    assert(st.open_segments == 1 && st.segment_evictions == 3);
    OK(rs_close(s));
    OK(rs_verify("cache"));
    /* Delay a hit between loading the tag and incrementing its count.
     * Another reader reuses this same slot for a different segment. */
    OK(rs_open_ex("cache", &o, &s));
    check(s, 1, "old");
    pause_on("before-pin-cas");
    assert(!pthread_create(&held, NULL, reader, s));
    wait_pause();
    check(s, 2, "latest");
    resume();
    assert(!pthread_join(held, NULL));
    OK(rs_status(s, &st));
    assert(st.segment_misses == 3 && st.segment_evictions == 2);
    OK(rs_close(s));
    o.max_open_segments = 0;
    OK(rs_open_ex("cache", &o, &s));
    check(s, 1, "old");
    check(s, 2, "latest");
    OK(rs_status(s, &st));
    assert(st.open_segments == 2 && !st.segment_evictions);
    OK(rs_close(s));
    cleanup("cache");

    /* CLOCK clears all three bits on the first sweep. Touching 2 again
     * protects it from eviction on the next miss, which should evict 3. */
    o.max_open_segments = 3;
    OK(rs_create_ex("clock", &o, &s));
    for (int i = 0; i < 5; i++) {
        write_value(s, "v", true);
        OK(rs_begin(s, &b));
        OK(rs_put(b, 1, block, sizeof block));
        OK(rs_abort(b));
    }
    for (unsigned i = 1; i <= 4; i++)
        check(s, i, "v");
    check(s, 2, "v");
    check(s, 5, "v");
    check(s, 2, "v");
    OK(rs_status(s, &st));
    assert(st.open_segments == 3 && st.segment_hits == 2 && st.segment_misses == 5 &&
           st.segment_evictions == 2);
    check(s, 3, "v");
    OK(rs_status(s, &st));
    assert(st.segment_evictions == 3 && st.open_segments == 3);
    OK(rs_close(s));
    cleanup("clock");
}

static void reservation_failure(void) {
    rs_store *s;
    rs_batch *b;
    uint64_t first = 77;
    OK(rs_create("reserve-fault", &s));
    OK(rs_begin(s, &b));
    atomic_store(&inject, "sync");
    assert(rs_allocate_range(b, 4, &first) == RS_IO);
    assert(first == 77 && !atomic_load(&inject));
    assert(rs_abort(b) == RS_IO);
    assert(rs_close(s) == RS_IO);
    OK(rs_verify("reserve-fault"));
    cleanup("reserve-fault");
}

static void io_faults(void) {
    const char *faults[] = {"write", "sync", "rename", "short", "interrupt", "read"};
    for (unsigned i = 0; i < 6; i++) {
        rs_store *s;
        rs_options options = rs_defaults();
        options.flush_ms = 60000;
        options.maintenance_ms = 0;
        OK(rs_create_ex("io", &options, &s));
        write_value(s, "old", true);
        rs_batch *b;
        OK(rs_begin(s, &b));
        OK(rs_put(b, 1, "new", 3));
        uint64_t bid = rs_batch_id(b);
        if (i == 2 || i == 5)
            OK(rs_commit(b, NULL));
        atomic_store(&inject, faults[i]);
        if (i == 2)
            assert(rs_checkpoint(s) == RS_IO);
        else if (i == 5) {
            char v[4];
            size_t n = 4;
            assert(rs_get(s, 1, v, &n, NULL) == RS_IO);
        } else if (i < 2) {
            assert(rs_commit(b, NULL) == RS_UNKNOWN);
            assert(rs_begin(s, &b) == RS_IO);
        } else
            OK(rs_commit(b, NULL));
        assert(!atomic_load(&inject));
        if (i <= 2)
            assert(rs_close(s) == RS_IO);
        else
            OK(rs_close(s));
        OK(rs_open("io", &s));
        check(s, 1, i == 0 ? "old" : "new");
        if (i < 2) {
            rs_batch_info info;
            OK(rs_batch_status(s, bid, &info));
            assert(info.state == (i ? RS_BATCH_COMMITTED : RS_BATCH_EXPIRED));
            assert(info.commit_seq == (i ? 2u : 0u));
        }
        OK(rs_close(s));
        OK(rs_verify("io"));
        cleanup("io");
    }
}
static void frozen_crash(void) {
    pid_t pid = fork();
    assert(pid >= 0);
    if (!pid) {
        rs_store *s;
        rs_options o = rs_defaults();
        o.maintenance_ms = 0;
        OK(rs_create_ex("two", &o, &s));
        for (unsigned i = 0; i < 16; i++)
            write_value(s, "v", true);
        pause_on("frozen");
        pthread_t t;
        assert(!pthread_create(&t, NULL, snap_worker, s));
        wait_pause();
        for (unsigned i = 0; i < 16; i++)
            write_value(s, "w", true);
        _exit(42);
    }
    int status;
    assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 42);
    rs_store *s;
    OK(rs_verify("two"));
    OK(rs_open("two", &s));
    for (uint64_t i = 1; i <= 32; i++)
        check(s, i, i <= 16 ? "v" : "w");
    OK(rs_close(s));
    OK(rs_verify("two"));
    cleanup("two");
}
static void *queue_submit(void *p) {
    OK(rs_commit(p, NULL));
    return NULL;
}
static void staged_outcome(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    rs_store *s;
    OK(rs_create_ex("staged", &o, &s));
    rs_batch *b;
    uint64_t rid;
    OK(rs_begin(s, &b));
    uint64_t bid = rs_batch_id(b);
    OK(rs_allocate(b, &rid));
    unsigned char data[256] = {0};
    OK(rs_put(b, rid, data, sizeof data));
    OK(rs_batch_wait(b));
    pause_on("publish-wait");
    pthread_t t;
    assert(!pthread_create(&t, NULL, queue_submit, b));
    wait_pause();
    rs_batch_info info;
    OK(rs_batch_status(s, bid, &info));
    assert(info.state == RS_BATCH_OPEN && !info.commit_seq);
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.pinned_segments == 1 && !count_live(s));
    resume();
    assert(!pthread_join(t, NULL));
    OK(rs_batch_status(s, bid, &info));
    assert(info.state == RS_BATCH_COMMITTED && info.commit_seq == 1);
    OK(rs_status(s, &st));
    assert(!st.pinned_segments && count_live(s) == 1);
    OK(rs_close(s));
    cleanup("staged");
}
static void backpressure(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.queue_bytes = (size_t)rsi_request_bytes(1);
    rs_store *s;
    OK(rs_create_ex("pressure", &o, &s));
    rs_batch *b[3];
    for (int i = 0; i < 3; i++) {
        uint64_t id;
        OK(rs_begin(s, &b[i]));
        OK(rs_allocate(b[i], &id));
        OK(rs_put(b[i], id, "x", 1));
    }
    atomic_store(&queued_wait, false);
    pause_on("before-commit-sync");
    pthread_t t[3];
    assert(!pthread_create(&t[0], NULL, queue_submit, b[0]));
    wait_pause();
    for (int i = 1; i < 3; i++)
        assert(!pthread_create(&t[i], NULL, queue_submit, b[i]));
    bool blocked = false;
    for (int i = 0; i < 2000 && !blocked; i++) {
        blocked = atomic_load(&queued_wait);
        nanosleep(&(struct timespec){.tv_nsec = 1000000}, NULL);
    }
    assert(blocked);
    resume();
    for (int i = 0; i < 3; i++)
        assert(!pthread_join(t[i], NULL));
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.queue_waits && count_live(s) == 3 && !st.queued_requests);
    OK(rs_close(s));
    OK(rs_verify("pressure"));
    cleanup("pressure");
}

static void background(void) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 20;
    o.flush_ms = 3;
    o.queue_bytes = 256 + sizeof(request);
    rs_store *s;
    OK(rs_create_ex("auto", &o, &s));
    rs_batch *b;
    uint64_t id;
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &id));
    OK(rs_put(b, id, "x", 1));
    struct timespec delay = {0, 5000000L};
    rs_stats st;
    for (int i = 0; i < 400; i++) {
        OK(rs_status(s, &st));
        if (!st.queued_requests && !st.buffered_bytes)
            break;
        nanosleep(&delay, NULL);
    }
    assert(!st.buffered_bytes && st.buffer_writes >= 3);
    OK(rs_abort(b));
    write_value(s, "old", true);
    write_value(s, "more", true);
    for (int i = 0; i < 400; i++) {
        OK(rs_status(s, &st));
        if (st.reclaimed_segments)
            break;
        nanosleep(&delay, NULL);
    }
    assert(st.checkpoints && st.reclaimed_segments && !st.maintenance_error);
    check(s, 2, "old");
    OK(rs_close(s));
    OK(rs_verify("auto"));
    o.maintenance_ms = 0;
    o.reserve_bytes = UINT64_MAX;
    OK(rs_open_ex("auto", &o, &s));
    assert(rs_begin(s, &b) == RS_NO_SPACE && !b);
    OK(rs_close(s));
    o.memory_limit = 1;
    assert(rs_open_ex("auto", &o, &s) == RS_NOMEM);
    cleanup("auto");
}
#endif

static void model(void) {
    rs_store *s;
    OK(rs_create("model", &s));
    uint64_t ids[24] = {0};
    char values[24][16] = {{0}};
    uint32_t random = 123;
    for (int i = 0; i < 160; i++) {
        random = 1664525u * random + 1013904223u;
        unsigned slot = (random >> 16) % 24;
        rs_batch *b;
        OK(rs_begin(s, &b));
        uint64_t id = ids[slot];
        if (!id)
            OK(rs_allocate(b, &id));
        char text[16];
        snprintf(text, sizeof text, "v-%u", random);
        bool remove = ids[slot] && random % 5 == 0;
        if (remove)
            OK(rs_delete(b, id));
        else
            OK(rs_put(b, id, text, strlen(text)));
        if (random % 7 == 0)
            OK(rs_abort(b));
        else {
            OK(rs_commit(b, NULL));
            ids[slot] = remove ? 0 : id;
            strcpy(values[slot], text);
            if (remove)
                check(s, id, NULL);
        }
        if (i % 19 == 0)
            OK(rs_checkpoint(s));
        if (i % 9 == 0) {
            rs_result rc = rs_compact(s, NULL);
            assert(!rc || rc == RS_NOT_FOUND);
        }
        if (i % 23 == 0 || i == 159) {
            OK(rs_close(s));
            OK(rs_verify("model"));
            OK(rs_open("model", &s));
            uint64_t live = 0;
            for (int j = 0; j < 24; j++)
                if (ids[j]) {
                    check(s, ids[j], values[j]);
                    live++;
                }
            rs_stats stats;
            OK(rs_status(s, &stats));
            assert(count_live(s) == live);
        }
    }
    OK(rs_close(s));
    cleanup("model");
}

static void snapshot_cache(void) {
#if !defined(RSI_RADIX) && !defined(RSI_LSM)
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.mapping_cache_bytes = 8192; /* one page plus metadata */
    rs_store *s;
    rs_batch *b;
    rs_stats st;
    uint64_t id;
    OK(rs_create_ex("page-cache", &o, &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &id));
    OK(rs_put(b, id, "a", 1));
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));

    /* A corrupt miss must never seed the cache. Restore the byte so the
     * second miss can validate the same page before a subsequent hit. */
    int fd = open("page-cache/map-0000000000000001", O_RDWR);
    assert(fd >= 0);
    uint8_t orig;
    assert(pread(fd, &orig, 1, 80) == 1);
    uint8_t bad = orig ^ 1;
    assert(pwrite(fd, &bad, 1, 80) == 1);
    char v;
    size_t n = 1;
    assert(rs_get(s, id, &v, &n, NULL) == RS_CORRUPT);
    assert(pwrite(fd, &orig, 1, 80) == 1);
    close(fd);
    check(s, id, "a");
    check(s, id, "a");
    OK(rs_status(s, &st));
    assert(st.mapping_misses == 2 && st.mapping_hits == 1);

    /* Blind writes leave the page untouched. A newer generation with the same
     * page number must miss, even with only one available slot. */
    OK(rs_begin(s, &b));
    OK(rs_put(b, id, "b", 1));
    OK(rs_commit(b, NULL));
    OK(rs_status(s, &st));
    assert(st.mapping_hits == 1 && st.mapping_misses == 2);
    OK(rs_checkpoint(s));
    check(s, id, "b");
    OK(rs_status(s, &st));
    assert(st.mapping_misses == 3);
    OK(rs_close(s));

    o.mapping_cache_bytes = SIZE_MAX;
    OK(rs_open_ex("page-cache", &o, &s));
    check(s, id, "b");
    OK(rs_status(s, &st));
    assert(!st.mapping_hits && !st.mapping_misses);
    OK(rs_close(s));
    OK(rs_verify("page-cache"));
    cleanup("page-cache");
#endif
}

static void corruption(void) {
    rs_store *s;
    rs_batch *b;
    uint64_t id;
    OK(rs_create("corrupt", &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &id));
    OK(rs_put(b, id, "a", 1));
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    int fd = open("corrupt/map-0000000000000001", O_RDWR);
    assert(fd >= 0);
    uint8_t c;
    assert(pread(fd, &c, 1, 80) == 1);
    c ^= 1;
    assert(pwrite(fd, &c, 1, 80) == 1);
    close(fd);
    assert(rs_verify("corrupt") == RS_CORRUPT);
    assert(rs_open("corrupt", &s) == RS_CORRUPT);
    cleanup("corrupt");
}

static void conflict(void) {
    rs_store *s;
    rs_batch *a, *b;
    uint64_t id;
    OK(rs_create("conflict", &s));
    OK(rs_begin(s, &a));
    OK(rs_allocate(a, &id));
    OK(rs_put(a, id, "x", 1));
    OK(rs_commit(a, NULL));
    OK(rs_begin(s, &a));
    OK(rs_put(a, id, "y", 1));
    OK(rs_begin(s, &b));
    OK(rs_delete(b, id));
    OK(rs_commit(b, NULL));
    OK(rs_commit(a, NULL));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    OK(rs_open("conflict", &s));
    check(s, id, "y");
    OK(rs_close(s));
    cleanup("conflict");
}

static void truncation(void) {
    rs_store *s;
    rs_batch *b;
    uint64_t x, y;
    OK(rs_create("cut", &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &x));
    OK(rs_allocate(b, &y));
    OK(rs_put(b, x, "one", 3));
    OK(rs_put(b, y, "two", 3));
    OK(rs_batch_wait(b));
    rs_stats stats;
    OK(rs_status(s, &stats));
    off_t off = (off_t)stats.log_bytes;
    OK(rs_commit(b, NULL));
    OK(rs_status(s, &stats));
    OK(rs_close(s));
    size_t n = stats.log_bytes - (uint64_t)off;
    uint8_t saved[64];
    assert(n == sizeof saved && stats.active_segment == 1);
    int source = open("cut/seg-00000001", O_RDONLY);
    assert(source >= 0 && pread(source, saved, n, off) == (ssize_t)n);
    close(source);
    /* Recreate possible partial tails of an unacknowledged two-RID Commit. */
    for (size_t k = 0; k <= n; k++) {
        int fd = open("cut/seg-00000001", O_RDWR);
        assert(fd >= 0 && !ftruncate(fd, off));
        assert(pwrite(fd, saved, k, off) == (ssize_t)k);
        close(fd);
        if (k && k < n)
            assert(rs_verify("cut") == RS_CORRUPT);
        OK(rs_open("cut", &s));
        check(s, x, k == n ? "one" : NULL);
        check(s, y, k == n ? "two" : NULL);
        OK(rs_close(s));
    }
    cleanup("cut");
}

static void read_prefix(void) {
    rs_store *s;
    rs_options o = rs_defaults();
    o.flush_ms = 60000;
    o.maintenance_ms = 0;
    OK(rs_create_ex("prefix", &o, &s));
    rs_batch *b;
    uint64_t id;
    unsigned char data[4096], buf[4097];
    for (size_t i = 0; i < sizeof data; i++)
        data[i] = (unsigned char)(i * 13);
    const size_t lengths[] = {0, 1, 7, 255, 256, 257, 4096};
    for (size_t k = 0; k < sizeof lengths / sizeof *lengths; k++) {
        size_t n = lengths[k];
        if (n > RIDSTORE_MAX_RECORD_SIZE)
            continue;
        OK(rs_begin(s, &b));
        OK(rs_allocate(b, &id));
        OK(rs_put(b, id, data, n));
        OK(rs_commit(b, NULL));
        memset(buf, 0xa5, sizeof buf);
        if (n) {
            size_t cap = n - 1;
            assert(rs_get(s, id, buf, &cap, NULL) == RS_SMALL && cap == n);
            for (size_t i = 0; i < n; i++)
                assert(buf[i] == 0xa5);
        }
        size_t cap = sizeof buf;
#ifdef RS_TESTING
        reads = 0;
#endif
        OK(rs_get(s, id, buf, &cap, NULL));
        assert(cap == n && !memcmp(buf, data, n) && buf[n] == 0xa5);
#ifdef RS_TESTING
        /* Nonempty values warmed the slot with the RS_SMALL probe.
         * The first, empty value also reads the segment header once. */
        assert(reads == (n <= 256 ? 1u : 2u) + (k == 0));
        reads = 0;
        cap = sizeof buf;
        OK(rs_get(s, id, buf, &cap, NULL));
        assert(reads == (n <= 256 ? 1u : 2u));
#endif
    }
    /* Leave an unflushed Put behind a short committed record. */
    OK(rs_begin(s, &b));
    OK(rs_put(b, id, data, 1));
    OK(rs_commit(b, NULL));
    OK(rs_begin(s, &b));
    OK(rs_put(b, id, data, 2));
    OK(rs_batch_wait(b));
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.buffered_bytes);
    size_t cap = sizeof buf;
    OK(rs_get(s, id, buf, &cap, NULL));
    assert(cap == 1 && buf[0] == data[0]);
    OK(rs_abort(b));
    OK(rs_close(s));
    OK(rs_verify("prefix"));
    cleanup("prefix");
}

static void checksums(void) {
    assert(rsi_crc(NULL, 0) == 0);
    assert(rsi_crc("123456789", 9) == 0xe3069283);
    uint8_t data[4096 + 7];
    for (size_t i = 0; i < sizeof data; i++)
        data[i] = (uint8_t)(i * 37 + i / 11);
    for (unsigned offset = 0; offset < 8; offset++) {
        uint32_t c = UINT32_MAX;
        for (size_t n = 1; n <= 4096; n++) {
            c ^= data[offset + n - 1];
            for (int bit = 0; bit < 8; bit++)
                c = (c >> 1) ^ ((c & 1) ? 0x82f63b78u : 0);
            if (n <= 80 || n >= 4089 || !(n % 255))
                assert(rsi_crc(data + offset, n) == ~c);
        }
    }
}

static void packed(void) {
#ifdef RSI_RADIX
    if (RIDSTORE_MAX_BATCH_MUTATIONS < 4080)
        return;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.mapping_cache_bytes = 8192;
    rs_store *s;
    rs_batch *b;
    uint64_t first;
    OK(rs_create_ex("packed", &o, &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, 4080, &first));
    for (unsigned i = 0; i < 8; i++)
        OK(rs_put(b, first + 510 * i, "v", 1));
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    struct stat st;
    assert(!stat("packed/map-0000000000000001", &st) && st.st_size == 64 + 4096);
    check(s, 1, "v");
    check(s, 511, "v");
    rs_stats stats;
    OK(rs_status(s, &stats));
    assert(stats.mapping_hits && stats.mapping_misses);
    OK(rs_begin(s, &b));
    OK(rs_delete(b, 1));
    OK(rs_delete(b, 511));
    OK(rs_put(b, 1021, "z", 1));
    OK(rs_commit(b, NULL));
    for (int i = 0; i < 9; i++)
        OK(rs_checkpoint(s));
    OK(rs_close(s));
    OK(rs_verify("packed"));
    OK(rs_open_ex("packed", &o, &s));
    for (unsigned i = 0; i < 8; i++)
        check(s, first + 510 * i, i < 2 ? NULL : i == 2 ? "z" : "v");
    OK(rs_close(s));
    cleanup("packed");
#endif
}
static void scattered(void) {
    if (RIDSTORE_MAX_BATCH_MUTATIONS < 512 || RIDSTORE_MAX_BATCH_CONDITIONS < 512)
        return;
    rs_store *s;
    rs_batch *b;
    uint64_t first;
    OK(rs_create("scattered", &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, 512, &first));
    for (unsigned i = 0; i < 512; i++)
        OK(rs_put(b, first + i, "a", 1));
    OK(rs_commit(b, NULL));
    OK(rs_begin(s, &b));
    for (unsigned i = 0; i < 512; i++) {
        uint64_t id = first + ((i * 317u) & 511);
        char data;
        size_t n = 1;
        rs_token t;
        OK(rs_get(s, id, &data, &n, &t));
        OK(rs_expect(b, id, &t));
        OK(rs_put(b, id, "b", 1));
    }
    for (unsigned i = 0; i < 512; i += 2)
        OK(rs_delete(b, first + i));
    OK(rs_commit(b, NULL));
    for (unsigned i = 0; i < 512; i++)
        check(s, first + i, i % 2 ? "b" : NULL);
    OK(rs_close(s));
    cleanup("scattered");
}
static void history(void) {
    rs_store *s;
    rs_batch *a, *b;
    rs_batch_info info;
    uint64_t rid, seq;
    OK(rs_create("history", &s));
    OK(rs_begin(s, &a));
    OK(rs_begin(s, &b));
    uint64_t x = rs_batch_id(a), y = rs_batch_id(b);
    assert(x && y > x && !rs_batch_id(NULL));
    OK(rs_batch_status(s, x, &info));
    assert(info.state == RS_BATCH_OPEN);
    assert(rs_batch_status(s, 0, &info) == RS_INVALID);
    assert(rs_batch_status(s, y + 1, &info) == RS_NOT_FOUND);
    OK(rs_allocate(a, &rid));
    OK(rs_put(a, rid, "x", 1));
    OK(rs_commit(a, &seq));
    OK(rs_batch_status(s, x, &info));
    assert(info.state == RS_BATCH_COMMITTED && info.commit_seq == seq);
    OK(rs_batch_status(s, y, &info));
    assert(info.state == RS_BATCH_OPEN);
    OK(rs_abort(b));
    OK(rs_close(s));
    OK(rs_open("history", &s));
    rs_stats stats;
    OK(rs_status(s, &stats));
    assert(stats.replayed_commits == 1);
    OK(rs_batch_status(s, x, &info));
    assert(info.state == RS_BATCH_COMMITTED && info.commit_seq == seq);
    OK(rs_batch_status(s, y, &info));
    assert(info.state == RS_BATCH_ABORTED && !info.commit_seq);
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    OK(rs_open("history", &s));
    OK(rs_batch_status(s, x, &info));
    assert(info.state == RS_BATCH_EXPIRED && !info.commit_seq);
    OK(rs_begin(s, &a));
    x = rs_batch_id(a);
    OK(rs_abort(a));
    for (unsigned i = 0; i < RIDSTORE_STATUS_RETENTION; i++) {
        OK(rs_begin(s, &a));
        assert(rs_commit(a, NULL) == RS_INVALID);
    }
    OK(rs_batch_status(s, x, &info));
    assert(info.state == RS_BATCH_EXPIRED);
    OK(rs_close(s));
    cleanup("history");
}
static void guards(void) {
    rs_store *s;
    rs_batch *b;
    uint64_t id;
    rs_token t;
    char data[8];
    size_t n = sizeof data;
    OK(rs_create("guards", &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, 2, &id));
    OK(rs_put(b, id, "parent", 6));
    OK(rs_put(b, id + 1, "old", 3));
    OK(rs_commit(b, NULL));
    OK(rs_get(s, id, data, &n, &t));
    OK(rs_begin(s, &b));
    OK(rs_expect(b, UINT64_MAX, NULL));
    OK(rs_expect(b, id, &t));
    OK(rs_expect(b, id, &t));
    OK(rs_put(b, id + 1, "new", 3));
    OK(rs_batch_wait(b));
    OK(rs_commit(b, NULL));
    OK(rs_begin(s, &b));
    OK(rs_delete(b, id + 1));
    OK(rs_expect(b, id, NULL));
    assert(rs_commit(b, NULL) == RS_CONFLICT);
    OK(rs_begin(s, &b));
    OK(rs_expect(b, id, NULL));
    OK(rs_expect(b, id, &t));
    assert(rs_batch_wait(b) == RS_INVALID);
    assert(rs_commit(b, NULL) == RS_INVALID);
    OK(rs_begin(s, &b));
    OK(rs_expect(b, id, &t));
    assert(rs_commit(b, NULL) == RS_INVALID);
    OK(rs_begin(s, &b));
    for (uint64_t i = 1; i <= RIDSTORE_MAX_BATCH_CONDITIONS; i++)
        OK(rs_expect(b, i, NULL));
    OK(rs_expect(b, 1, NULL));
    OK(rs_batch_wait(b));
    OK(rs_expect(b, UINT64_MAX, NULL));
    assert(rs_commit(b, NULL) == RS_LIMIT);
    OK(rs_close(s));
    OK(rs_open("guards", &s));
    check(s, id, "parent");
    check(s, id + 1, "new");
    OK(rs_close(s));
    cleanup("guards");
}

int main(void) {
    checksums();
    char path[] = "/tmp/ridstore-test-XXXXXX";
    assert(mkdtemp(path) && !chdir(path));
#ifdef RS_TESTING
    /* A realtime deadline paired with a monotonic condition would wait
     * decades. Check the clock domain before using any timed wait. */
    struct timespec start, finish;
    assert(!clock_gettime(CLOCK_MONOTONIC, &start));
    struct timespec end = rsi_after_ms(1000);
    assert(!clock_gettime(CLOCK_MONOTONIC, &finish));
    assert(end.tv_sec >= start.tv_sec + 1 && end.tv_sec <= finish.tv_sec + 1);
    assert(!rsi_cond_init(&event));
    failpoints();
    io_faults();
    reservation_failure();
    frozen_crash();
    races();
    segment_cache();
    retired_waiters();
    staged_outcome();
    backpressure();
    background();
#endif
    read_prefix();
    conflict();
    corruption();
    snapshot_cache();
    truncation();
    model();
    packed();
    scattered();
    history();
    guards();
    transactions();
    ranges();
    cleanup("ranges");
    range_crash();
    cleanup("range-crash");
    crash();
    integrity();
    limits();
    snapshot();
    reclamation();
    threads();
    cleanup("snap");
    cleanup("gc");
    cleanup("mt");
    cleanup("db");
    cleanup("crash");
    cleanup("bad");
    cleanup("limits");
    assert(!chdir("/") && !rmdir(path));
#ifdef RS_TESTING
    assert(!pthread_cond_destroy(&event));
#endif
    printf("PASS (segment=%u)\n", (unsigned)RIDSTORE_SEGMENT_SIZE);
}
