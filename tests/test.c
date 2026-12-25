#include "internal.h"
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
    if (RIDSTORE_SEGMENT_SIZE == 352)
        assert(s->end == 352);
    OK(rs_commit(b, &seq));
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
    assert(rs_put(a, z, "x", 1) == RS_NOT_FOUND);
    OK(rs_abort(a));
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
    uint32_t end = s->end;
    assert(pwrite(s->fd, "tail", 4, end) == 4);
    OK(rs_close(s));
    OK(rs_open("bad", &s));
    assert(s->end == end);
    struct stat st;
    assert(!fstat(s->fd, &st) && st.st_size == end);
    check(s, id, "X");
    /* Two Reserve records precede the first Put. */
    assert(pwrite(s->fd, "Y", 1, 64 + 32 + 32 + 32) == 1);
    OK(rs_close(s));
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
    int total = RIDSTORE_SEGMENT_SIZE == 352 ? 32 : 520;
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
    assert(st.live_records == (uint64_t)total);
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
    OK(rs_close(s));
    OK(rs_verify("gc"));
    OK(rs_open("gc", &s));
    check(s, y, "live");
    check(s, x, NULL);
    OK(rs_begin(s, &b));
    OK(rs_put(b, y, "stale", 5));
    OK(rs_expect(b, y, &old));
    assert(rs_commit(b, NULL) == RS_CONFLICT);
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
            OK(rs_allocate(b, &w->id));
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
    assert(st.live_records == N && st.commit_seq == N * 12 && st.sync_groups <= N * 12);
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
    struct dirent *ent;
    while ((ent = readdir(d))) {
        if (ent->d_name[0] == '.')
            continue;
        assert(!unlinkat(dirfd(d), ent->d_name, 0));
    }
    closedir(d);
    assert(!rmdir(path));
}
#ifdef RS_TESTING
static const char *crash_at;
void rs_test_point(const char *where) {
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
        OK(rs_checkpoint(s));
        OK(rs_close(s));
        OK(rs_verify("fault"));
        cleanup("fault");
    }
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
            assert(stats.live_records == live);
        }
    }
    OK(rs_close(s));
    cleanup("model");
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
    assert(rs_commit(a, NULL) == RS_CONFLICT);
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    OK(rs_open("conflict", &s));
    check(s, id, NULL);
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
    uint32_t off = s->end;
    OK(rs_commit(b, NULL));
    size_t n = s->end - off;
    uint8_t saved[64];
    assert(n == sizeof saved && s->seg == 1);
    assert(pread(s->fd, saved, n, off) == (ssize_t)n);
    OK(rs_close(s));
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

int main(void) {
    assert(crc("123456789", 9) == 0xe3069283);
    char path[] = "/tmp/ridstore-test-XXXXXX";
    assert(mkdtemp(path) && !chdir(path));
#ifdef RS_TESTING
    failpoints();
#endif
    conflict();
    corruption();
    truncation();
    model();
    transactions();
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
    printf("PASS (segment=%u)\n", (unsigned)RIDSTORE_SEGMENT_SIZE);
}
