#include "ridstore.h"
#include <assert.h>
#include <dirent.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

enum { CLIENTS = 6, KEYS = 12 };
typedef struct {
    rs_store *s;
    uint64_t ids[KEYS], versions[KEYS], commits;
    uint32_t seed;
    time_t stop;
} client;

static void ok(rs_result e) {
    if (e) {
        fprintf(stderr, "soak error: %d\n", e);
        abort();
    }
}
static void pattern(uint8_t *p, uint64_t id, uint64_t version) {
    for (size_t i = 0; i < 1024; i++)
        p[i] = (uint8_t)(id * 113 + i + version);
    memcpy(p, &version, 8);
    memcpy(p + 8, &id, 8);
}
static void check(client *c, int k) {
    uint8_t actual[1024], want[1024];
    size_t n = sizeof actual;
    pattern(want, c->ids[k], c->versions[k]);
    ok(rs_get(c->s, c->ids[k], actual, &n, NULL));
    assert(n == sizeof want && !memcmp(actual, want, n));
}
static void *run(void *arg) {
    client *c = arg;
    do {
        c->seed = c->seed * 1664525u + 1013904223u;
        int k = (c->seed >> 16) % KEYS;
        rs_batch *b;
        ok(rs_begin(c->s, &b));
        uint8_t v[1024];
        pattern(v, c->ids[k], c->versions[k] + 1);
        ok(rs_put(b, c->ids[k], v, sizeof v));
        if (c->seed % 11 == 0) {
            uint64_t first;
            ok(rs_allocate_range(b, 8, &first));
            ok(rs_put(b, first + 7, v, sizeof v));
            ok(rs_abort(b));
            size_t n = 0;
            assert(rs_get(c->s, first + 7, NULL, &n, NULL) == RS_NOT_FOUND);
        } else {
            ok(rs_commit(b, NULL));
            c->versions[k]++;
            c->commits++;
        }
        check(c, k);
        nanosleep(&(struct timespec){.tv_nsec = 5000000}, NULL);
    } while (time(NULL) < c->stop);
    return NULL;
}
int main(int argc, char **argv) {
    long duration = argc > 1 ? strtol(argv[1], NULL, 10) : 60;
    if (duration < 1 || duration > 604800)
        return 2;
    char tmp[] = "/tmp/rs-soak-XXXXXX";
    assert(mkdtemp(tmp) && !chdir(tmp));
    rs_options o = rs_defaults();
    o.queue_depth = 2;
    o.max_open_segments = 2;
    o.queue_bytes = 2048;
    o.buffer_bytes = 8192;
    o.maintenance_ms = 50;
    o.mapping_cache_bytes = 65536;
    rs_store *s;
    ok(rs_create_ex("db", &o, &s));
    client c[CLIENTS] = {0};
    for (int i = 0; i < CLIENTS; i++) {
        c[i].seed = i + 1;
        rs_batch *b;
        ok(rs_begin(s, &b));
        for (int k = 0; k < KEYS; k++) {
            ok(rs_allocate(b, &c[i].ids[k]));
            uint8_t v[1024];
            pattern(v, c[i].ids[k], 0);
            ok(rs_put(b, c[i].ids[k], v, sizeof v));
        }
        ok(rs_commit(b, NULL));
    }
    time_t until = time(NULL) + duration;
    uint64_t gc = 0, checkpoints = 0, waits = 0, rounds = 0;
    do {
        time_t stop = time(NULL) + 10;
        pthread_t pool[CLIENTS];
        for (int i = 0; i < CLIENTS; i++) {
            c[i].s = s;
            c[i].stop = stop > until ? until : stop;
            assert(!pthread_create(&pool[i], NULL, run, &c[i]));
        }
        for (int i = 0; i < CLIENTS; i++)
            assert(!pthread_join(pool[i], NULL));
        rs_stats st;
        ok(rs_status(s, &st));
        ok(st.maintenance_error);
        assert(st.live_records == CLIENTS * KEYS);
        waits += st.queue_waits;
        gc += st.reclaimed_segments;
        checkpoints += st.checkpoints;
        ok(rs_close(s));
        ok(rs_verify("db"));
        ok(rs_open_ex("db", &o, &s));
        for (int i = 0; i < CLIENTS; i++) {
            c[i].s = s;
            for (int k = 0; k < KEYS; k++)
                check(c + i, k);
        }
        rounds++;
    } while (time(NULL) < until);
    ok(rs_close(s));
    uint64_t commits = 0;
    for (int i = 0; i < CLIENTS; i++)
        commits += c[i].commits;
    printf("soak PASS: commits=%" PRIu64 " restarts=%" PRIu64 " checkpoints=%" PRIu64
           " retired=%" PRIu64 " queue_waits=%" PRIu64 "\n",
           commits, rounds, checkpoints, gc, waits);
    DIR *dir = opendir("db");
    assert(dir);
    struct dirent *d;
    while ((d = readdir(dir)))
        if (d->d_name[0] != '.')
            assert(!unlinkat(dirfd(dir), d->d_name, 0));
    closedir(dir);
    assert(!rmdir("db") && !chdir("/") && !rmdir(tmp));
}
