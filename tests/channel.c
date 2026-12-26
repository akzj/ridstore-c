#include "ridstore.h"
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static atomic_bool hold, paused, fail_sync;
static atomic_uint writes, syncs, checks;
static atomic_bool waiting;
static void tick(void) {
    nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
}
void rs_test_point(const char *where) {
    if (!strcmp(where, "space-start"))
        checks++;
    if (!strcmp(where, "queue-wait"))
        waiting = true;
    if (!strcmp(where, "writer-drained") && hold) {
        paused = true;
        while (hold)
            tick();
        paused = false;
    }
}
bool rs_test_fail(const char *where) {
    if (!strcmp(where, "write"))
        writes++;
    if (!strcmp(where, "sync")) {
        syncs++;
        return atomic_exchange(&fail_sync, false);
    }
    return false;
}

typedef struct {
    rs_batch *b;
    pthread_t thread;
    uint64_t seq;
    rs_result rc;
} job;
static void *commit(void *arg) {
    job *j = arg;
    j->rc = rs_commit(j->b, &j->seq);
    return NULL;
}
static rs_stats stats(rs_store *s) {
    rs_stats st;
    assert(rs_status(s, &st) == RS_OK);
    return st;
}
static void submit(rs_store *s, job *j, size_t depth) {
    assert(!pthread_create(&j->thread, NULL, commit, j));
    while (stats(s).queued_requests < depth)
        tick();
}
static void done(job *j, rs_result rc) {
    assert(!pthread_join(j->thread, NULL));
    assert(j->rc == rc);
}
/* Keep a separate, uncommitted Put in the processing prefix. */
static rs_batch *freeze(rs_store *s) {
    rs_batch *b;
    uint64_t id;
    assert(!rs_begin(s, &b));
    assert(!rs_allocate(b, &id));
    hold = true;
    assert(!rs_put(b, id, NULL, 0));
    while (!paused)
        tick();
    return b;
}
static uint64_t read_id(rs_store *s, uint64_t id, rs_token *t) {
    uint64_t value;
    size_t n = sizeof value;
    assert(!rs_get(s, id, &value, &n, t) && n == sizeof value);
    return value;
}
static uint64_t mixed(rs_store *s) {
    job jobs[10] = {0};
    uint64_t ids[90];
    for (int i = 0; i < 90; i++) {
        if (!(i % 9))
            assert(!rs_begin(s, &jobs[i / 9].b));
        assert(!rs_allocate(jobs[i / 9].b, &ids[i]));
    }
    rs_batch *guard = freeze(s);
    rs_stats before = stats(s);
    checks = 0;
    writes = syncs = 0;
    for (int i = 0; i < 90; i++) {
        uint64_t value = ids[i];
        assert(!rs_put(jobs[i / 9].b, ids[i], &value, sizeof value));
        value = 0;
        if (i % 9 == 8)
            submit(s, &jobs[i / 9], 1 + 10 * (i / 9 + 1));
    }
    size_t n = 0;
    assert(rs_get(s, ids[0], NULL, &n, NULL) == RS_NOT_FOUND);
    assert(stats(s).queued_bytes == sizeof ids);
    hold = false;
    for (int i = 0; i < 10; i++) {
        done(&jobs[i], RS_OK);
        assert(jobs[i].seq == before.commit_seq + i + 1);
    }
    rs_stats after = stats(s);
    assert(checks == 2); /* Separate guard drain, then all 90 business Puts. */
    assert(after.sync_groups == before.sync_groups + 1 &&
           after.buffer_writes == before.buffer_writes + 1);
    assert(writes == 1 && syncs == 1 && !after.queued_requests && !after.queued_bytes);
    for (int i = 0; i < 90; i++)
        assert(read_id(s, ids[i], NULL) == ids[i]);
    assert(!rs_abort(guard));
    return ids[0];
}
static void conditions(rs_store *s, uint64_t id) {
    job jobs[3] = {0};
    for (int i = 0; i < 3; i++)
        assert(!rs_begin(s, &jobs[i].b));
    rs_token t;
    uint64_t v = read_id(s, id, &t) + 1;
    rs_batch *guard = freeze(s);
    assert(!rs_delete(jobs[0].b, UINT64_MAX));
    assert(!rs_delete(jobs[0].b, id));
    submit(s, jobs, 4);
    for (int i = 1; i <= 2; i++) {
        assert(!rs_put(jobs[i].b, id, &v, sizeof v));
        assert(!rs_expect(jobs[i].b, id, &t));
        submit(s, jobs + i, 4 + 3 * i);
    }
    memset(&t, 0, sizeof t);
    hold = false;
    done(jobs, RS_NOT_FOUND);
    done(jobs + 1, RS_OK);
    done(jobs + 2, RS_CONFLICT);
    assert(read_id(s, id, NULL) == v);
    assert(!rs_abort(guard));
}
static void blocks(rs_store *s) {
    uint64_t ids[3];
    rs_batch *b;
    assert(!rs_begin(s, &b));
    for (int i = 0; i < 3; i++)
        assert(!rs_allocate(b, &ids[i]));
    rs_batch *guard = freeze(s);
    unsigned char buf[65536];
    for (int i = 0; i < 3; i++) {
        memset(buf, i + 1, sizeof buf);
        assert(!rs_put(b, ids[i], buf, sizeof buf - i));
    }
    memset(buf, 0, sizeof buf);
    hold = false;
    assert(!rs_commit(b, NULL));
    for (int i = 0; i < 3; i++) {
        size_t n = sizeof buf;
        assert(!rs_get(s, ids[i], buf, &n, NULL) && n == sizeof buf - i);
        for (size_t k = 0; k < n; k++)
            assert(buf[k] == i + 1);
    }
    assert(!rs_abort(guard));
}
static void *overflow(void *arg) {
    job *j = arg;
    j->rc = rs_put(j->b, j->seq, "x", 1);
    return NULL;
}
static void byte_limit(rs_store *s, uint64_t id) {
    job j = {.seq = id};
    assert(!rs_begin(s, &j.b));
    unsigned char data[32] = {0};
    assert(rs_put(j.b, id, data, sizeof data) == RS_LIMIT);
    hold = true;
    assert(!rs_put(j.b, id, data, sizeof data - 1));
    while (!paused)
        tick();
    waiting = false;
    assert(!pthread_create(&j.thread, NULL, overflow, &j));
    while (!waiting)
        tick();
    rs_stats st = stats(s);
    assert(st.queued_bytes == 31 && st.queued_requests == 1);
    hold = false;
    done(&j, RS_OK);
    assert(!rs_batch_wait(j.b));
    assert(read_id(s, id, NULL) == id + 1);
    assert(!rs_abort(j.b));
}
static void failure(rs_store *s, uint64_t id) {
    job jobs[2] = {0};
    for (int i = 0; i < 2; i++)
        assert(!rs_begin(s, &jobs[i].b));
    rs_batch *guard = freeze(s);
    for (int i = 0; i < 2; i++) {
        assert(!rs_put(jobs[i].b, id, &id, sizeof id));
        submit(s, jobs + i, 3 + 2 * i);
    }
    fail_sync = true;
    hold = false;
    for (int i = 0; i < 2; i++)
        done(jobs + i, RS_UNKNOWN);
    assert(rs_abort(guard) == RS_IO);
    assert(rs_close(s) == RS_IO);
}
int main(int argc, char **argv) {
    assert(argc == 2);
    alarm(30);
    rs_store *s;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.flush_ms = 60000;
    o.queue_bytes = 4 * 65536;
    assert(!rs_create_ex(argv[1], &o, &s));
    rs_batch *b;
    uint64_t first;
    assert(!rs_begin(s, &b));
    writes = syncs = 0;
    assert(!rs_allocate_range(b, 2049, &first) && first == 1);
    assert(writes == 1 && syncs == 1);
    assert(!rs_allocate_range(b, 1023, &first) && first == 2050);
    assert(writes == 1 && syncs == 1);
    assert(!rs_abort(b));
    uint64_t id = mixed(s);
    assert(id == 3073);
    conditions(s, id);
    blocks(s);
    assert(!rs_close(s));
    assert(!rs_verify(argv[1]));
    o.queue_bytes = 31;
    assert(!rs_open_ex(argv[1], &o, &s));
    byte_limit(s, id);
    assert(read_id(s, id, NULL) == id + 1);
    failure(s, id);
    assert(!rs_verify(argv[1]));
    puts("PASS channel (90 puts + 10 commits, 1 write, 1 sync)");
}
