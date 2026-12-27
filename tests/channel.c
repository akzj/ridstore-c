#include "ridstore.h"
#include "engine/channel.h"
#include "base/codec.h"
#include "transaction/allocator.h"
#include "transaction/batch.h"
#include "live_count.h"
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static _Thread_local unsigned copy_id;
static atomic_bool test_replies;
static atomic_uint before_wait, released, returned, signals;
static atomic_bool copying[10], hold_copy[10];
static _Thread_local bool cold_reader, writer_thread;
static atomic_bool fail_install;
static atomic_bool pause_lookup, in_lookup, fail_lookup, stop_build, frozen;
static atomic_uint paused_pages;
static atomic_bool release_pages, installing, pause_before_root, before_root;
static atomic_bool pause_write, at_write, fail_write;
static atomic_bool hold, paused, fail_sync, stop_after_group, group_replied;
static atomic_uint lookups, sorts, pages, full_windows;
static atomic_bool gate, candidate, missed, hold_candidate;
static atomic_uint permit;
static atomic_uint writes, syncs, checks, drains;
static atomic_bool pause_reclaim, reclaimed;
static _Thread_local rs_store *waiting_store;
static atomic_bool pause_return, return_loaded, return_done;
static atomic_bool waiting, pause_sync, at_sync, checkpoint_waiting;
static void tick(void) {
    nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
}
void rs_test_point(const char *where) {
    if (!strcmp(where, "reply-signal-start"))
        signals++;
    if (test_replies && !strcmp(where, "reply-before-wait")) {
        unsigned turn = ++before_wait;
        while (released < turn)
            tick();
    }
    if (test_replies && !strcmp(where, "reply-released")) {
        unsigned turn = ++released;
        while (returned < turn)
            tick();
    }
    if (pause_return && !strcmp(where, "batch-return-loaded")) {
        return_loaded = true;
        while (pause_return)
            tick();
    }
    if (return_loaded && !strcmp(where, "batch-returned"))
        return_done = true;
    if (pause_reclaim && !strcmp(where, "channel-reclaimed")) {
        reclaimed = true;
        while (pause_reclaim)
            tick();
    }
    if (copy_id && !strcmp(where, "enqueue-copy-start")) {
        copying[copy_id] = true;
        while (hold_copy[copy_id])
            tick();
    }
    if (!strcmp(where, "idle-candidate")) {
        candidate = true;
        while (hold_candidate)
            tick();
    }
    if (!strcmp(where, "idle-lock-missed"))
        missed = true;
    if (!strcmp(where, "writer-drained"))
        writer_thread = true;
    if (stop_after_group && !strcmp(where, "group-replied")) {
        group_replied = true;
        while (stop_after_group)
            tick();
    }
    if (writer_thread && pause_lookup && !strcmp(where, "snapshot-lookup-page")) {
        in_lookup = true;
        while (pause_lookup)
            tick();
        in_lookup = false;
    }
    if (stop_build && !strcmp(where, "frozen")) {
        frozen = true;
        while (stop_build)
            tick();
    }
    if (cold_reader && pause_before_root && !strcmp(where, "before-root-read")) {
        before_root = true;
        while (pause_before_root)
            tick();
    }
    if (!strcmp(where, "snapshot-lookup-page"))
        pages++;
    if (cold_reader && !strcmp(where, "snapshot-lookup-page")) {
        cold_reader = false;
        paused_pages++;
        while (!release_pages)
            tick();
    }
    if (!strcmp(where, "before-root-lock"))
        installing = true;
    if (!strcmp(where, "commit-lookup"))
        lookups++;
    if (!strcmp(where, "commit-window-full"))
        full_windows++;
    if (!strcmp(where, "commit-sort"))
        sorts++;
    if (!strcmp(where, "checkpoint-wait"))
        checkpoint_waiting = true;
    if (!strcmp(where, "space-start"))
        checks++;
    if (waiting_store && !strcmp(where, "queue-resume")) {
        /* The guard frees only a descriptor. A wake alone cannot mean
         * that this producer acquired space for its large record. */
        assert(atomic_load(&waiting_store->writer.blocked));
    }
    if (!strcmp(where, "queue-wait"))
        waiting = true;
    if (!strcmp(where, "writer-drained"))
        drains++;
    if (!strcmp(where, "writer-drained") && hold) {
        paused = true;
        while (hold)
            tick();
        paused = false;
    }
}
bool rs_test_fail(const char *where) {
    if (!strcmp(where, "rename"))
        return atomic_exchange(&fail_install, false);
    if (writer_thread && !strcmp(where, "read") && atomic_exchange(&fail_lookup, false))
        return true;
    if (!strcmp(where, "write")) {
        writes++;
        if (pause_write) {
            at_write = true;
            while (pause_write)
                tick();
            at_write = false;
            return atomic_exchange(&fail_write, false);
        }
    }
    if (!strcmp(where, "sync")) {
        syncs++;
        while (gate && syncs > permit)
            tick();
        if (pause_sync) {
            at_sync = true;
            while (pause_sync)
                tick();
            at_sync = false;
        }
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
static void check_sorted_batch(rs_store *s, uint64_t first, unsigned count) {
    for (unsigned i = 0; i < count; i++) {
        uint64_t id = first + i;
        if (i % 7 == 0) {
            size_t n = 0;
            assert(rs_get(s, id, NULL, &n, NULL) == RS_NOT_FOUND);
        } else
            assert(read_id(s, id, NULL) == id);
    }
}

static uint64_t sorted_batch(rs_store *s, unsigned count, unsigned prefix) {
    rs_batch *b;
    uint64_t first;
    assert(!rs_begin(s, &b));
    /* Allocation itself inserts sorted mutation slots. Use another batch
     * for the overwrite so its first touches determine the actual order. */
    assert(!rs_allocate_range(b, count, &first));
    for (unsigned i = 0; i < count; i++)
        assert(!rs_put(b, first + i, &first, sizeof first));
    assert(!rs_commit(b, NULL));
    assert(!rs_begin(s, &b));
    sorts = 0;
    for (unsigned k = 0; k < count; k++) {
        /* An ordered prefix of high keys, then the remaining keys in reverse. */
        unsigned i = k < prefix ? count - prefix + k : count - k - 1;
        uint64_t id = first + i, old = 0;
        assert(!rs_put(b, id, &old, sizeof old));
        if (i % 7 == 0)
            assert(!rs_delete(b, id));
        else
            assert(!rs_put(b, id, &id, sizeof id));
    }
    assert(!rs_commit(b, NULL));
    assert(sorts == 1);
    check_sorted_batch(s, first, count);
    return first;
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
    lookups = sorts = 0;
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
    assert(stats(s).queued_bytes == sizeof ids + 101 * sizeof(request));
    hold = false;
    for (int i = 0; i < 10; i++) {
        done(&jobs[i], RS_OK);
        assert(jobs[i].seq == before.commit_seq + i + 1);
    }
    rs_stats after = stats(s);
    assert(after.synced_batches - before.synced_batches == 10 &&
           after.group_sync_ns >= after.group_sync_max_ns);
    assert(!lookups && !sorts);
    assert(checks == 2); /* Separate guard drain, then all 90 business Puts. */
    assert(after.sync_groups == before.sync_groups + 1 &&
           after.buffer_writes == before.buffer_writes + 1);
    assert(writes == 1 && syncs == 1 && !after.queued_requests && !after.queued_bytes);
    for (int i = 0; i < 90; i++)
        assert(read_id(s, ids[i], NULL) == ids[i]);
    assert(!rs_abort(guard));
    return ids[0];
}
static uint64_t allocated_conditions(rs_store *s, uint64_t existing) {
    job jobs[4] = {0};
    for (unsigned i = 0; i < 4; i++)
        assert(!rs_begin(s, &jobs[i].b));
    rs_token token;
    read_id(s, existing, &token);
    uint64_t first, rejected, last;
    assert(!rs_allocate_range(jobs[1].b, 3, &first));
    assert(!rs_allocate_range(jobs[2].b, 2, &rejected));
    assert(!rs_allocate(jobs[3].b, &last));
    rs_batch *guard = freeze(s);
    lookups = sorts = 0;
    /* Earlier tombstone, fresh create, then a failed guard. */
    assert(!rs_delete(jobs[0].b, first));
    submit(s, jobs, 3);
    assert(!rs_expect(jobs[1].b, first, NULL));
    assert(!rs_put(jobs[1].b, first + 2, &first, sizeof first));
    assert(!rs_put(jobs[1].b, first, &first, sizeof first));
    submit(s, jobs + 1, 7);
    assert(!rs_put(jobs[2].b, rejected, &first, sizeof first));
    assert(!rs_put(jobs[2].b, rejected + 1, &first, sizeof first));
    assert(!rs_expect(jobs[2].b, rejected + 1, &token));
    submit(s, jobs + 2, 11);
    /* The next batch in the same drain can still commit. */
    assert(!rs_put(jobs[3].b, last, &last, sizeof last));
    submit(s, jobs + 3, 13);
    hold = false;
    done(jobs, RS_OK);
    done(jobs + 1, RS_OK);
    done(jobs + 2, RS_CONFLICT);
    done(jobs + 3, RS_OK);
    assert(jobs[3].seq == jobs[1].seq + 1);
    assert(read_id(s, last, NULL) == last);
    assert(lookups == 2 && !sorts);
    assert(read_id(s, first, NULL) == first);
    assert(read_id(s, first + 2, NULL) == first);
    size_t n = 0;
    assert(rs_get(s, rejected, NULL, &n, NULL) == RS_NOT_FOUND);
    assert(!rs_abort(guard));

    /* An old key following a range requires sorting but no new lookup. */
    rs_batch *b;
    uint64_t fresh;
    assert(!rs_begin(s, &b));
    assert(!rs_allocate(b, &fresh));
    assert(!rs_put(b, fresh, &fresh, sizeof fresh));
    assert(!rs_delete(b, first + 2));
    assert(!rs_commit(b, NULL));
    assert(sorts == 1 && lookups == 2);
    return first;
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
        assert(!rs_put(jobs[i].b, id + (i == 2), &v, sizeof v));
        assert(!rs_expect(jobs[i].b, id, &t));
        submit(s, jobs + i, 4 + 3 * i);
    }
    memset(&t, 0, sizeof t);
    hold = false;
    done(jobs, RS_NOT_FOUND);
    done(jobs + 1, RS_OK);
    done(jobs + 2, RS_CONFLICT);
    assert(read_id(s, id, NULL) == v);
    assert(read_id(s, id + 1, NULL) == id + 1);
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
    unsigned char data[33] = {0};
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
    assert(st.queued_bytes == rsi_request_bytes(32) && st.queued_requests == 1);
    hold = false;
    done(&j, RS_OK);
    assert(!rs_batch_wait(j.b));
    assert(read_id(s, id, NULL) == id + 1);
    assert(!rs_abort(j.b));
}
static void blind_writes(rs_store *s) {
    rs_batch *b, *other;
    uint64_t id, v = 1;
    assert(!rs_begin(s, &b));
    assert(!rs_allocate_range(b, 2, &id));
    assert(!rs_put(b, id, &v, sizeof v));
    assert(!rs_put(b, id + 1, &v, sizeof v));
    assert(!rs_commit(b, NULL));
    assert(!rs_checkpoint(s));
    rs_token token;
    assert(read_id(s, id, &token) == 1);

    /* Repeated blind Puts do no reads. Only the explicit guard reads the root. */
    lookups = pages = 0;
    assert(!rs_begin(s, &b));
    assert(!rs_put(b, id, &v, sizeof v));
    v = 2;
    assert(!rs_put(b, id, &v, sizeof v));
    assert(!rs_batch_wait(b));
    assert(!lookups && !pages);
    assert(!rs_checkpoint(s));
    pages = 0;
    assert(!rs_expect(b, id, &token));
    assert(!rs_commit(b, NULL));
    assert(lookups == 1 && pages > 0);
    assert(read_id(s, id, &token) == 2);

    /* An intervening overwrite invalidates the explicit token. */
    assert(!rs_begin(s, &b));
    assert(!rs_put(b, id, &v, sizeof v));
    assert(!rs_batch_wait(b));
    assert(!rs_begin(s, &other));
    v = 3;
    assert(!rs_put(other, id, &v, sizeof v));
    assert(!rs_commit(other, NULL));
    assert(!rs_checkpoint(s));
    assert(!rs_put(b, id + 1, &v, sizeof v));
    assert(!rs_expect(b, id, &token));
    assert(rs_commit(b, NULL) == RS_CONFLICT);
    assert(read_id(s, id, NULL) == 3 && read_id(s, id + 1, NULL) == 1);

    /* The stale guard still fails on the next attempt. */
    lookups = 0;
    assert(!rs_begin(s, &b));
    assert(!rs_expect(b, id, &token));
    assert(!rs_put(b, id, &v, sizeof v));
    assert(rs_commit(b, NULL) == RS_CONFLICT && lookups == 1);

    /* Neither delete nor replacement performs a lookup. */
    lookups = 0;
    assert(!rs_begin(s, &b));
    assert(!rs_put(b, id, &v, sizeof v));
    assert(!rs_delete(b, id + 1));
    assert(!rs_put(b, id + 1, &v, sizeof v));
    assert(!rs_commit(b, NULL) && !lookups);
    assert(read_id(s, id + 1, NULL) == v);

    /* The guard must see the preceding unpublished tombstone. */
    read_id(s, id, &token);
    job jobs[2] = {0};
    assert(!rs_begin(s, &jobs[0].b));
    assert(!rs_begin(s, &jobs[1].b));
    rs_batch *guard = freeze(s);
    uint64_t groups = stats(s).sync_groups;
    assert(!rs_put(jobs[1].b, id, &v, sizeof v));
    assert(!rs_delete(jobs[0].b, id));
    submit(s, jobs, 4);
    assert(!rs_expect(jobs[1].b, id, &token));
    submit(s, jobs + 1, 6);
    hold = false;
    done(jobs, RS_OK);
    done(jobs + 1, RS_CONFLICT);
    assert(stats(s).sync_groups == groups + 1);
    size_t n = 0;
    assert(rs_get(s, id, NULL, &n, NULL) == RS_NOT_FOUND);
    assert(!rs_abort(guard));
}
static void staged_delete(rs_store *s, uint64_t id) {
    job jobs[3] = {0};
    for (int i = 0; i < 3; i++)
        assert(!rs_begin(s, &jobs[i].b));
    rs_batch *guard = freeze(s);
    rs_stats before = stats(s);
    assert(!rs_put(jobs[0].b, id, &id, sizeof id));
    submit(s, jobs, 3);
    assert(!rs_delete(jobs[1].b, id));
    submit(s, jobs + 1, 5);
    assert(!rs_put(jobs[2].b, id, &id, sizeof id));
    submit(s, jobs + 2, 7);
    hold = false;
    done(jobs, RS_OK);
    done(jobs + 1, RS_OK);
    done(jobs + 2, RS_OK);
    rs_stats after = stats(s);
    assert(after.sync_groups == before.sync_groups + 1 &&
           after.commit_seq == before.commit_seq + 3);
    assert(read_id(s, id, NULL) == id);
    assert(!rs_abort(guard));
}

/* Two commits on opposite sides of both former drain limits. */
static void backlog(rs_store *s) {
    job jobs[2] = {0};
    uint64_t ids[2];
    for (unsigned i = 0; i < 2; i++) {
        assert(!rs_begin(s, &jobs[i].b));
        assert(!rs_allocate(jobs[i].b, &ids[i]));
    }
    rs_batch *guard = freeze(s);
    drains = syncs = 0;
    uint8_t value[1024] = {0};
    for (unsigned i = 0; i < 2; i++) {
        for (unsigned k = 0; k < 600; k++) {
            memcpy(value, &k, sizeof k);
            assert(!rs_put(jobs[i].b, ids[i], value, sizeof value));
        }
        submit(s, &jobs[i], 1 + 601 * (i + 1));
    }
    hold = false;
    done(&jobs[0], RS_OK);
    done(&jobs[1], RS_OK);
    assert(drains == 1 && syncs == 1 && jobs[1].seq == jobs[0].seq + 1);
    for (unsigned i = 0; i < 2; i++) {
        uint8_t got[1024];
        size_t n = sizeof got;
        assert(!rs_get(s, ids[i], got, &n, NULL) && n == sizeof got && !memcmp(value, got, n));
    }
    assert(!rs_abort(guard));
}

static void split_group(rs_store *s) {
    job jobs[2] = {0};
    uint64_t first[2];
    for (int i = 0; i < 2; i++) {
        assert(!rs_begin(s, &jobs[i].b));
        assert(!rs_allocate_range(jobs[i].b, RIDSTORE_MAX_BATCH_MUTATIONS, &first[i]));
    }
    rs_batch *guard = freeze(s);
    uint64_t groups = stats(s).sync_groups;
    for (int i = 0; i < 2; i++) {
        assert(!rs_put(jobs[i].b, first[i], first + i, sizeof first[i]));
        submit(s, jobs + i, 3 + 2 * i);
    }
    stop_after_group = true;
    hold = false;
    while (!group_replied)
        tick();
    /* First reply can already be destroyed while the second request
     * is still inside stage. Never include it in a later wakeup. */
    done(jobs, RS_OK);
    stop_after_group = false;
    done(jobs + 1, RS_OK);
    for (int i = 0; i < 2; i++)
        assert(read_id(s, first[i], NULL) == first[i]);
    assert(jobs[1].seq == jobs[0].seq + 1 && stats(s).sync_groups == groups + 2);
    assert(!rs_abort(guard));
}

static rs_result checkpoint_result;
static void *checkpoint(void *arg) {
    checkpoint_result = rs_checkpoint(arg);
    return NULL;
}

typedef struct {
    rs_store *s;
    uint64_t id, value;
    rs_result rc;
} cold_get;
static void *read_cold(void *arg) {
    cold_get *r = arg;
    size_t n = sizeof r->value;
    cold_reader = true;
    r->rc = rs_get(r->s, r->id, &r->value, &n, NULL);
    assert(r->rc || n == sizeof r->value);
    return NULL;
}

/* Stop inside backend page reads. Freeze a replacement and a tombstone,
 * then commit again while the installer is waiting for the old readers. */
static void cold_visibility(rs_store *s) {
    rs_batch *b;
    uint64_t first;
    assert(!rs_begin(s, &b));
    assert(!rs_allocate_range(b, 4, &first));
    for (uint64_t i = 0; i < 4; i++)
        assert(!rs_put(b, first + i, &i, sizeof i));
    assert(!rs_commit(b, NULL));
    assert(!rs_checkpoint(s));
    rs_stats before = stats(s);
    installing = release_pages = false;
    paused_pages = 0;
    cold_get gets[4];
    pthread_t readers[4], installer;
    for (unsigned i = 0; i < 4; i++) {
        gets[i] = (cold_get){.s = s, .id = first + i};
        assert(!pthread_create(readers + i, NULL, read_cold, gets + i));
    }
    while (paused_pages < 4)
        tick();
    uint64_t frozen = 11, active = 22;
    assert(!rs_begin(s, &b));
    assert(!rs_put(b, first, &frozen, sizeof frozen));
    assert(!rs_delete(b, first + 1));
    assert(!rs_put(b, first + 2, &frozen, sizeof frozen));
    assert(!rs_commit(b, NULL));
    assert(!pthread_create(&installer, NULL, checkpoint, s));
    while (!installing)
        tick();
    assert(!rs_begin(s, &b));
    assert(!rs_put(b, first + 2, &active, sizeof active));
    assert(!rs_commit(b, NULL));
    rs_stats during = stats(s);
    assert(during.commit_seq == before.commit_seq + 2);
    assert(during.covered_seq == before.covered_seq && during.frozen_entries == 3);
    assert(read_id(s, first + 2, NULL) == active);
    release_pages = true;
    for (unsigned i = 0; i < 4; i++)
        assert(!pthread_join(readers[i], NULL));
    assert(!pthread_join(installer, NULL) && checkpoint_result == RS_OK);
    assert(!gets[0].rc && gets[0].value == frozen);
    assert(gets[1].rc == RS_NOT_FOUND);
    assert(!gets[2].rc && gets[2].value == active);
    assert(!gets[3].rc && gets[3].value == 3);
    assert(stats(s).covered_seq == before.commit_seq + 1);

    /* A replacement may also finish between the delta miss and root lock.
     * The reader must use the new root even when both deltas are empty. */
    pause_before_root = true;
    assert(!pthread_create(readers, NULL, read_cold, gets + 3));
    while (!before_root)
        tick();
    assert(!rs_begin(s, &b));
    assert(!rs_put(b, first + 3, &active, sizeof active));
    assert(!rs_commit(b, NULL));
    assert(!rs_checkpoint(s));
    assert(!stats(s).delta_entries);
    pause_before_root = false;
    assert(!pthread_join(readers[0], NULL));
    assert(!gets[3].rc && gets[3].value == active);
}

/* Stage a Commit before the next Batch misses in Mapping. A new cut must
 * wait, but readers and status queries must not wait for the page read. */
static void writer_lookup(const char *path, rs_options o, bool fail) {
    rs_store *s;
    rs_batch *b;
    uint64_t id, old = 12, fresh = 31, added;
    assert(!rs_open_ex(path, &o, &s));
    assert(!rs_begin(s, &b));
    assert(!rs_allocate(b, &id));
    assert(!rs_put(b, id, &old, sizeof old));
    assert(!rs_commit(b, NULL));
    assert(!rs_checkpoint(s));
    job jobs[2] = {0};
    assert(!rs_begin(s, &jobs[0].b));
    assert(!rs_allocate(jobs[0].b, &added));
    assert(!rs_begin(s, &jobs[1].b));
    uint64_t bid = rs_batch_id(jobs[0].b);
    rs_batch *guard = freeze(s);
    rs_stats before = stats(s);
    checkpoint_waiting = false;
    rs_token token;
    read_id(s, id, &token);
    pause_lookup = true;
    assert(!rs_put(jobs[0].b, added, &fresh, sizeof fresh));
    submit(s, jobs, 3);
    assert(!rs_put(jobs[1].b, id, &fresh, sizeof fresh));
    assert(!rs_expect(jobs[1].b, id, &token));
    submit(s, jobs + 1, 6);
    hold = false;
    while (!in_lookup)
        tick();
    pthread_t t;
    assert(!pthread_create(&t, NULL, checkpoint, s));
    while (!checkpoint_waiting)
        tick();
    rs_batch_info info;
    assert(!rs_batch_status(s, bid, &info) && info.state == RS_BATCH_OPEN);
    assert(stats(s).commit_seq == before.commit_seq);
    assert(read_id(s, id, NULL) == old);
    size_t n = 0;
    assert(rs_get(s, added, NULL, &n, NULL) == RS_NOT_FOUND);
    fail_lookup = fail;
    pause_lookup = false;
    done(jobs, fail ? RS_UNKNOWN : RS_OK);
    done(jobs + 1, fail ? RS_IO : RS_OK);
    assert(!pthread_join(t, NULL));
    assert(checkpoint_result == (fail ? RS_IO : RS_OK));
    if (!fail)
        assert(stats(s).covered_seq == before.commit_seq + 2);
    assert(rs_abort(guard) == (fail ? RS_IO : RS_OK));
    assert(rs_close(s) == (fail ? RS_IO : RS_OK));
    assert(!rs_open_ex(path, &o, &s));
    assert(read_id(s, id, NULL) == (fail ? old : fresh));
    if (!fail)
        assert(read_id(s, added, NULL) == fresh);
    assert(!rs_close(s));
}

/* Existing builders can reach installation during a condition-only lookup.
 * The Writer must pin the root until the page read finishes. */
static void writer_during_build(rs_store *s) {
    rs_batch *b;
    uint64_t id, v = 42, added;
    assert(!rs_begin(s, &b));
    assert(!rs_allocate(b, &id));
    assert(!rs_put(b, id, &v, sizeof v));
    assert(!rs_commit(b, NULL));
    assert(!rs_checkpoint(s));
    rs_token token;
    assert(read_id(s, id, &token) == v);
    job j = {0};
    assert(!rs_begin(s, &j.b));
    assert(!rs_allocate(j.b, &added));
    assert(!rs_put(j.b, added, &v, sizeof v));
    assert(!rs_expect(j.b, id, &token));
    assert(!rs_batch_wait(j.b));
    pthread_t t;
    installing = frozen = false;
    stop_build = true;
    assert(!pthread_create(&t, NULL, checkpoint, s));
    while (!frozen)
        tick();
    pause_lookup = true;
    assert(!pthread_create(&j.thread, NULL, commit, &j));
    while (!in_lookup)
        tick();
    assert(read_id(s, id, NULL) == v);
    uint64_t checkpoints = stats(s).checkpoints;
    stop_build = false;
    while (!installing)
        tick();
    assert(stats(s).checkpoints == checkpoints);
    pause_lookup = false;
    done(&j, RS_OK);
    assert(!pthread_join(t, NULL) && checkpoint_result == RS_OK);
    assert(stats(s).covered_seq + 1 == j.seq);
    assert(read_id(s, added, NULL) == v);
}

/* Block an early Put transfer before pwrite. Readers still see the old
 * address, and a checkpoint cannot consume the in-flight log tail. */
static void early_write(const char *path, rs_options o, uint64_t id, bool fail, bool timer) {
    o.buffer_bytes = timer ? 1024 : 40;
    o.flush_ms = timer ? 5 : 60000;
    rs_store *s;
    rs_batch *b;
    assert(!rs_open_ex(path, &o, &s));
    uint64_t old = read_id(s, id, NULL), fresh = old + 1;
    assert(!rs_begin(s, &b));
    rs_stats before = stats(s);
    checkpoint_waiting = false;
    fail_write = fail;
    pause_write = true;
    assert(!rs_put(b, id, &fresh, sizeof fresh));
    while (!at_write)
        tick();
    assert(read_id(s, id, NULL) == old);
    rs_stats during = stats(s);
    assert(during.buffered_bytes == 40 && during.buffer_writes == before.buffer_writes);
    pthread_t t;
    assert(!pthread_create(&t, NULL, checkpoint, s));
    while (!checkpoint_waiting)
        tick();
    assert(read_id(s, id, NULL) == old);
    pause_write = false;
    assert(!pthread_join(t, NULL));
    assert(checkpoint_result == (fail ? RS_IO : RS_OK));
    if (!fail) {
        assert(read_id(s, id, NULL) == old);
        assert(stats(s).buffer_writes == before.buffer_writes + 1);
    }
    assert(rs_commit(b, NULL) == (fail ? RS_IO : RS_OK));
    assert(rs_close(s) == (fail ? RS_IO : RS_OK));
    assert(!rs_open_ex(path, &o, &s));
    assert(read_id(s, id, NULL) == (fail ? old : fresh));
    assert(!rs_close(s));
}

/* Pause inside the actual sync call, after the commit bytes were written. */
static void visibility(rs_store *s, uint64_t id) {
    job j = {0};
    rs_stats before = stats(s);
    uint64_t live = count_live(s);
    uint64_t old = read_id(s, id, NULL), fresh = old + 1, added;
    assert(!rs_begin(s, &j.b));
    assert(!rs_allocate(j.b, &added));
    assert(!rs_put(j.b, id, &fresh, sizeof fresh));
    assert(!rs_delete(j.b, id + 1));
    assert(!rs_put(j.b, added, &fresh, sizeof fresh));
    pause_sync = true;
    assert(!pthread_create(&j.thread, NULL, commit, &j));
    while (!at_sync)
        tick();
    assert(read_id(s, id, NULL) == old);
    assert(read_id(s, id + 1, NULL) == id + 1);
    size_t n = 0;
    assert(rs_get(s, added, NULL, &n, NULL) == RS_NOT_FOUND);
    rs_stats during = stats(s);
    assert(during.commit_seq == before.commit_seq && count_live(s) == live);
    pthread_t t;
    assert(!pthread_create(&t, NULL, checkpoint, s));
    while (!checkpoint_waiting)
        tick();
    assert(read_id(s, id, NULL) == old);
    pause_sync = false;
    done(&j, RS_OK);
    assert(!pthread_join(t, NULL));
    assert(checkpoint_result == RS_OK);
    assert(stats(s).covered_seq == j.seq && j.seq == before.commit_seq + 1);
    assert(read_id(s, id, NULL) == fresh && read_id(s, added, NULL) == fresh);
    assert(rs_get(s, id + 1, NULL, &n, NULL) == RS_NOT_FOUND);
}
/* Separate drains overwrite the same RID while the first sync is stopped.
 * Even if the OS persists later bytes, only the captured prefix may publish. */
static void pipeline(const char *path, rs_options o, uint64_t id, bool fail) {
    rs_store *s;
    assert(!rs_open_ex(path, &o, &s));
    job jobs[3] = {0};
    uint64_t bids[3], old = read_id(s, id, NULL);
    for (int i = 0; i < 3; i++) {
        assert(!rs_begin(s, &jobs[i].b));
        bids[i] = rs_batch_id(jobs[i].b);
    }
    rs_stats before = stats(s);
    syncs = writes = 0;
    permit = 0;
    gate = true;
    for (unsigned i = 0; i < 3; i++) {
        uint64_t v = old + i + 1;
        assert(!rs_put(jobs[i].b, id, &v, sizeof v));
        assert(!pthread_create(&jobs[i].thread, NULL, commit, jobs + i));
        while (!syncs || writes < i + 1 || stats(s).queued_bytes)
            tick();
        rs_batch_info info;
        assert(!rs_batch_status(s, bids[i], &info) && info.state == RS_BATCH_OPEN);
        assert(read_id(s, id, NULL) == old && stats(s).commit_seq == before.commit_seq);
    }
    assert(writes == 3 && syncs == 1);
    checkpoint_waiting = false;
    pthread_t t;
    assert(!pthread_create(&t, NULL, checkpoint, s));
    while (!checkpoint_waiting)
        tick();
    permit = 1;
    done(jobs, RS_OK);
    while (syncs < 2)
        tick();
    assert(jobs[0].seq == before.commit_seq + 1);
    assert(read_id(s, id, NULL) == old + 1 && stats(s).commit_seq == jobs[0].seq);
    for (int i = 1; i < 3; i++) {
        rs_batch_info info;
        assert(!rs_batch_status(s, bids[i], &info) && info.state == RS_BATCH_OPEN);
    }
    fail_sync = fail;
    gate = false;
    for (int i = 1; i < 3; i++) {
        done(jobs + i, fail ? RS_UNKNOWN : RS_OK);
        if (!fail)
            assert(jobs[i].seq == jobs[0].seq + i);
    }
    assert(!pthread_join(t, NULL));
    assert(checkpoint_result == (fail ? RS_IO : RS_OK));
    if (!fail) {
        rs_stats after = stats(s);
        assert(after.sync_groups == before.sync_groups + 2 && after.covered_seq == jobs[2].seq);
        assert(after.synced_batches == before.synced_batches + 3);
        assert(read_id(s, id, NULL) == old + 3);
    }
    assert(rs_close(s) == (fail ? RS_IO : RS_OK));
    assert(!rs_open_ex(path, &o, &s));
    /* Injected fsync failure leaves complete writes in the page cache. */
    assert(read_id(s, id, NULL) == old + 3);
    assert(!rs_close(s));
}

/* Force the race between the two eligibility checks. The sync thread
 * drops control first, so the Writer can take the completion itself. */
enum handoff { DIRECT, NEW_REQUEST, READER };
static void handoff_test(rs_store *s, uint64_t id, enum handoff mode) {
    job j = {0};
    rs_batch *other;
    assert(!rs_begin(s, &other));
    assert(!rs_begin(s, &j.b));
    uint64_t value = read_id(s, id, NULL) + 1;
    assert(!rs_put(j.b, id, &value, sizeof value));
    assert(!rs_batch_wait(j.b));
    rs_stats before = stats(s);
    pause_sync = true;
    assert(!pthread_create(&j.thread, NULL, commit, &j));
    while (!at_sync)
        tick();
    for (;;) {
        pthread_mutex_lock(&s->control);
        bool parked = s->writer.parked && !s->writer.queued;
        pthread_mutex_unlock(&s->control);
        if (parked)
            break;
        tick();
    }
    candidate = missed = false;
    hold_candidate = mode == NEW_REQUEST;
    if (mode == READER)
        pthread_rwlock_rdlock(&s->lock);
    pause_sync = false;
    while (!candidate)
        tick();
    if (mode == NEW_REQUEST) {
        assert(!rs_batch_wait(other));
        /* Writer must publish and reply even with the sync thread stalled. */
        done(&j, RS_OK);
        hold_candidate = false;
    } else {
        if (mode == READER) {
            while (!missed)
                tick();
            pthread_rwlock_unlock(&s->lock);
        }
        done(&j, RS_OK);
    }
    assert(!rs_abort(other));
    rs_stats after = stats(s);
    assert(j.seq == before.commit_seq + 1 && after.commit_seq == j.seq);
    assert(after.synced_batches == before.synced_batches + 1);
    assert(after.idle_published_batches == before.idle_published_batches + (mode == DIRECT));
    assert(read_id(s, id, NULL) == value);
}

enum { LARGE = 65536 };
static void *stalled_put(void *arg) {
    job *j = arg;
    unsigned char bytes[LARGE] = {1};
    copy_id = 1;
    j->rc = rs_put(j->b, j->seq, bytes, sizeof bytes);
    return NULL;
}

static void failure(rs_store *s, uint64_t id) {
    job copy = {.seq = id};
    assert(!rs_begin(s, &copy.b));
    job jobs[2] = {0};
    for (int i = 0; i < 2; i++)
        assert(!rs_begin(s, &jobs[i].b));
    rs_batch *guard = freeze(s);
    for (int i = 0; i < 2; i++) {
        assert(!rs_put(jobs[i].b, id, &id, sizeof id));
        submit(s, jobs + i, 3 + 2 * i);
    }
    uint64_t old = read_id(s, id, NULL);
    pause_sync = fail_sync = true;
    hold = false;
    while (!at_sync)
        tick();
    assert(read_id(s, id, NULL) == old);
    /* A full ring with an unfinished head cannot deliver any requests.
     * A sync failure must still wake Writer and settle the checkpoint. */
    copying[1] = false;
    hold_copy[1] = true;
    assert(!pthread_create(&copy.thread, NULL, stalled_put, &copy));
    while (!copying[1])
        tick();
    job blocked = {.b = guard};
    waiting = false;
    assert(!pthread_create(&blocked.thread, NULL, commit, &blocked));
    while (!waiting)
        tick();
    checkpoint_waiting = false;
    pthread_t t;
    assert(!pthread_create(&t, NULL, checkpoint, s));
    while (!checkpoint_waiting)
        tick();
    pause_sync = false;
    assert(!pthread_join(t, NULL));
    assert(checkpoint_result == RS_IO);
    for (int i = 0; i < 2; i++)
        done(jobs + i, RS_UNKNOWN);
    size_t n = 0;
    assert(rs_get(s, id, NULL, &n, NULL) == RS_IO);
    rs_stats st;
    assert(rs_status(s, &st) == RS_IO && st.queued_requests == 1 && st.open_batches == 2);
    hold_copy[1] = false;
    done(&copy, RS_OK); /* Put only confirms the copy. */
    done(&blocked, RS_IO);
    assert(rs_batch_wait(copy.b) == RS_IO);
    assert(rs_abort(copy.b) == RS_IO);
    assert(rs_status(s, &st) == RS_IO && !st.open_batches && !st.queued_requests);
    assert(rs_close(s) == RS_IO);
}
typedef struct {
    rs_store *s;
    rs_batch *batch;
    rs_result result;
} starter;
static atomic_bool start_together;
static atomic_uint started_batches;
static void *checkout(void *arg) {
    starter *c = arg;
    while (!start_together)
        tick();
    c->result = rs_begin(c->s, &c->batch);
    started_batches++;
    return NULL;
}
static void parallel_begin(rs_store *s) {
    enum { N = 8 };
    pthread_t threads[N];
    starter clients[N];
    start_together = false;
    for (unsigned i = 0; i < N; i++) {
        clients[i].s = s;
        assert(!pthread_create(threads + i, NULL, checkout, clients + i));
    }
    start_together = true;
    while (stats(s).open_batches < N)
        tick();
    for (unsigned i = 0; i < N; i++) {
        assert(!pthread_join(threads[i], NULL));
        assert(!clients[i].result);
        for (unsigned j = 0; j < i; j++) {
            assert(clients[i].batch != clients[j].batch);
            assert(rs_batch_id(clients[i].batch) != rs_batch_id(clients[j].batch));
        }
    }
    assert(stats(s).open_batches == N && rs_close(s) == RS_BUSY);
    for (unsigned i = 0; i < N; i++)
        assert(!rs_abort(clients[i].batch));
    assert(!stats(s).open_batches);
}

/* While the Writer is in RESERVE fsync, state is locked. All other
 * callers must still reach the FIFO, without obtaining a speculative ID. */
enum { WINDOW_CALLERS = 8 };
static void contend_window(rs_store *s, rs_batch **out, bool fail) {
    starter clients[WINDOW_CALLERS];
    pthread_t threads[WINDOW_CALLERS];
    start_together = false;
    started_batches = 0;
    pause_sync = true;
    fail_sync = fail;
    unsigned before = syncs;
    for (unsigned i = 0; i < WINDOW_CALLERS; i++) {
        clients[i].s = s;
        assert(!pthread_create(&threads[i], NULL, checkout, clients + i));
    }
    start_together = true;
    while (!at_sync)
        tick();
    for (;;) {
        pthread_mutex_lock(&s->control);
        size_t queued = s->writer.queued;
        pthread_mutex_unlock(&s->control);
        if (queued == WINDOW_CALLERS)
            break;
        tick();
    }
    assert(!started_batches);
    pause_sync = false;
    for (unsigned i = 0; i < WINDOW_CALLERS; i++) {
        assert(!pthread_join(threads[i], NULL));
        assert(clients[i].result == (fail ? RS_IO : RS_OK));
        out[i] = clients[i].batch;
        if (fail)
            assert(!out[i]);
        else {
            assert(out[i]);
            for (unsigned j = 0; j < i; j++)
                assert(rs_batch_id(out[i]) != rs_batch_id(out[j]));
        }
    }
    assert(syncs == before + 1);
}

/* Reopen skips the entire old BID window. Force a reservation, exercise
 * checkout, then fail the first sync of the next window. */
static void begin_window(const char *path, rs_options *o) {
    rs_store *s;
    assert(!rs_open_ex(path, o, &s));
    rs_batch *b[RIDSTORE_MAX_BATCHES];
    syncs = 0;
    contend_window(s, b, false);
    for (unsigned i = WINDOW_CALLERS; i < RIDSTORE_MAX_BATCHES; i++)
        assert(!rs_begin(s, b + i));
    assert(stats(s).open_batches == RIDSTORE_MAX_BATCHES && syncs == 1);
    rs_batch *extra = b[0];
    assert(rs_begin(s, &extra) == RS_BUSY && !extra);
    for (unsigned i = 0; i < RIDSTORE_MAX_BATCHES; i++)
        assert(!rs_abort(b[i]));
    assert(!stats(s).open_batches);
    drains = 0;
    for (unsigned i = RIDSTORE_MAX_BATCHES; i < BID_WINDOW; i++) {
        assert(!rs_begin(s, &extra));
        assert(!rs_abort(extra));
    }
    /* Only Abort enters the FIFO while the reservation lasts. */
    assert(drains == BID_WINDOW - RIDSTORE_MAX_BATCHES && syncs == 1);
    contend_window(s, b, true);
    assert(syncs == 2 && !fail_sync);
    assert(rs_begin(s, &extra) == RS_IO && !extra);
    assert(rs_close(s) == RS_IO);
}

/* Simulate an old reservation near the integer limit. This is the last
 * use of this test store, since its durable ID space will be exhausted. */
static void last_window(const char *path, rs_options *o) {
    rs_store *s;
    assert(!rs_open_ex(path, o, &s));
    pthread_rwlock_wrlock(&s->lock);
    pthread_mutex_lock(&s->batches.mutex);
    s->ids.bid = s->ids.bid_high = UINT64_MAX - 2;
    pthread_mutex_unlock(&s->batches.mutex);
    pthread_rwlock_unlock(&s->lock);
    rs_batch *a, *b, *extra;
    assert(!rs_begin(s, &a) && rs_batch_id(a) == UINT64_MAX - 1);
    /* The empty pool needs an allocation. A failed checkout must not
     * consume the last ID or register a phantom handle. */
    size_t limit = s->budget.limit;
    s->budget.limit = 0;
    assert(rs_begin(s, &b) == RS_NOMEM && !b);
    s->budget.limit = limit;
    assert(stats(s).open_batches == 1);
    assert(!rs_begin(s, &b) && rs_batch_id(b) == UINT64_MAX);
    assert(rs_begin(s, &extra) == RS_LIMIT && !extra);
    assert(!rs_abort(a) && !rs_abort(b));
    assert(!rs_close(s));
    assert(!rs_open_ex(path, o, &s));
    assert(rs_begin(s, &extra) == RS_LIMIT && !extra);
    assert(!rs_close(s));
}

/* Steal the observed return list before the Writer publishes a new head.
 * The Writer must retry without linking a handle already checked out. */
static void return_race(const char *path, rs_options o) {
    rs_store *s;
    assert(!rs_open_ex(path, &o, &s));
    s->batches.checkouts = s->batches.returns = SIZE_MAX - 1;
    rs_batch *a, *b, *first, *second, *third;
    assert(!rs_begin(s, &a) && !rs_begin(s, &b));
    assert(stats(s).open_batches == 2);
    uint64_t aid = rs_batch_id(a), bid = rs_batch_id(b);
    assert(!rs_abort(a));
    rs_commit_group *g;
    assert(!rs_commit_group_create(s, 1, &g));
    pause_return = true;
    assert(!rs_commit_async(b, g));
    while (!return_loaded)
        tick();
    assert(!rs_begin(s, &first) && first == a);
    uint64_t first_id = rs_batch_id(first);
    assert(!pthread_mutex_lock(&s->batches.mutex));
    pause_return = false;
    while (!return_done)
        tick();
    assert(!pthread_mutex_unlock(&s->batches.mutex));
    return_loaded = false;
    assert(!rs_begin(s, &second) && second == b);
    assert(!rs_begin(s, &third) && third != first && third != second);
    assert(rs_batch_id(first) == first_id && first_id > bid);
    rs_commit_result result;
    size_t n;
    assert(!rs_commit_wait(g, &result, 1, &n) && n == 1);
    assert(result.batch_id == bid && result.result == RS_INVALID);
    assert(!rs_commit_group_destroy(g));
    rs_batch_info info;
    assert(!rs_batch_status(s, aid, &info) && info.state == RS_BATCH_ABORTED);
    assert(!rs_batch_status(s, bid, &info) && info.state == RS_BATCH_ABORTED);
    assert(!rs_batch_status(s, first_id, &info) && info.state == RS_BATCH_OPEN);
    assert(stats(s).open_batches == 3 && rs_close(s) == RS_BUSY);
    assert(!rs_abort(third) && !rs_abort(first) && !rs_abort(second));
    assert(!stats(s).open_batches && !rs_close(s));
}

static void independent_begin(rs_store *s) {
    rs_batch *guard = freeze(s);
    rs_batch *b;
    /* The Writer is paused before taking state. Block both old checkout
     * locks and keep the earlier Put in flight. */
    assert(!pthread_rwlock_wrlock(&s->lock));
    assert(!pthread_mutex_lock(&s->control));
    assert(!rs_begin(s, &b));
    assert(s->writer.queued == 1);
    pthread_mutex_unlock(&s->control);
    pthread_rwlock_unlock(&s->lock);
    uint64_t id = rs_batch_id(b);
    rs_batch_info info;
    assert(id > rs_batch_id(guard));
    assert(!rs_batch_status(s, id, &info) && info.state == RS_BATCH_OPEN);
    assert(stats(s).open_batches == 2);
    assert(!rs_put(b, UINT64_MAX, NULL, 0));
    assert(stats(s).queued_requests == 2);
    hold = false;
    assert(rs_batch_wait(b) == RS_NOT_FOUND);
    assert(!rs_abort(b));
    assert(!rs_batch_status(s, id, &info) && info.state == RS_BATCH_ABORTED);
    assert(!rs_abort(guard));
    assert(stats(s).open_batches == 0);
}
typedef struct {
    rs_store *s;
    unsigned id;
    pthread_t thread;
} copy_job;

static void send_large(rs_store *s, unsigned id) {
    unsigned char *data = malloc(LARGE);
    assert(data);
    memset(data, id, LARGE);
    assert(!rsi_channel_send(s, (request){.op = WRITE, .id = id, .len = LARGE}, data));
    memset(data, 0, LARGE);
    free(data);
}

static void *copy_producer(void *arg) {
    copy_job *j = arg;
    copy_id = j->id;
    send_large(j->s, j->id);
    return NULL;
}

static void start_copy(rs_store *s, copy_job *j, unsigned id) {
    j->s = s;
    j->id = id;
    copying[id] = false;
    hold_copy[id] = true;
    assert(!pthread_create(&j->thread, NULL, copy_producer, j));
    while (!copying[id])
        tick();
}

static void finish_copy(copy_job *j) {
    hold_copy[j->id] = false;
    assert(!pthread_join(j->thread, NULL));
}

static void check_large(channel_view *v, unsigned id) {
    const request *q = rsi_channel_next(v);
    assert(q && q->id == id && q->len == LARGE);
    const unsigned char *bytes = (const unsigned char *)(q + 1);
    assert(q->op == WRITE_CRC && q->payload_crc == rsi_crc(bytes, LARGE));
    for (unsigned i = 0; i < LARGE; i++)
        assert(bytes[i] == id);
}

/* Physical slots end up as [7,8,9,4,5,6]. Freeze 5 and 6 before
 * wrap, and either 7 or 8 after it. A slow producer cannot expose a
 * hole, pin the control mutex, or prevent a sync completion. */
static void parallel_copy(rs_store *s, unsigned last) {
    const size_t slot = (size_t)rsi_request_bytes(LARGE);
    s->options.queue_bytes = 6 * slot + 3;
    assert(!rsi_channel_init(s));
    channel_view v = {0};
    for (unsigned i = 1; i <= 3; i++)
        send_large(s, i);
    assert(rsi_channel_advance(s, &v, NULL));
    send_large(s, 4);
    for (unsigned i = 1; i <= 3; i++)
        check_large(&v, i);
    rsi_channel_release(s, &v);

    copy_job a, b, c;
    start_copy(s, &a, 5);
    start_copy(s, &b, 6);
    if (last == 8)
        send_large(s, 7);
    start_copy(s, &c, last);
    for (unsigned i = last + 1; i <= 9; i++)
        send_large(s, i);
    assert(s->writer.queued_bytes == 6 * slot && s->writer.queued == 6);
    finish_copy(&b);
    assert(rsi_channel_advance(s, &v, NULL));
    check_large(&v, 4);
    assert(!rsi_channel_next(&v));
    s->flusher.completion = true;
    assert(rsi_channel_advance(s, &v, NULL));
    assert(!v.available && v.completion && s->writer.queued_bytes == 5 * slot);

    finish_copy(&a);
    assert(rsi_channel_advance(s, &v, NULL));
    for (unsigned i = 5; i < last; i++)
        check_large(&v, i);
    assert(!rsi_channel_next(&v));
    finish_copy(&c);
    assert(rsi_channel_advance(s, &v, NULL));
    for (unsigned i = last; i <= 9; i++)
        check_large(&v, i);
    assert(!rsi_channel_next(&v));
    rsi_channel_release(s, &v);
    assert(!s->writer.queued && !s->writer.queued_bytes);
    assert(!s->writer.first_copy && !s->writer.last_copy);
    rsi_channel_destroy(s);
}

/* A producer blocked on a full queue must be able to overwrite the first
 * slots while the Writer is still paused with four unread requests. */
static void *seventh_put(void *arg) {
    job *j = arg;
    uint8_t value[LARGE];
    memset(value, 7, sizeof value);
    waiting_store = rsi_batch_store(j->b);
    j->rc = rs_put(j->b, j->seq, value, sizeof value);
    return NULL;
}

static void early_reuse(const char *path, rs_options o) {
    const size_t slot = (size_t)rsi_request_bytes(LARGE);
    o.queue_bytes = sizeof(request) + 6 * slot;
    rs_store *s;
    assert(!rs_open_ex(path, &o, &s));
    job j = {0};
    uint64_t first;
    assert(!rs_begin(s, &j.b));
    assert(!rs_allocate_range(j.b, 7, &first));
    rs_batch *guard = freeze(s);
    uint8_t value[LARGE];
    for (unsigned i = 0; i < 6; i++) {
        memset(value, i + 1, sizeof value);
        assert(!rs_put(j.b, first + i, value, sizeof value));
    }
    j.seq = first + 6;
    waiting = reclaimed = false;
    pause_reclaim = true;
    assert(!pthread_create(&j.thread, NULL, seventh_put, &j));
    while (!waiting)
        tick();
    hold = false;
    while (!reclaimed)
        tick();
    done(&j, RS_OK);
    pthread_mutex_lock(&s->control);
    assert(s->writer.queued == 5 && s->writer.queued_bytes == 5 * slot);
    assert(s->writer.wrap && s->writer.tail == slot);
    pthread_mutex_unlock(&s->control);
    pause_reclaim = false;
    assert(!rs_commit(j.b, NULL));
    assert(!rs_abort(guard));
    assert(!rs_close(s));
    assert(!rs_open_ex(path, &o, &s));
    for (unsigned i = 0; i < 7; i++) {
        size_t n = sizeof value;
        assert(!rs_get(s, first + i, value, &n, NULL) && n == LARGE);
        for (size_t k = 0; k < n; k++)
            assert(value[k] == i + 1);
    }
    assert(!rs_close(s));
}

/* Start with [7,8,9,4,5,6]. Retire before the wrap, then exactly at
 * it or just beyond it. Refill the returned slots and force a second
 * wrap before the original view ends. Replies belong to the whole view. */
static void retire_wrapped(rs_store *s, bool cross) {
    const size_t slot = (size_t)rsi_request_bytes(LARGE);
    s->options.queue_bytes = 6 * slot + 3;
    assert(!rsi_channel_init(s));
    channel_view v = {0};
    for (unsigned i = 1; i <= 3; i++)
        send_large(s, i);
    assert(rsi_channel_advance(s, &v, NULL));
    for (unsigned i = 4; i <= 6; i++)
        send_large(s, i);
    for (unsigned i = 1; i <= 3; i++)
        check_large(&v, i);
    rsi_channel_release(s, &v);
    for (unsigned i = 7; i <= 9; i++)
        send_large(s, i);
    assert(rsi_channel_advance(s, &v, NULL));
    reply_gate latch = REPLY_GATE_INIT;
    reply ack = {.gate = &latch};
    v.acks = &ack;
    check_large(&v, 4);
    rsi_channel_reclaim(s, &v);
    assert(v.wrap && !latch.completed);
    send_large(s, 10);
    check_large(&v, 5);
    check_large(&v, 6);
    if (cross)
        check_large(&v, 7);
    rsi_channel_reclaim(s, &v);
    assert(!v.wrap && v.cursor == (cross ? slot : 0) && !latch.completed);
    send_large(s, 11);
    send_large(s, 12);
    if (!cross) {
        check_large(&v, 7);
        rsi_channel_reclaim(s, &v);
    }
    send_large(s, 13);
    assert(s->writer.wrap && !latch.completed);
    check_large(&v, 8);
    check_large(&v, 9);
    assert(!rsi_channel_next(&v));
    assert(rsi_channel_advance(s, &v, NULL));
    assert(latch.completed && !v.acks && !pthread_cond_destroy(&latch.ready));
    assert(!pthread_mutex_destroy(&latch.mutex));
    for (unsigned i = 10; i <= 13; i++)
        check_large(&v, i);
    rsi_channel_release(s, &v);
    assert(!s->writer.queued && !s->writer.queued_bytes);
    rsi_channel_destroy(s);
}

/* Force notification before either caller starts waiting. The notifier
 * keeps control while each caller returns and destroys its stack reply,
 * including the head of the chain before notification of its successor. */
static void *early_reply_caller(void *arg) {
    uint64_t value;
    assert(!rsi_channel_call(arg, (request){.op = SUBMIT}, NULL, NULL, &value));
    assert(value == returned + 1);
    returned++;
    return NULL;
}

static void early_replies(rs_store *s) {
    test_replies = true;
    pthread_t callers[2];
    for (unsigned i = 0; i < 2; i++) {
        assert(!pthread_create(&callers[i], NULL, early_reply_caller, s));
        while (before_wait < i + 1)
            tick();
    }
    channel_view view = {0};
    assert(rsi_channel_advance(s, &view, NULL));
    reply *first = rsi_channel_next(&view)->ack;
    reply *second = rsi_channel_next(&view)->ack;
    first->value = 1;
    second->value = 2;
    first->next = second;
    view.acks = first;
    assert(!rsi_channel_next(&view));
    rsi_channel_release(s, &view);
    for (unsigned i = 0; i < 2; i++)
        assert(!pthread_join(callers[i], NULL));
    assert(returned == 2 && !s->writer.queued);
    test_replies = false;
}

/* Drive the single consumer manually. Hold a view while producers append
 * to force wrap and exact fits without depending on thread scheduling. */
static void *wait_three(void *arg) {
    rsi_channel_wait(arg, 3);
    return NULL;
}

static void grouped_replies(void) {
    reply_gate latch = {.mutex = PTHREAD_MUTEX_INITIALIZER, .ready = PTHREAD_COND_INITIALIZER};
    reply a = {.gate = &latch}, b = {.gate = &latch}, c = {.gate = &latch, .next = &b};
    signals = 0;
    rsi_channel_notify(&a);
    rsi_channel_notify(&c);
    rsi_channel_wait(&latch, 3);
    assert(!signals && !latch.completed && !latch.target);

    rsi_channel_notify(&a);
    pthread_t thread;
    assert(!pthread_create(&thread, NULL, wait_three, &latch));
    for (;;) {
        pthread_mutex_lock(&latch.mutex);
        bool armed = latch.target == 3;
        pthread_mutex_unlock(&latch.mutex);
        if (armed)
            break;
        tick();
    }
    rsi_channel_notify(&b);
    assert(!signals);
    c.next = NULL;
    rsi_channel_notify(&c);
    assert(!pthread_join(thread, NULL));
    assert(signals == 1 && !latch.completed && !latch.target);
    assert(!pthread_cond_destroy(&latch.ready));
    assert(!pthread_mutex_destroy(&latch.mutex));
}

static void *vector_producer(void *arg) {
    uint8_t bytes[LARGE];
    memset(bytes, 9, sizeof bytes);
    rs_put_item items[] = {{8, NULL, 0}, {9, bytes, sizeof bytes}};
    copy_id = 9;
    assert(!rsi_channel_putv(arg, NULL, items, 2));
    memset(bytes, 0, sizeof bytes);
    return NULL;
}

static void *full_vector(void *arg) {
    rs_put_item items[] = {{2, "b", 1}, {3, "c", 1}, {4, "d", 1}, {5, "e", 1}};
    assert(!rsi_channel_putv(arg, NULL, items, 4));
    return NULL;
}

static void vector_ring(rs_store *s) {
    size_t slot = (size_t)rsi_request_bytes(1);
    s->options.queue_bytes = 4 * slot + 3;
    assert(!rsi_channel_init(s));
    rs_put_item items[] = {{1, "a", 1}, {2, "b", 1}, {3, "c", 1}, {4, "d", 1}, {5, "e", 1}};
    assert(rsi_channel_putv(s, NULL, items, 5) == RS_LIMIT);
    assert(!s->writer.queued && !s->writer.queued_bytes);
    channel_view v = {0};
    assert(!rsi_channel_putv(s, NULL, items, 2));
    assert(rsi_channel_advance(s, &v, NULL));
    assert(!rsi_channel_send(s, (request){.op = WRITE, .id = 3, .len = 1}, "c"));
    assert(rsi_channel_next(&v)->id == 1 && rsi_channel_next(&v)->id == 2);
    rsi_channel_release(s, &v);
    /* Only one slot fits in the tail. Wrap the entire pair. */
    assert(!rsi_channel_putv(s, NULL, items + 3, 2));
    assert(s->writer.wrap == 3 * slot && s->writer.tail == 2 * slot);
    assert(rsi_channel_advance(s, &v, NULL));
    for (unsigned i = 3; i <= 5; i++) {
        const request *q = rsi_channel_next(&v);
        assert(q && q->id == i && *(const char *)(q + 1) == (char)('a' + i - 1));
    }
    assert(!rsi_channel_next(&v));
    rsi_channel_release(s, &v);
    rsi_channel_destroy(s);

    /* A blocked reservation cannot consume the three free slots. */
    s->options.queue_bytes = 4 * slot;
    assert(!rsi_channel_init(s));
    assert(!rsi_channel_send(s, (request){.op = WRITE, .id = 1, .len = 1}, "a"));
    assert(rsi_channel_advance(s, &v, NULL));
    assert(rsi_channel_next(&v)->id == 1);
    pthread_t blocked;
    waiting = false;
    assert(!pthread_create(&blocked, NULL, full_vector, s));
    while (!waiting)
        tick();
    pthread_mutex_lock(&s->control);
    assert(s->writer.queued == 1 && s->writer.queued_bytes == slot);
    pthread_mutex_unlock(&s->control);
    rsi_channel_release(s, &v);
    assert(!pthread_join(blocked, NULL));
    assert(s->writer.queued == 4 && s->writer.queued_bytes == 4 * slot);
    assert(rsi_channel_advance(s, &v, NULL));
    for (unsigned i = 2; i <= 5; i++)
        assert(rsi_channel_next(&v)->id == i);
    rsi_channel_release(s, &v);
    rsi_channel_destroy(s);

    /* The first item is ready, the second is copying, a later producer
     * has finished. None of the three may pass the reservation marker. */
    s->options.queue_bytes = sizeof(request) + (size_t)rsi_request_bytes(LARGE) + slot;
    assert(!rsi_channel_init(s));
    copying[9] = false;
    hold_copy[9] = true;
    pthread_t t;
    assert(!pthread_create(&t, NULL, vector_producer, s));
    while (!copying[9])
        tick();
    assert(!rsi_channel_send(s, (request){.op = WRITE, .id = 10, .len = 1}, "z"));
    assert(s->writer.queued == 3 && s->writer.queued_bytes == s->options.queue_bytes);
    s->flusher.completion = true;
    assert(rsi_channel_advance(s, &v, NULL) && v.completion && !v.available);
    hold_copy[9] = false;
    assert(!pthread_join(t, NULL));
    assert(rsi_channel_advance(s, &v, NULL));
    const request *q = rsi_channel_next(&v);
    assert(q && q->id == 8 && !q->len);
    check_large(&v, 9);
    assert(rsi_channel_next(&v)->id == 10 && !rsi_channel_next(&v));
    rsi_channel_release(s, &v);
    rsi_channel_destroy(s);
}

static uint64_t vector_batch(rs_store *s) {
    rs_batch *b;
    uint64_t id, first = 7, last = 9;
    assert(!rs_begin(s, &b));
    assert(!rs_allocate_range(b, 2, &id));
    rs_batch *guard = freeze(s);
    rs_stats before = stats(s);
    rs_put_item items[] = {{id, &first, sizeof first}, {id + 1, NULL, 0}, {id, &last, sizeof last}};
    assert(rs_putv(b, NULL, 1) == RS_INVALID && rs_putv(b, items, 0) == RS_INVALID);
    assert(rs_putv(b, items, SIZE_MAX) == RS_LIMIT);
    items[2].id = 0;
    assert(rs_putv(b, items, 3) == RS_INVALID);
    items[2].id = id;
    items[2].len = SIZE_MAX;
    assert(rs_putv(b, items, 3) == RS_LIMIT);
    items[2].len = sizeof last;
    items[1].len = 1;
    assert(rs_putv(b, items, 3) == RS_INVALID);
    assert(stats(s).queued_requests == before.queued_requests);
    items[1].len = 0;
    assert(!rs_putv(b, items, 3));
    first = last = 0;
    memset(items, 0, sizeof items);
    rs_stats after = stats(s);
    assert(after.queued_requests == before.queued_requests + 3);
    assert(after.queued_bytes == before.queued_bytes + 2 * rsi_request_bytes(8) + sizeof(request));
    hold = false;
    assert(!rs_abort(guard));
    assert(!rs_commit(b, NULL));
    size_t n = 0;
    assert(!rs_get(s, id + 1, NULL, &n, NULL) && n == 0);
    assert(read_id(s, id, NULL) == 9);
    assert(!rs_begin(s, &b));
    rs_put_item bad[] = {{id, &first, sizeof first}, {UINT64_MAX, NULL, 0}};
    assert(!rs_putv(b, bad, 2));
    assert(rs_batch_wait(b) == RS_NOT_FOUND && rs_commit(b, NULL) == RS_NOT_FOUND);
    assert(read_id(s, id, NULL) == 9);
    return id;
}

static void ring_test(void) {
    rs_store s = {0};
    s.budget.limit = 32u << 20;
    s.format.max_value = 1u << 20;
    assert(!pthread_mutex_init(&s.control, NULL));
    assert(!pthread_cond_init(&s.writer.ready, NULL));
    assert(!pthread_cond_init(&s.writer.space, NULL));
    retire_wrapped(&s, false);
    retire_wrapped(&s, true);
    parallel_copy(&s, 7);
    parallel_copy(&s, 8);
    vector_ring(&s);
    const size_t slot = (size_t)rsi_request_bytes(1);
    s.options.queue_bytes = slot * 4 + 3;
    assert(!rsi_channel_init(&s));
    early_replies(&s);
    /* A completion alone must make progress. A second completion racing
     * a queued request must survive retirement of the first view. */
    channel_view v = {0};
    s.flusher.durable = 10;
    s.flusher.completion = true;
    assert(rsi_channel_advance(&s, &v, NULL));
    assert(!v.available && v.completion && v.result.durable == 10 && !s.flusher.completion);
    reply_gate latch = REPLY_GATE_INIT;
    reply ack = {.gate = &latch};
    v.acks = &ack;
    s.flusher.durable = 20;
    s.flusher.completion = true;
    for (unsigned i = 1; i <= 3; i++)
        assert(!rsi_channel_send(&s, (request){.id = i, .op = WRITE, .len = 1}, "x"));
    assert(rsi_channel_advance(&s, &v, NULL));
    assert(latch.completed && !v.acks && v.completion && v.result.durable == 20);
    assert(!pthread_cond_destroy(&latch.ready));
    assert(!pthread_mutex_destroy(&latch.mutex));
    assert(!rsi_channel_send(&s, (request){.id = 4, .op = WRITE, .len = 1}, "y"));
    assert(s.writer.queued_bytes == slot * 4);
    for (unsigned i = 1; i <= 3; i++) {
        const request *q = rsi_channel_next(&v);
        assert(q && q->id == i && *(const char *)(q + 1) == 'x');
    }
    assert(!rsi_channel_next(&v));
    assert(rsi_channel_advance(&s, &v, NULL));
    assert(!v.completion && !v.acks);
    for (unsigned i = 5; i <= 7; i++)
        assert(!rsi_channel_send(&s, (request){.id = i, .op = WRITE, .len = 1}, "z"));
    const request *q = rsi_channel_next(&v);
    assert(q && q->id == 4 && *(const char *)(q + 1) == 'y' && !rsi_channel_next(&v));
    assert(rsi_channel_advance(&s, &v, NULL));
    for (unsigned i = 5; i <= 7; i++) {
        q = rsi_channel_next(&v);
        assert(q && q->id == i && *(const char *)(q + 1) == 'z');
    }
    rsi_channel_release(&s, &v);
    assert(!s.writer.queued && !s.writer.queued_bytes);
    /* Wrap before take. Both sides belong to this drain, while an
     * append to the second range during processing belongs to the next. */
    for (unsigned i = 1; i <= 3; i++)
        assert(!rsi_channel_send(&s, (request){.op = WRITE, .id = i, .len = 1}, "a"));
    assert(rsi_channel_advance(&s, &v, NULL));
    assert(!rsi_channel_send(&s, (request){.op = WRITE, .id = 4, .len = 1}, "b"));
    while (rsi_channel_next(&v)) {
    }
    rsi_channel_release(&s, &v);
    assert(!rsi_channel_send(&s, (request){.op = WRITE, .id = 5, .len = 1}, "c"));
    assert(rsi_channel_advance(&s, &v, NULL));
    assert(!rsi_channel_send(&s, (request){.op = WRITE, .id = 6, .len = 1}, "d"));
    for (unsigned i = 4; i <= 5; i++) {
        q = rsi_channel_next(&v);
        assert(q && q->id == i);
    }
    assert(!rsi_channel_next(&v));
    rsi_channel_release(&s, &v);
    assert(s.writer.queued == 1 && s.writer.queued_bytes == slot);
    assert(rsi_channel_advance(&s, &v, NULL));
    q = rsi_channel_next(&v);
    assert(q && q->id == 6 && !rsi_channel_next(&v));
    rsi_channel_release(&s, &v);
    rsi_channel_destroy(&s);

    s.options.queue_bytes = 16u << 20;
    assert(!rsi_channel_init(&s));
    /* Fill the configured pool with 64-byte values. No request-count cap. */
    const size_t size = (size_t)rsi_request_bytes(64);
    const size_t count = s.options.queue_bytes / size;
    char value[64] = {0};
    for (size_t i = 0; i < count; i++) {
        memcpy(value, &i, sizeof i);
        assert(!rsi_channel_send(&s, (request){.id = i, .op = WRITE, .len = 64}, value));
    }
    assert(s.writer.queued == count && s.writer.queued_bytes == count * size);
    assert(rsi_channel_advance(&s, &v, NULL));
    for (size_t i = 0; i < count; i++) {
        q = rsi_channel_next(&v);
        assert(q && q->id == i && !memcmp(q + 1, &i, sizeof i));
    }
    assert(!rsi_channel_next(&v) && v.count == count);
    rsi_channel_release(&s, &v);
    assert(!s.writer.queued_bytes);
    static uint8_t big[1u << 20];
    const uint64_t old = UINT64_C(0x12345678abcdef01);
    relocation_input move = {old, big, LARGE};
    assert(rsi_channel_send(&s, (request){.op = MOVE, .move = &move}, NULL) == RS_INVALID);
    assert(!rsi_channel_send(&s, (request){.op = MOVE, .ack = &ack, .move = &move}, NULL));
    assert(!rsi_channel_send(&s, (request){.op = WRITE, .len = LARGE - 1}, big));
    assert(rsi_channel_advance(&s, &v, NULL));
    q = rsi_channel_next(&v);
    assert(q && q->op == MOVE && !q->len && q->move == &move && q->move->expected == old);
    q = rsi_channel_next(&v);
    assert(q && q->op == WRITE && q->len == LARGE - 1);
    assert(!rsi_channel_next(&v));
    rsi_channel_release(&s, &v);
    assert(!rsi_channel_send(&s, (request){.op = DELETE_ID, .id = 1}, NULL));
    assert(!rsi_channel_send(&s, (request){.op = WRITE, .len = sizeof big}, big));
    assert(!rsi_channel_send(&s, (request){.op = EXPECT}, NULL));
    assert(s.writer.queued_bytes == sizeof big + 3 * sizeof(request));
    assert(rsi_channel_advance(&s, &v, NULL));
    for (unsigned i = 0; i < 3; i++) {
        q = rsi_channel_next(&v);
        assert(q && q->op == (i == 0 ? DELETE_ID : i == 1 ? WRITE_CRC : EXPECT));
    }
    assert(!rsi_channel_next(&v));
    rsi_channel_release(&s, &v);
    rsi_channel_destroy(&s);
    assert(!atomic_load(&s.budget.bytes));
    pthread_cond_destroy(&s.writer.space);
    pthread_cond_destroy(&s.writer.ready);
    pthread_mutex_destroy(&s.control);
}

static void combined_commits(rs_store *s) {
    rs_batch *b;
    rs_commit_group *g;
    rs_commit_result results[5];
    uint64_t first;
    assert(!rs_commit_group_create(s, 5, &g));
    assert(!rs_begin(s, &b));
    assert(!rs_allocate_range(b, 3, &first));
    assert(!rs_put(b, first, &first, sizeof first));
    assert(rs_put_commit_async(b, 0, NULL, 0, g) == RS_INVALID);
    assert(rs_put_commit_async(b, first, NULL, 1, g) == RS_INVALID);
    unsigned char bytes[LARGE];
    memset(bytes, 42, sizeof bytes);
    assert(rs_put_commit_async(b, first, bytes, LARGE + 1, g) == RS_LIMIT);

    rs_batch *guard = freeze(s);
    rs_stats before = stats(s);
    uint64_t bid = rs_batch_id(b);
    assert(!rs_put_commit_async(b, first + 1, bytes, LARGE, g));
    memset(bytes, 0, sizeof bytes);
    rs_stats after = stats(s);
    assert(after.queued_requests == before.queued_requests + 1);
    assert(after.queued_bytes == before.queued_bytes + rsi_request_bytes(LARGE));

    /* A zero-length final Put is distinct from a plain Submit. */
    assert(!rs_begin(s, &b));
    assert(!rs_put_commit_async(b, first + 2, NULL, 0, g));
    assert(!rs_begin(s, &b));
    assert(!rs_expect(b, first, NULL));
    assert(!rs_put_commit_async(b, first, NULL, 0, g));
    assert(!rs_begin(s, &b));
    assert(!rs_delete(b, first));
    assert(!rs_put_commit_async(b, UINT64_MAX, NULL, 0, g));
    assert(!rs_begin(s, &b));
    assert(!rs_delete(b, UINT64_MAX));
    assert(!rs_put_commit_async(b, first, NULL, 0, g));
    assert(rs_put_commit_async(guard, first, NULL, 0, g) == RS_BUSY);
    hold = false;
    assert(!rs_abort(guard));

    size_t n;
    assert(!rs_commit_wait(g, results, 5, &n) && n == 5);
    assert(results[0].batch_id == bid);
    rs_result expected[] = {RS_OK, RS_OK, RS_CONFLICT, RS_NOT_FOUND, RS_NOT_FOUND};
    for (size_t i = 0; i < n; i++) {
        assert(results[i].result == expected[i]);
        assert(results[i].commit_seq == (i < 2 ? before.commit_seq + i + 1 : 0));
    }
    assert(read_id(s, first, NULL) == first);
    n = sizeof bytes;
    assert(!rs_get(s, first + 1, bytes, &n, NULL) && n == LARGE);
    for (size_t i = 0; i < n; i++)
        assert(bytes[i] == 42);
    n = 0;
    assert(!rs_get(s, first + 2, NULL, &n, NULL) && !n);
    assert(!rs_commit_group_destroy(g));
}

static void async_results(rs_store *s, uint64_t id) {
    rs_commit_group *g;
    rs_commit_result results[4];
    size_t n;
    assert(rs_commit_group_create(s, 0, &g) == RS_INVALID && !g);
    assert(rs_commit_group_create(s, SIZE_MAX, &g) == RS_LIMIT && !g);
    assert(!rs_commit_group_create(s, 4, &g));
    assert(rs_close(s) == RS_BUSY);
    assert(!rs_commit_wait(g, NULL, 0, &n) && !n);
    rs_token token;
    uint64_t old = read_id(s, id, &token), ids[4], seq = stats(s).commit_seq;
    rs_batch *guard = freeze(s);
    for (unsigned i = 0; i < 4; i++) {
        rs_batch *b;
        uint64_t v = old + i + 1;
        assert(!rs_begin(s, &b));
        ids[i] = rs_batch_id(b);
        if (i == 1)
            assert(!rs_expect(b, id, &token));
        assert(!rs_put(b, i == 2 ? UINT64_MAX : id, &v, sizeof v));
        assert(!rs_commit_async(b, g));
    }
    assert(rs_commit_async(guard, g) == RS_BUSY);
    assert(rs_commit_group_destroy(g) == RS_BUSY);
    assert(rs_commit_wait(g, results, 3, &n) == RS_SMALL && n == 4);
    assert(rs_commit_wait(g, NULL, 4, &n) == RS_INVALID);
    hold = false;
    assert(!rs_abort(guard));
    assert(!rs_commit_wait(g, results, 4, &n) && n == 4);
    rs_result expected[] = {RS_OK, RS_CONFLICT, RS_NOT_FOUND, RS_OK};
    for (size_t i = 0; i < n; i++) {
        assert(results[i].batch_id == ids[i] && results[i].result == expected[i]);
        assert(results[i].commit_seq == (expected[i] ? 0 : ++seq));
    }
    assert(read_id(s, id, NULL) == old + 4);
    /* A single wait can cover more submissions than the publication window. */
    assert(!rs_commit_group_destroy(g));
    enum { N = COMMIT_GROUP_LIMIT + 1 };
    rs_commit_result many[N];
    assert(!rs_commit_group_create(s, N, &g));
    /* Stop the first sync so no prefix can free slots. Wait for recycling
     * before opening the extra handle, even on a slow Writer. */
    full_windows = syncs = permit = 0;
    gate = true;
    for (unsigned i = 0; i < N; i++) {
        if (i == COMMIT_GROUP_LIMIT) {
            while (!syncs || stats(s).queued_bytes)
                tick();
            assert(!full_windows && !stats(s).open_batches);
            assert(stats(s).commit_seq == seq && read_id(s, id, NULL) == old + 4);
        }
        rs_batch *b;
        assert(!rs_begin(s, &b));
        assert(!rs_put(b, id, &old, sizeof old));
        assert(!rs_commit_async(b, g));
    }
    while (!full_windows)
        tick();
    gate = false;
    assert(!rs_commit_wait(g, many, N, &n) && n == N);
    assert(full_windows == 1 && read_id(s, id, NULL) == old);
    for (size_t i = 0; i < n; i++)
        assert(!many[i].result && many[i].commit_seq == ++seq);
    rs_batch *b;
    assert(!rs_begin(s, &b));
    assert(!rs_commit_async(b, g));
    assert(!rs_commit_wait(g, many, N, &n) && n == 1);
    assert(many[0].result == RS_INVALID && !many[0].commit_seq);
    assert(!rs_commit_group_destroy(g));
}

/* The second sync fails either before or after collection of the first. */
static void async_failure(const char *path, rs_options o, uint64_t id, bool combined,
                          bool delayed) {
    rs_store *s;
    assert(!rs_open_ex(path, &o, &s));
    rs_commit_group *g;
    rs_commit_result results[3];
    assert(!rs_commit_group_create(s, 3, &g));
    rs_batch *a, *b;
    assert(!rs_begin(s, &a));
    uintptr_t address = (uintptr_t)a;
    uint64_t first_id = rs_batch_id(a);
    uint64_t old = read_id(s, id, NULL), v = old + 1, seq = stats(s).commit_seq;
    syncs = writes = permit = 0;
    gate = true;
    assert(!rs_put(a, id, &v, sizeof v));
    assert(!rs_commit_async(a, g));
    /* Reuse the only handle while the first reply is still behind fsync. */
    while (!syncs || stats(s).open_batches)
        tick();
    assert(!rs_begin(s, &b) && (uintptr_t)b == address);
    uint64_t second_id = rs_batch_id(b);
    assert(second_id != first_id);
    v++;
    if (combined) {
        assert(!rs_put_commit_async(b, id, &v, sizeof v, g));
    } else {
        assert(!rs_put(b, id, &v, sizeof v));
        assert(!rs_commit_async(b, g));
    }
    while (writes < 2 || stats(s).queued_bytes)
        tick();
    assert(read_id(s, id, NULL) == old);
    if (delayed) {
        /* Keep Writer out of collect until Flusher has both outcomes.
         * A rejection chained to the uncertain tail must stay a rejection. */
        rs_batch *c;
        assert(!rs_begin(s, &c));
        assert(!rs_expect(c, id, NULL));
        assert(!rs_batch_wait(c));
        hold = true;
        uint64_t rejected = v + 1;
        assert(!rs_put_commit_async(c, id, &rejected, sizeof rejected, g));
        while (!paused)
            tick();
    }
    permit = 1;
    while (syncs < 2 || (!delayed && stats(s).commit_seq != seq + 1))
        tick();
    fail_sync = true;
    gate = false;
    if (delayed) {
        for (;;) {
            pthread_mutex_lock(&s->control);
            bool failed = s->flusher.failed;
            pthread_mutex_unlock(&s->control);
            if (failed)
                break;
            tick();
        }
        assert(stats(s).commit_seq == seq);
        hold = false;
    }
    size_t n;
    assert(!rs_commit_wait(g, results, 3, &n) && n == (delayed ? 3u : 2u));
    assert(results[0].batch_id == first_id && results[1].batch_id == second_id);
    assert(!results[0].result && results[0].commit_seq == seq + 1);
    assert(results[1].result == RS_UNKNOWN && !results[1].commit_seq);
    if (delayed)
        assert(results[2].result == RS_CONFLICT && !results[2].commit_seq);
    rs_stats after;
    assert(rs_status(s, &after) == RS_IO && after.failure == RS_IO);
    assert(after.commit_seq == seq + 1 && after.synced_batches == 1 && after.sync_groups == 1);
    assert(!after.open_batches && !after.pinned_segments);
    pthread_rwlock_rdlock(&s->lock);
    assert(!s->commits.staged && !s->segments.entries[s->segments.count - 1].pending);
    pthread_rwlock_unlock(&s->lock);
    assert(!rs_commit_group_destroy(g));
    assert(rs_close(s) == RS_IO);
    assert(!rs_open_ex(path, &o, &s));
    assert(read_id(s, id, NULL) == v);
    assert(!rs_close(s));
}

/* A failed install leaves both layers in the log. Replaying one extra
 * RID doubles the full delta table while the old allocation is live. */
static void replay_budget(const char *base, rs_options o) {
    char path[1024];
    assert(snprintf(path, sizeof path, "%s-replay", base) < (int)sizeof path);
    o.queue_bytes = 4u << 20;
    o.memory_limit = 8u << 20;
    rs_store *s;
    assert(!rs_create_ex(path, &o, &s));
    rs_batch *b;
    uint64_t first, last, seq;
    for (unsigned i = 0; i < RIDSTORE_DELTA_LIMIT; i += RIDSTORE_MAX_BATCH_MUTATIONS) {
        assert(!rs_begin(s, &b));
        assert(!rs_allocate_range(b, RIDSTORE_MAX_BATCH_MUTATIONS, &first));
        for (unsigned j = 0; j < RIDSTORE_MAX_BATCH_MUTATIONS; j++) {
            uint64_t id = first + j;
            assert(!rs_put(b, id, &id, sizeof id));
        }
        assert(!rs_commit(b, NULL));
    }
    pthread_t builder;
    frozen = false;
    stop_build = true;
    assert(!pthread_create(&builder, NULL, checkpoint, s));
    while (!frozen)
        tick();
    assert(!rs_begin(s, &b));
    assert(!rs_allocate(b, &last));
    assert(!rs_put(b, last, &last, sizeof last));
    assert(!rs_commit(b, &seq));
    rs_stats st = stats(s);
    assert(st.frozen_entries == RIDSTORE_DELTA_LIMIT && st.delta_entries == 1);
    fail_install = true;
    stop_build = false;
    assert(!pthread_join(builder, NULL) && checkpoint_result == RS_IO && !fail_install);
    assert(rs_close(s) == RS_IO);
    assert(!rs_verify(path));
    o.minimum_commit_seq = seq;
    /* A second failure during the startup checkpoint must still leave
     * the old root and both layers available for another attempt. */
    fail_install = true;
    assert(rs_open_ex(path, &o, &s) == RS_IO && !s && !fail_install);
    assert(!rs_verify(path));
    assert(!rs_open_ex(path, &o, &s));
    st = stats(s);
    assert(st.commit_seq == seq && st.covered_seq == seq && st.replayed_commits == seq);
    assert(!st.delta_entries && !st.frozen_entries && st.memory_bytes <= o.memory_limit);
    assert(count_live(s) == last && read_id(s, 1, NULL) == 1 && read_id(s, last, NULL) == last);
    assert(!rs_begin(s, &b));
    assert(!rs_put(b, 1, &last, sizeof last));
    uint64_t next;
    assert(!rs_commit(b, &next) && next == seq + 1);
    assert(!rs_close(s));
    assert(!rs_open_ex(path, &o, &s));
    assert(read_id(s, 1, NULL) == last && stats(s).commit_seq == next);
    assert(!rs_close(s));
    assert(!rs_verify(path));
}

int main(int argc, char **argv) {
    assert(argc == 2);
    alarm(30);
    grouped_replies();
    ring_test();
    rs_store *s;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.flush_ms = 60000;
    o.queue_bytes = sizeof(request) - 1;
    assert(rs_create_ex(argv[1], &o, &s) == RS_INVALID && !s);
    o.queue_bytes = 2u << 20;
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
    uint64_t created = allocated_conditions(s, id);
    conditions(s, id);
    staged_delete(s, id + 2);
    split_group(s);
    blocks(s);
    parallel_begin(s);
    independent_begin(s);
    cold_visibility(s);
    blind_writes(s);
    writer_during_build(s);
    backlog(s);
    async_results(s, id);
    combined_commits(s);
    uint64_t vector_id = vector_batch(s);
    uint64_t reverse = sorted_batch(s, 128, 0);
    uint64_t partial = sorted_batch(s, 127, 96);
    uint64_t large = sorted_batch(s, 129, 0);
    assert(!rs_close(s));
    assert(!rs_verify(argv[1]));
    assert(!rs_open_ex(argv[1], &o, &s));
    assert(read_id(s, vector_id, NULL) == 9);
    check_sorted_batch(s, reverse, 128);
    check_sorted_batch(s, partial, 127);
    check_sorted_batch(s, large, 129);
    assert(!rs_close(s));
    writer_lookup(argv[1], o, false);
    writer_lookup(argv[1], o, true);
    o.queue_bytes = (size_t)rsi_request_bytes(32);
    assert(!rs_open_ex(argv[1], &o, &s));
    assert(read_id(s, created, NULL) == created);
    size_t n = 0;
    assert(rs_get(s, created + 2, NULL, &n, NULL) == RS_NOT_FOUND);
    assert(rs_get(s, created + 3, NULL, &n, NULL) == RS_NOT_FOUND);
    byte_limit(s, id);
    assert(read_id(s, id, NULL) == id + 1);
    visibility(s, id);
    assert(!rs_close(s));
    /* A single large Put must occupy the full ring during failure. */
    o.queue_bytes = rsi_request_bytes(LARGE);
    assert(!rs_open_ex(argv[1], &o, &s));
    assert(read_id(s, id, NULL) == id + 2);
    failure(s, id);
    o.queue_bytes = 512;
    assert(!rs_verify(argv[1]));
    return_race(argv[1], o);
    begin_window(argv[1], &o);
    early_write(argv[1], o, id, false, false);
    early_write(argv[1], o, id, false, true);
    early_write(argv[1], o, id, true, false);
    early_write(argv[1], o, id, true, true);
    assert(!rs_verify(argv[1]));
    assert(!rs_open_ex(argv[1], &o, &s));
    handoff_test(s, id, DIRECT);
    handoff_test(s, id, NEW_REQUEST);
    handoff_test(s, id, READER);
    assert(!rs_close(s));
    pipeline(argv[1], o, id, false);
    pipeline(argv[1], o, id, true);
    async_failure(argv[1], o, id, false, false);
    async_failure(argv[1], o, id, true, false);
    async_failure(argv[1], o, id, false, true);
    async_failure(argv[1], o, id, true, true);
    early_reuse(argv[1], o);
    replay_budget(argv[1], o);
    last_window(argv[1], &o);
    assert(!rs_verify(argv[1]));
    puts("PASS channel (90 puts + 10 commits, 1 write, 1 sync)");
}
