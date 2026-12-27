#undef pwrite
#undef pread
#undef fsync
#include "ridstore.h"
#include "engine/channel.h"
#include "live_count.h"
#include <assert.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef NDEBUG
#error "Writer benchmark requires assertions"
#endif
#define OK(call) assert((call) == RS_OK)
static uint64_t now(clockid_t clock) {
    struct timespec t;
    assert(!clock_gettime(clock, &t));
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
#ifdef CLOCK_MONOTONIC_RAW
#define NS() now(CLOCK_MONOTONIC_RAW)
#else
#define NS() now(CLOCK_MONOTONIC)
#endif

#ifdef RS_TESTING
/* Producers keep private counters. With maintenance disabled all measured
 * Writer and Flusher may both perform syncs. Collect only after join. */
typedef struct {
    uint64_t lock, space, copy, crc, reads, copies, batch_lock, submit_lock;
} producer_stats;
static _Thread_local producer_stats *local;
static _Thread_local uint64_t started;
static struct {
    uint64_t drains, encode, append, copies, admission, write_ns, reads, writes, bytes;
    uint64_t submit, finish, notify, signals, signal_ns;
    uint64_t full_windows, full_budgets, fence_ns, return_ns;
    _Atomic uint64_t sync_ns, syncs;
} writer;
static _Atomic bool measuring;
void rs_test_point(const char *p) {
    static bool copying_put;
    static uint64_t fence_start, return_start; /* Writer only */
    /* Only the busy Writer owns these counters. The Flusher also signals
     * replies, so scope signal timing to this thread's notification loop. */
    static _Thread_local uint64_t submit, finish, notify, signal_start;
    if (!measuring)
        return;
    if (local) {
        if (!strcmp(p, "batch-lock-start"))
            started = NS();
        else if (!strcmp(p, "batch-lock-end"))
            local->batch_lock += NS() - started;
        else if (!strcmp(p, "submit-lock-start"))
            started = NS();
        else if (!strcmp(p, "submit-lock-end"))
            local->submit_lock += NS() - started;
        else if (!strcmp(p, "put-lock-start") || !strcmp(p, "queue-wait") ||
                 !strcmp(p, "enqueue-copy-start") || !strcmp(p, "enqueue-crc-start"))
            started = NS();
        else if (!strcmp(p, "put-lock-end"))
            local->lock += NS() - started;
        else if (!strcmp(p, "queue-resume"))
            local->space += NS() - started;
        else if (!strcmp(p, "enqueue-crc-end"))
            local->crc += NS() - started;
        else if (!strcmp(p, "enqueue-copy-end")) {
            local->copy += NS() - started;
            local->copies++;
        }
    } else {
        if (!strcmp(p, "batch-return-start"))
            return_start = NS();
        else if (!strcmp(p, "batch-returned"))
            writer.return_ns += NS() - return_start;
        else if (!strcmp(p, "writer-drained"))
            writer.drains++;
        else if (!strcmp(p, "put-encode-start") || !strcmp(p, "append-copy-start") ||
                 !strcmp(p, "space-start"))
            started = NS();
        else if (!strcmp(p, "put-encode-end")) {
            writer.encode += NS() - started;
            copying_put = true;
        } else if (!strcmp(p, "append-copy-end") && copying_put) {
            writer.append += NS() - started;
            copying_put = false;
            writer.copies++;
        } else if (!strcmp(p, "space-end"))
            writer.admission += NS() - started;
        else if (!strcmp(p, "commit-window-full")) {
            writer.full_windows++;
            fence_start = NS();
        } else if (!strcmp(p, "commit-budget-full")) {
            writer.full_budgets++;
            fence_start = NS();
        } else if (!strcmp(p, "group-replied")) {
            writer.fence_ns += NS() - fence_start;
        } else if (!strcmp(p, "submit-start"))
            submit = NS();
        else if (!strcmp(p, "submit-end"))
            writer.submit += NS() - submit;
        else if (!strcmp(p, "round-end-start"))
            finish = NS();
        else if (!strcmp(p, "round-end-finish") && finish) {
            writer.finish += NS() - finish;
            finish = 0;
        } else if (!strcmp(p, "busy-notify-start"))
            notify = NS();
        else if (!strcmp(p, "busy-notify-end") && notify) {
            writer.notify += NS() - notify;
            notify = 0;
        } else if (notify && !strcmp(p, "reply-signal-start"))
            signal_start = NS();
        else if (notify && !strcmp(p, "reply-signal-end")) {
            writer.signal_ns += NS() - signal_start;
            writer.signals++;
        }
    }
}
bool rs_test_fail(const char *p) {
    (void)p;
    return false;
}
ssize_t probe_read(int fd, void *p, size_t n, off_t off) {
    if (measuring) {
        if (local)
            local->reads++;
        else
            writer.reads++;
    }
    return pread(fd, p, n, off);
}
ssize_t probe_write(int fd, const void *p, size_t n, off_t off) {
    if (!measuring)
        return pwrite(fd, p, n, off);
    uint64_t start = NS();
    ssize_t rc = pwrite(fd, p, n, off);
    writer.write_ns += NS() - start;
    writer.writes++;
    if (rc > 0)
        writer.bytes += rc;
    return rc;
}
int probe_sync(int fd) {
    if (!measuring)
        return fsync(fd);
    uint64_t start = NS();
    int rc = fsync(fd);
    writer.sync_ns += NS() - start;
    writer.syncs++;
    return rc;
}
#endif

static rs_store *store;
static unsigned bytes, batch, rounds, threads, keys, depth, width;
static bool insert, mixed, combined;
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ready = PTHREAD_COND_INITIALIZER;
static unsigned waiting;
static bool go;

typedef struct {
    pthread_t thread;
    uint64_t *ids, *versions, *latency, *commit;
    unsigned char *data, *readbuf;
    rs_put_item *items;
    uint64_t begin_ns, put_ns;
#ifdef RS_TESTING
    producer_stats stats;
#endif
} worker;

static void fill(unsigned char *data, uint64_t id, uint64_t version) {
    memcpy(data, &id, 8);
    memcpy(data + 8, &version, 8);
}
static void check(worker *w, unsigned k) {
    size_t len = bytes;
    OK(rs_get(store, w->ids[k], w->readbuf, &len, NULL));
    fill(w->data, w->ids[k], w->versions[k]);
    assert(len == bytes && !memcmp(w->readbuf, w->data, len));
}
static void prepare(worker *w, unsigned seed) {
    w->ids = calloc(keys, sizeof(uint64_t));
    w->versions = calloc(keys, sizeof(uint64_t));
    size_t slots = width ? width : 1;
    w->items = calloc(slots, sizeof *w->items);
    w->data = calloc(slots, bytes);
    assert(w->items);
    w->readbuf = malloc(bytes);
    assert(w->ids && w->versions && w->data && w->readbuf);
    memset(w->data, (int)seed, bytes * slots);
    if (insert)
        return;
    rs_batch *b;
    OK(rs_begin(store, &b));
    uint64_t first;
    OK(rs_allocate_range(b, keys, &first));
    for (unsigned i = 0; i < keys; i++) {
        w->ids[i] = first + i;
        fill(w->data, first + i, 0);
        OK(rs_put(b, first + i, w->data, bytes));
    }
    OK(rs_commit(b, NULL));
    /* A fixed permutation gives disjoint keys within each batch. */
    for (unsigned i = keys; i > 1; i--) {
        seed = seed * 1664525u + 1013904223u;
        unsigned j = seed % i;
        uint64_t tmp = w->ids[i - 1];
        w->ids[i - 1] = w->ids[j];
        w->ids[j] = tmp;
    }
}
static void *run(void *arg) {
    worker *w = arg;
#ifdef RS_TESTING
    local = &w->stats;
#endif
    rs_commit_group *group = NULL;
    rs_commit_result *results = NULL;
    if (depth) {
        OK(rs_commit_group_create(store, depth, &group));
        results = calloc(depth, sizeof *results);
        assert(results);
    }
    uint64_t previous = 0;
    unsigned pending = 0;
    pthread_mutex_lock(&gate);
    waiting++;
    pthread_cond_broadcast(&ready);
    while (!go)
        pthread_cond_wait(&ready, &gate);
    pthread_mutex_unlock(&gate);
    for (unsigned r = 0; r < rounds; r++) {
        uint64_t start = NS();
        rs_batch *b;
        OK(rs_begin(store, &b));
        w->begin_ns += NS() - start;
        uint64_t first = 0;
        if (insert)
            OK(rs_allocate_range(b, batch, &first));
        unsigned base = r * batch % keys;
        uint64_t t = NS();
        unsigned used = 0;
        for (unsigned i = 0; i < batch; i++) {
            unsigned k = base + i;
            if (insert)
                w->ids[k] = first + i;
            unsigned char *data = w->data + (size_t)used * bytes;
            fill(data, w->ids[k], r + 1);
            if (width) {
                w->items[used++] = (rs_put_item){w->ids[k], data, bytes};
                if (used == width || i + 1 == batch) {
                    OK(rs_putv(b, w->items, used));
                    used = 0;
                }
            } else if (!combined || i + 1 < batch)
                OK(rs_put(b, w->ids[k], data, bytes));
            w->versions[k] = r + 1;
        }
        uint64_t end = NS();
        w->put_ns += end - t;
        if (group) {
            if (combined)
                OK(rs_put_commit_async(b, w->ids[base + batch - 1], w->data, bytes, group));
            else
                OK(rs_commit_async(b, group));
            w->latency[r] = start;
            w->commit[r] = end;
            if (++pending < depth && r + 1 < rounds)
                continue;
            size_t n;
            OK(rs_commit_wait(group, results, depth, &n));
            uint64_t done = NS();
            assert(n == pending);
            for (unsigned i = 0; i < pending; i++) {
                assert(results[i].result == RS_OK && results[i].commit_seq > previous);
                previous = results[i].commit_seq;
                unsigned k = r + 1 - pending + i;
                w->latency[k] = done - w->latency[k];
                w->commit[k] = done - w->commit[k];
            }
            pending = 0;
        } else {
            OK(rs_commit(b, NULL));
            uint64_t done = NS();
            w->latency[r] = done - start;
            w->commit[r] = done - end;
        }
        if (mixed)
            for (unsigned i = 0; i < batch; i++)
                check(w, base + i);
    }
    if (group) {
        OK(rs_commit_group_destroy(group));
        free(results);
    }
    return NULL;
}

static int compare(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}
static void percentiles(uint64_t *v, size_t n) {
    qsort(v, n, sizeof *v, compare);
    const size_t pct[] = {500, 990, 999};
    for (unsigned i = 0; i < 3; i++)
        printf(",%.2f", v[(n * pct[i] + 999) / 1000 - 1] / 1000.);
}
int main(int argc, char **argv) {
    assert(argc >= 8 && argc <= 12);
    insert = !strcmp(argv[2], "insert");
    mixed = !strcmp(argv[2], "mixed");
    bool striped = !strcmp(argv[2], "striped");
    assert(insert || mixed || striped || !strcmp(argv[2], "overwrite"));
    bytes = atoi(argv[3]);
    batch = atoi(argv[4]);
    threads = atoi(argv[5]);
    rounds = atoi(argv[6]);
    assert(bytes >= 16 && bytes <= RIDSTORE_MAX_RECORD_SIZE && batch &&
           batch <= RIDSTORE_MAX_BATCH_MUTATIONS);
    assert(threads && threads <= 32 && rounds && rounds <= 1000000 &&
           (uint64_t)rounds * batch <= UINT32_MAX);
    size_t count = (size_t)threads * rounds;
    uint64_t mutations = count * batch;
    unsigned groups = 1024 / batch;
    if (!groups)
        groups = 1;
    if (groups > rounds || insert)
        groups = rounds;
    keys = groups * batch;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    combined = argc >= 11 && atoi(argv[10]);
    width = argc == 12 ? (unsigned)atoi(argv[11]) : 0;
    assert(width <= batch && (!combined || !width));
    depth = argc >= 10 ? (unsigned)atoi(argv[9]) : 0;
    assert(!combined || depth);
    assert(depth <= RIDSTORE_MAX_BATCHES / threads && (!mixed || depth <= 1));
    if (argc >= 9)
        o.mapping_cache_bytes = strtoull(argv[8], NULL, 10);
    if (atoi(argv[7]))
        o.queue_bytes = (size_t)atoi(argv[7]);
    uint64_t required = (width ? width : 1) * rsi_request_bytes(bytes);
    if (required > o.queue_bytes) {
        fprintf(stderr, "enqueue needs %llu bytes, queue has %zu bytes\n",
                (unsigned long long)required, o.queue_bytes);
        return 2;
    }
    OK(rs_create_ex(argv[1], &o, &store));
    worker *workers = calloc(threads, sizeof(worker));
    uint64_t *latency = calloc(count, sizeof *latency), *commit = calloc(count, sizeof *commit);
    assert(workers && latency && commit);
    for (unsigned i = 0; i < threads; i++) {
        worker *w = &workers[i];
        prepare(w, i + 1);
        w->latency = latency + (size_t)i * rounds;
        w->commit = commit + (size_t)i * rounds;
    }
    /* Rotate ownership at each column of the shuffled RID arrays. Each
     * worker spans all ranges without concurrent writes to the same RID. */
    if (striped) {
        uint64_t column[32];
        for (unsigned k = 0; k < keys; k++) {
            for (unsigned i = 0; i < threads; i++)
                column[i] = workers[i].ids[k];
            for (unsigned i = 0; i < threads; i++)
                workers[i].ids[k] = column[(i + k) % threads];
        }
    }
    if (!insert)
        OK(rs_checkpoint(store));
    rs_stats before, after;
    OK(rs_status(store, &before));
    for (unsigned i = 0; i < threads; i++)
        assert(!pthread_create(&workers[i].thread, NULL, run, &workers[i]));
    pthread_mutex_lock(&gate);
    while (waiting < threads)
        pthread_cond_wait(&ready, &gate);
#ifdef RS_TESTING
    measuring = true;
#endif
    uint64_t cpu = now(CLOCK_PROCESS_CPUTIME_ID), start = NS();
    go = true;
    pthread_cond_broadcast(&ready);
    pthread_mutex_unlock(&gate);
    for (unsigned i = 0; i < threads; i++)
        assert(!pthread_join(workers[i].thread, NULL));
    double seconds = (NS() - start) / 1e9;
    cpu = now(CLOCK_PROCESS_CPUTIME_ID) - cpu;
#ifdef RS_TESTING
    measuring = false;
#endif
    OK(rs_status(store, &after));
    assert(after.commit_seq - before.commit_seq == count &&
           after.synced_batches - before.synced_batches == count);
    assert(count_live(store) == (uint64_t)threads * keys && !after.open_batches &&
           !after.queued_requests);
    OK(rs_close(store));
    OK(rs_verify(argv[1]));
    OK(rs_open_ex(argv[1], &o, &store));
    double begin_ns = 0, put_ns = 0;
#ifdef RS_TESTING
    producer_stats total = {0};
#endif
    for (unsigned i = 0; i < threads; i++) {
        worker *w = &workers[i];
        for (unsigned k = 0; k < keys; k++)
            check(w, k);
        begin_ns += w->begin_ns;
        put_ns += w->put_ns;
#ifdef RS_TESTING
        total.lock += w->stats.lock;
        total.batch_lock += w->stats.batch_lock;
        total.submit_lock += w->stats.submit_lock;
        total.copy += w->stats.copy;
        total.crc += w->stats.crc;
        total.copies += w->stats.copies;
        total.space += w->stats.space;
        total.reads += w->stats.reads;
#endif
        free(w->ids);
        free(w->versions);
        free(w->items);
        free(w->data);
        free(w->readbuf);
    }
    OK(rs_close(store));
    uint64_t idle = after.idle_published_batches - before.idle_published_batches;
    assert(idle <= count);
    double syncs = after.sync_groups - before.sync_groups;
    printf("%s,%u,%u,%u,%zu,%zu,%.0f,%.0f,%.2f,%.2f,%.1f", argv[2], bytes, batch, threads,
           o.queue_bytes, count, mutations / seconds, count / seconds,
           mutations * bytes / 1048576. / seconds, cpu / 1e9 / seconds, put_ns / mutations);
    percentiles(latency, count);
    percentiles(commit, count);
    printf(",%.2f,%.2f,%.2f,%llu,%llu,%llu", count / syncs,
           (after.group_sync_ns - before.group_sync_ns) / 1e9 / seconds * 100,
           (after.log_bytes - before.log_bytes) / (double)(mutations * bytes),
           (unsigned long long)(after.queue_waits - before.queue_waits),
           (unsigned long long)(after.buffer_writes - before.buffer_writes),
           (unsigned long long)(after.checkpoints - before.checkpoints));
    printf(",%.2f,%.1f", 100.0 * idle / count, begin_ns / count);
#ifdef RS_TESTING
    double n = mutations;
    assert(writer.drains && writer.syncs >= syncs);
    printf(",%.2f", (total.copies + writer.copies) / n);
    printf(",%.1f,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f,%.3f,%.3f,%.3f,%.2f", total.lock / n,
           total.space / n, total.copy / n, writer.encode / n, writer.append / n,
           writer.admission / n, writer.write_ns / n, writer.sync_ns / n, n / writer.drains,
           1000000. * (writer.reads + total.reads) / n, 1000000. * writer.writes / n,
           1000000. * writer.syncs / n, writer.bytes / (n * bytes));
    printf(",%.1f", total.crc / n);
    double pct = 100. / (seconds * 1e9);
    assert(writer.signals <= count);
    printf(",%.2f,%.2f,%.2f,%.2f,%.1f", writer.submit * pct, writer.finish * pct,
           writer.notify * pct, 100. * writer.signals / count,
           writer.signals ? (double)writer.signal_ns / writer.signals : 0.);
    printf(",%llu,%llu,%.2f", (unsigned long long)writer.full_windows,
           (unsigned long long)writer.full_budgets, writer.fence_ns * pct);
    printf(",%.1f,%.1f,%.2f", (double)total.batch_lock / count, (double)writer.return_ns / count,
           writer.return_ns * pct);
    printf(",%.1f", (double)total.submit_lock / count);
#endif
    printf(",%zu,%llu,%llu", o.mapping_cache_bytes,
           (unsigned long long)(after.mapping_hits - before.mapping_hits),
           (unsigned long long)(after.mapping_misses - before.mapping_misses));
    printf(",%u,%u,%u\n", combined ? 1u : 0u, depth, width);
    free(workers);
    free(commit);
    free(latency);
}
