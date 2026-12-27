#include "storage/segment_cache.h"
#include "storage/retirement.h"
#include "engine/internal.h"
#include "engine/runtime.h"
#include "mapping/mapping.h"
#include "transaction/batch.h"
#include "transaction/commit.h"
#include "transaction/history.h"
#include "engine/channel.h"
#include "base/budget.h"
#include "storage/log.h"
#include "storage/flusher.h"
#include "base/io.h"
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

_Static_assert(RIDSTORE_DELTA_LIMIT >= RIDSTORE_MAX_BATCH_MUTATIONS, "delta limit too low");
rs_options rs_defaults(void) {
    uint64_t largest = rsi_request_bytes(RIDSTORE_MAX_RECORD_SIZE);
    return (rs_options){.memory_limit = 256ull << 20,
                        .queue_bytes = largest > (16ull << 20) ? largest : (16ull << 20),
                        .buffer_bytes = 256u << 10,
                        .reserve_bytes = 16ull << 20,
                        .gc_reserve_bytes = 1ull << 20,
                        .flush_ms = 5,
                        .maintenance_ms = 2000,
                        .max_open_segments = 256,
                        .gc_bytes_per_second = 64u << 20,
                        .gc_batch_bytes = 1u << 20};
}
static void release(rs_store *s) {
    rsi_channel_destroy(s);
    rsi_segments_destroy(&s->segments);
    if (s->log.fd >= 0)
        close(s->log.fd);
    rsi_mapping_destroy(&s->index);
    if (s->dir >= 0)
        close(s->dir);
    pthread_rwlock_destroy(&s->root);
    pthread_mutex_destroy(&s->maintenance.serial);
    pthread_cond_destroy(&s->flusher.kick);
    pthread_cond_destroy(&s->flusher.done);
    pthread_cond_destroy(&s->writer.ready);
    pthread_cond_destroy(&s->writer.space);
    pthread_cond_destroy(&s->maintenance.tick);
    pthread_cond_destroy(&s->maintenance.thaw);
    pthread_mutex_destroy(&s->control);
    pthread_rwlock_destroy(&s->lock);
    rsi_batch_dispose(s);
    rsi_history_destroy(s);
    rsi_commit_destroy(s);
    rsi_free(s->log.buffer);
    free(s);
}

static rs_result init_locks(rs_store *s) {
    if (pthread_rwlock_init(&s->lock, NULL))
        return RS_IO;
    if (pthread_mutex_init(&s->control, NULL))
        goto state;
    if (pthread_mutex_init(&s->maintenance.serial, NULL))
        goto control;
    if (rsi_batch_init(s))
        goto serial;
    if (pthread_rwlock_init(&s->root, NULL))
        goto batches;
    pthread_cond_t *conds[] = {&s->flusher.kick, &s->flusher.done,     &s->writer.ready,
                               &s->writer.space, &s->maintenance.tick, &s->maintenance.thaw};
    for (size_t i = 0; i < sizeof conds / sizeof *conds; i++) {
        if (pthread_cond_init(conds[i], NULL)) {
            while (i)
                pthread_cond_destroy(conds[--i]);
            pthread_rwlock_destroy(&s->root);
            goto batches;
        }
    }
    return RS_OK;

batches:
    rsi_batch_dispose(s);
serial:
    pthread_mutex_destroy(&s->maintenance.serial);
control:
    pthread_mutex_destroy(&s->control);
state:
    pthread_rwlock_destroy(&s->lock);
    return RS_IO;
}

/* No worker can use the buffers until startup completes. */
static rs_result prepare_runtime(rs_store *s, bool create) {
    /* Replay can combine two deltas. Fold them before allocating the
     * idle Writer's buffers. No pending commits or buffered log exist. */
    if (s->index.active.used > s->format.delta_limit) {
        pthread_rwlock_wrlock(&s->lock);
        rs_result e = rsi_checkpoint_locked(s);
        pthread_rwlock_unlock(&s->lock);
        if (e)
            return e;
    }
    size_t put = rsi_span(PUT, s->format.max_value);
    size_t commit = rsi_span(COMMIT, 16 * s->format.max_changes);
    s->log.buffer_size = put > commit ? put : commit;
    if (s->options.buffer_bytes > s->log.buffer_size)
        s->log.buffer_size = s->options.buffer_bytes;
    s->log.buffer = rsi_alloc(&s->budget, 1, s->log.buffer_size);
    if (!s->log.buffer)
        return RS_NOMEM;
    rs_result e = rsi_commit_init(s);
    if (!e && !create)
        e = rsi_channel_init(s);
    if (e)
        return e;
    size_t free_bytes = s->budget.limit - atomic_load(&s->budget.bytes);
    uint64_t target = (uint64_t)s->format.max_value +
                      (uint64_t)s->format.delta_limit * sizeof(entry) + (64u << 10);
    s->budget.reserve = target < free_bytes / 8 ? (size_t)target : free_bytes / 8;
    rsi_cache_init(&s->index, s->options.mapping_cache_bytes);
    return RS_OK;
}

static void stop_writer(rs_store *s) {
    pthread_mutex_lock(&s->control);
    s->writer.stop = true;
    pthread_cond_signal(&s->writer.ready);
    pthread_mutex_unlock(&s->control);
    pthread_join(s->writer.thread, NULL);
}

/* Start dependencies first. On a partial start, join in reverse order
 * before any resource can be freed. */
static rs_result start_workers(rs_store *s) {
    if (pthread_create(&s->flusher.thread, NULL, rsi_sync_main, s))
        return RS_IO;
    if (pthread_create(&s->writer.thread, NULL, rsi_writer_main, s)) {
        rsi_flusher_stop(s);
        return RS_IO;
    }
    if (s->options.maintenance_ms &&
        pthread_create(&s->maintenance.thread, NULL, rsi_maintenance_main, s)) {
        stop_writer(s);
        rsi_flusher_stop(s);
        return RS_IO;
    }
    return RS_OK;
}

static rs_result start(const char *path, rs_store **out, bool create, bool verify,
                       const rs_options *o) {
    if (!path || !out)
        return RS_INVALID;
    *out = NULL;
    rs_options options = o ? *o : rs_defaults();
    if (!options.max_open_segments)
        options.max_open_segments = 256;
    if (create && options.minimum_commit_seq)
        return RS_INVALID;
    if (options.queue_bytes < sizeof(request) || !options.flush_ms || !options.buffer_bytes ||
        !options.memory_limit)
        return RS_INVALID;
    rs_store *s = calloc(1, sizeof *s);
    if (!s)
        return RS_NOMEM;
    s->log.fd = s->dir = s->index.base.fd = -1;
    s->verify = verify;
    atomic_init(&s->failure, RS_OK);
    atomic_init(&s->budget.bytes, 0);
    atomic_init(&s->maintenance.scans, 0);
    atomic_init(&s->maintenance.scan_bytes, 0);
    atomic_init(&s->maintenance.copy_bytes, 0);
    atomic_init(&s->maintenance.yields, 0);
#ifdef RSI_MEASURE_HEAP
    atomic_init(&s->budget.peak, 0);
#endif
    if (options.gc_reserve_bytes > options.reserve_bytes)
        options.gc_reserve_bytes = options.reserve_bytes;
    s->options = options;
    s->budget.limit = options.memory_limit;
    s->space.reserve = options.reserve_bytes;
    rs_result e = rsi_segments_init(&s->segments, &s->format, &s->budget,
                                    verify ? 0 : options.max_open_segments);
    if (e) {
        free(s);
        return e;
    }
    e = init_locks(s);
    if (e) {
        rsi_segments_destroy(&s->segments);
        free(s);
        return e;
    }
    if (!verify)
        e = rsi_random_id(s->instance);
    if (!verify && !e)
        e = rsi_history_init(s);
    /* Create must reject an impossible queue before mkdir. On reopen
     * only optional allocations are kept out of the future ring space. */
    if (!verify && !e) {
        if (create)
            e = rsi_channel_init(s);
        else if (!rsi_budget_reserve_buffer(&s->budget, options.queue_bytes))
            e = RS_NOMEM;
    }
    if (!e && create && mkdir(path, 0700))
        e = errno == EEXIST ? RS_BUSY : RS_IO;
    if (!e) {
        s->dir = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (s->dir < 0)
            e = RS_IO;
        else if (flock(s->dir, LOCK_EX | LOCK_NB))
            e = errno == EWOULDBLOCK ? RS_BUSY : RS_IO;
    }

    if (!e && !verify && !create) {
        struct stat marker;
        if (!fstatat(s->dir, "BACKUP", &marker, AT_SYMLINK_NOFOLLOW))
            e = RS_INCOMPATIBLE;
        else if (errno != ENOENT)
            e = RS_IO;
    }
    if (!e) {
        uint64_t start_ns = rsi_now_ns();
        rsi_mapping_init(&s->index, s->dir, s->format.uuid, &s->budget);
        e = rsi_recovery_open(s, create);
        if (!e && !create) {
            s->recovery_ns = rsi_elapsed_ns(start_ns);
            s->replayed_commits = s->index.seq - s->index.base.covered;
        }
    }
    if (!e && create) {
        int parent = openat(s->dir, "..", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (parent < 0)
            e = RS_IO;
        else {
            e = rsi_flush(parent);
            close(parent);
        }
    }

    if (!e && !verify)
        e = prepare_runtime(s, create);
    if (!e && !verify)
        e = start_workers(s);
    if (e)
        release(s);
    else
        *out = s;
    return e;
}
rs_result rs_create(const char *path, rs_store **out) {
    return start(path, out, true, false, NULL);
}
rs_result rs_open(const char *path, rs_store **out) {
    return start(path, out, false, false, NULL);
}
rs_result rs_close(rs_store *s) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance.serial);
    if (atomic_load(&s->writer.commit_groups) || rsi_batch_count(s)) {
        pthread_mutex_unlock(&s->maintenance.serial);
        return RS_BUSY;
    }
    pthread_mutex_lock(&s->control);
    s->maintenance.stop = true;
    pthread_cond_signal(&s->maintenance.tick);
    pthread_mutex_unlock(&s->control);
    pthread_mutex_unlock(&s->maintenance.serial);
    rs_test_point("maintenance-stop");
    if (s->options.maintenance_ms)
        pthread_join(s->maintenance.thread, NULL);
    stop_writer(s);
    rsi_flusher_stop(s);
    rs_result e = rsi_failed(s) ? RS_IO : rsi_drain(s, true);
    if (!e && s->segments.unlinked)
        e = rsi_segment_retire(&s->segments, s->dir, s->segments.unlinked);
    if (!e)
        e = rsi_mapping_retry_cleanup(&s->index);
    release(s);
    return e;
}
rs_result rs_create_ex(const char *p, const rs_options *o, rs_store **out) {
    return start(p, out, true, false, o);
}
rs_result rs_open_ex(const char *p, const rs_options *o, rs_store **out) {
    return start(p, out, false, false, o);
}

rs_result rsi_audit_open(const char *path, rs_store **out) {
    return start(path, out, false, true, NULL);
}
void rsi_audit_close(rs_store *s) {
    release(s);
}
rs_result rs_verify(const char *path) {
    rs_store *s;
    rs_result e = start(path, &s, false, true, NULL);
    if (!e)
        release(s);
    return e;
}
