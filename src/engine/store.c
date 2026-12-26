#include "storage/segment_cache.h"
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

static rs_result start(const char *path, rs_store **out, bool create, bool verify,
                       const rs_options *o) {
    if (!path || !out)
        return RS_INVALID;
    *out = NULL;
    rs_options options = o ? *o : rs_defaults();
    if (!options.max_open_segments)
        options.max_open_segments = 256;
    if (options.queue_bytes < sizeof(request) || !options.flush_ms || !options.buffer_bytes ||
        !options.memory_limit)
        return RS_INVALID;
    rs_store *s = calloc(1, sizeof *s);
    if (!s)
        return RS_NOMEM;
    s->log.fd = s->dir = s->index.base.fd = -1;
    s->verify = verify;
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
    rs_result e =
        rsi_segments_init(&s->segments, &s->budget, verify ? 0 : options.max_open_segments);
    if (e) {
        free(s);
        return e;
    }
    if (pthread_rwlock_init(&s->lock, NULL)) {
        rsi_segments_destroy(&s->segments);
        free(s);
        return RS_IO;
    }
    if (pthread_mutex_init(&s->control, NULL)) {
        pthread_rwlock_destroy(&s->lock);
        rsi_segments_destroy(&s->segments);
        free(s);
        return RS_IO;
    }
    if (pthread_mutex_init(&s->maintenance.serial, NULL)) {
        pthread_mutex_destroy(&s->control);
        pthread_rwlock_destroy(&s->lock);
        rsi_segments_destroy(&s->segments);
        free(s);
        return RS_IO;
    }
    if (pthread_rwlock_init(&s->root, NULL)) {
        pthread_mutex_destroy(&s->maintenance.serial);
        pthread_mutex_destroy(&s->control);
        pthread_rwlock_destroy(&s->lock);
        rsi_segments_destroy(&s->segments);
        free(s);
        return RS_IO;
    }
    pthread_cond_t *conds[] = {&s->flusher.kick, &s->flusher.done,     &s->writer.ready,
                               &s->writer.space, &s->maintenance.tick, &s->maintenance.thaw};
    for (size_t i = 0; i < sizeof conds / sizeof *conds; i++) {
        if (pthread_cond_init(conds[i], NULL)) {
            while (i)
                pthread_cond_destroy(conds[--i]);
            pthread_rwlock_destroy(&s->root);
            pthread_mutex_destroy(&s->maintenance.serial);
            pthread_mutex_destroy(&s->control);
            pthread_rwlock_destroy(&s->lock);
            rsi_segments_destroy(&s->segments);
            free(s);
            return RS_IO;
        }
    }
    if (!verify)
        e = rsi_channel_init(s);
    if (!verify && !e)
        e = rsi_history_init(s);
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

    if (!e && !verify) {
        size_t n = rsi_span(PUT, s->format.max_value),
               m = rsi_span(COMMIT, 16 * s->format.max_changes);
        s->log.buffer_size = n > m ? n : m;
        if (options.buffer_bytes > s->log.buffer_size)
            s->log.buffer_size = options.buffer_bytes;
        s->log.buffer = rsi_alloc(&s->budget, 1, s->log.buffer_size);
        e = s->log.buffer ? rsi_commit_init(s) : RS_NOMEM;
        if (!e && s->index.active.used > s->format.delta_limit) {
            pthread_rwlock_wrlock(&s->lock);
            e = rsi_checkpoint_locked(s, 0);
            pthread_rwlock_unlock(&s->lock);
        }
#if defined(RSI_RADIX) || defined(RSI_LSM)
        if (!e)
            rsi_cache_init(&s->index, options.mapping_cache_bytes);
#endif
        bool started = !e && !pthread_create(&s->flusher.thread, NULL, rsi_flusher_main, s);
        if (!e && !started)
            e = RS_IO;
        if (!e && pthread_create(&s->writer.thread, NULL, rsi_writer_main, s))
            e = RS_IO;
        else if (!e && options.maintenance_ms &&
                 pthread_create(&s->maintenance.thread, NULL, rsi_maintenance_main, s)) {
            pthread_mutex_lock(&s->control);
            s->writer.stop = true;
            pthread_cond_signal(&s->writer.ready);
            pthread_mutex_unlock(&s->control);
            pthread_join(s->writer.thread, NULL);
            e = RS_IO;
        }
        if (e && started)
            rsi_flusher_stop(s);
    }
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
    if (rsi_batch_count(s)) {
        pthread_mutex_unlock(&s->maintenance.serial);
        return RS_BUSY;
    }
    pthread_mutex_lock(&s->control);
    s->maintenance.stop = true;
    pthread_cond_signal(&s->maintenance.tick);
    pthread_mutex_unlock(&s->control);
    pthread_mutex_unlock(&s->maintenance.serial);
    if (s->options.maintenance_ms)
        pthread_join(s->maintenance.thread, NULL);
    pthread_mutex_lock(&s->control);
    s->writer.stop = true;
    pthread_cond_signal(&s->writer.ready);
    pthread_mutex_unlock(&s->control);
    pthread_join(s->writer.thread, NULL);
    rsi_flusher_stop(s);
    rs_result e = s->failed ? RS_IO : rsi_drain(s, true);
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
