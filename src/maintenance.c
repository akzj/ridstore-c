#include "internal.h"
#include "runtime.h"
#include "batch.h"
#include "mapping.h"
#include "log.h"
#include "io.h"
#include "budget.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>

static rs_result relocate(rs_store *s, uint64_t rid, uint64_t addr, void *data, size_t len) {
    rs_batch *b;
    rs_result e = rsi_relocation_begin(s, &b);
    if (e)
        return e;

    rs_token token = {.addr = addr};
    memcpy(token.store, s->format.uuid, 16);
    e = rs_put(b, rid, data, len);
    if (!e)
        e = rs_expect(b, rid, &token);
    if (!e)
        e = rs_commit(b, NULL);
    else {
        rs_result a = rs_abort(b);
        if (a)
            return a;
    }
    return (e == RS_CONFLICT || e == RS_NOT_FOUND) ? RS_OK : e;
}

/* The maintenance mutex serializes retirement; the file stays open while
 * the foreground writer continues to publish newer versions. */
static rs_result walk_source(rs_store *s, uint32_t seg, uint32_t end, bool copy, uint64_t *live) {
    char path[32];
    rsi_segment_name(path, seg);
    int fd = openat(s->dir, path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        return RS_IO;
    *live = 0;
    rs_result e = RS_OK;
    uint64_t copy_cost = 0;
    for (uint32_t off = SEG_HEADER; off < end;) {
        uint64_t addr = rsi_address(seg, off);
        log_frame frame;
        e = rsi_log_frame(&s->format, fd, addr, end, &frame);
        if (e)
            break;
        if (!frame.span) {
            e = RS_CORRUPT;
            break;
        }
        record r = frame.rec;
        uint32_t n = frame.span;
        if (r.type == PUT) {
            pthread_rwlock_rdlock(&s->lock);
            uint64_t now = 0;
            e = rsi_mapping_get(s, r.arg, &now);
            pthread_rwlock_unlock(&s->lock);
            if (e)
                break;
            if (now == addr) {
                *live += n;
                copy_cost += n + rsi_span(COMMIT, 16);
                if (copy) {
                    void *data = rsi_alloc(s, 1, r.len);
                    if (!data) {
                        e = RS_NOMEM;
                        break;
                    }
                    e = rsi_log_payload(fd, addr, &frame, data);
                    if (!e) {
                        rs_test_point("before-relocate");
                        e = relocate(s, r.arg, addr, data, r.len);
                    }
                    rsi_free(data);
                    if (e)
                        break;
                }
            }
        }
        off += (uint32_t)n;
    }
    close(fd);
    /* Relocations currently emit one commit per live Put. Don't repeatedly
     * rewrite output segments whose copy cost leaves no reclaimable bytes. */
    if (!copy && copy_cost && copy_cost >= end - SEG_HEADER)
        *live = end;
    return e;
}

static rs_result compact(rs_store *s, uint32_t *retired) {
    if (retired)
        *retired = 0;
    pthread_rwlock_rdlock(&s->lock);
    uint32_t limit = s->log.seg;
    bool failed = s->failed;
    pthread_rwlock_unlock(&s->lock);
    if (failed)
        return RS_IO;
    for (uint32_t i = 1; i < limit; i++) {
        pthread_rwlock_rdlock(&s->lock);
        uint32_t end = s->log.ends[i - 1];
        bool skip = !end || rsi_batch_pins(s, i);
        pthread_rwlock_unlock(&s->lock);
        if (skip)
            continue;
        uint64_t live;
        rs_result e = walk_source(s, i, end, false, &live);
        if (e)
            return e;
        if (live && live * 2 > end - SEG_HEADER)
            continue;
        pthread_rwlock_wrlock(&s->lock);
        if (i >= s->base.cut >> 32)
            e = rsi_checkpoint_locked(s, 0);
        pthread_rwlock_unlock(&s->lock);
        if (e)
            return e;
        if (live) {
            e = walk_source(s, i, end, true, &live);
            if (e)
                return e;
        }
        pthread_rwlock_wrlock(&s->lock);
        e = rsi_checkpoint_locked(s, i);
        pthread_rwlock_unlock(&s->lock);
        if (!e && retired)
            *retired = i;
        return e;
    }
    return RS_NOT_FOUND;
}
rs_result rs_compact(rs_store *s, uint32_t *retired) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance.serial);
    rs_result e = compact(s, retired);
    pthread_mutex_unlock(&s->maintenance.serial);
    return e;
}

void *rsi_maintenance_main(void *arg) {
    rs_store *s = arg;
    pthread_mutex_lock(&s->control);
    while (!s->maintenance.stop) {
        struct timespec until = rsi_after_ms(s->options.maintenance_ms);
        while (!s->maintenance.stop &&
               pthread_cond_timedwait(&s->maintenance.tick, &s->control, &until) != ETIMEDOUT) {
        }
        if (s->maintenance.stop)
            break;
        pthread_mutex_unlock(&s->control);
        pthread_mutex_lock(&s->maintenance.serial);
        pthread_rwlock_wrlock(&s->lock);
        rs_result e = RS_OK;
        if (s->failed)
            e = RS_IO;
        else if (s->index.active.used &&
                 (s->index.active.used * 4 >= s->format.delta_limit * 3ull ||
                  s->log.seg > (s->base.cut >> 32)))
            e = rsi_checkpoint_locked(s, 0);
        bool gc = s->log.seg > 1;
        pthread_rwlock_unlock(&s->lock);
        if (!e && gc)
            e = compact(s, NULL);
        pthread_rwlock_wrlock(&s->lock);
        s->maintenance.error = e == RS_NOT_FOUND ? RS_OK : e;
        pthread_rwlock_unlock(&s->lock);
        pthread_mutex_unlock(&s->maintenance.serial);
        pthread_mutex_lock(&s->control);
    }
    pthread_mutex_unlock(&s->control);
    return NULL;
}
