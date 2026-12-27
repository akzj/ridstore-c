#include "engine/internal.h"
#include "engine/runtime.h"
#include "engine/relocation.h"
#include "storage/index.h"
#include "storage/retirement.h"
#include "storage/log.h"
#include "storage/segment.h"
#include <unistd.h>

/* The maintenance mutex serializes retirement; the file stays open while
 * the foreground writer continues to publish newer versions. */
static rs_result walk_source(rs_store *s, uint32_t seg, uint32_t end, bool copy, bool background,
                             uint64_t *live, uint32_t *refs) {
    rs_test_point("gc-source-scan");
    int fd;
    rs_result e = rsi_segment_open_file(s->dir, &s->format, seg, false, &fd, NULL);
    if (e)
        return e;
    *live = 0;
    *refs = 0;
    relocation moves = {.background = background};
    uint64_t scanned = 0;
    maintenance_state *m = &s->maintenance;
    atomic_fetch_add(&m->scans, 1);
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
        scanned += frame.span;
        record r = frame.rec;
        uint32_t n = frame.span;
        if (r.type == PUT) {
            pthread_rwlock_rdlock(&s->lock);
            uint64_t now = 0;
            e = rsi_index_read_locked(s, r.arg, &now);
            pthread_rwlock_unlock(&s->lock);
            if (e)
                break;
            if (now == addr) {
                *live += n;
                (*refs)++;

                if (copy) {
                    e = rsi_relocation_copy(s, &moves, fd, addr, &frame);
                    if (e || moves.paused)
                        break;
                }
            }
        }
        off += (uint32_t)n;
    }
    close(fd);
    atomic_fetch_add(&m->scan_bytes, scanned);
    return copy ? rsi_relocation_finish(s, &moves, e) : e;
}

/* A sealed source cannot gain pending references. Only GC removes entries,
 * and maintenance.serial covers the proof, checkpoint and retirement. */
static rs_result retire_locked(rs_store *s, uint32_t id, uint32_t *retired) {
    rs_result e = rsi_segment_retire(&s->segments, s->dir, id);
    if (!e) {
        s->maintenance.reclaimed++;
        if (retired)
            *retired = id;
    }
    return e;
}

/* The scan proved logical emptiness. Attach the durable proof only to
 * the same sealed source, even if the directory grew during the build. */
static rs_result exclude_locked(rs_store *s, uint32_t id, bool reuse_only) {
    segment_entry *source = rsi_segment_find(&s->segments, id);
    if (!source || !source->end || source->pending)
        return RS_BUSY;
    rs_result e = rsi_checkpoint_exclude_locked(s, id, reuse_only);
    if (e)
        return e;
    source = rsi_segment_find(&s->segments, id);
    if (!source || !source->end || source->pending || id >= (s->index.base.cut >> 32))
        return RS_BUSY;
    source->verified_empty = true;
    return RS_OK;
}

rs_result rsi_compact_locked(rs_store *s, uint32_t *retired, bool background) {
    if (retired)
        *retired = 0;
    pthread_rwlock_wrlock(&s->lock);
    uint32_t limit = s->segments.count - 1;
    if (rsi_failed(s) || s->segments.unlinked) {
        rs_result e = rsi_failed(s) ? RS_IO : retire_locked(s, s->segments.unlinked, retired);
        pthread_rwlock_unlock(&s->lock);
        return e;
    }
    pthread_rwlock_unlock(&s->lock);
    if (!limit)
        return RS_NOT_FOUND;

    /* Only maintenance can remove a segment. An unpinned sealed source
     * cannot acquire new references: Put always appends to the active log.
     * The directory may grow during a scan, so retain only positions. */
    uint32_t start = background ? s->maintenance.gc_cursor % limit : 0;
    bool empty_only = false;
    for (uint32_t j = 0; j < limit; j++) {
        uint32_t pos = ((uint64_t)start + j) % limit;
        pthread_rwlock_rdlock(&s->lock);
        segment_entry *seg = &s->segments.entries[pos];
        uint32_t id = seg->id, end = seg->end;
        uint64_t seq = s->index.seq;
        bool retry = seg->verified_empty;
        /* After a space denial, only an existing durable cut can help.
         * Checkpoint rechecks that proof under the write lock. */
        bool covered = id < (s->index.base.cut >> 32) && seq == s->index.base.covered;
        bool skip = !end || seg->pending || (seg->dense && seg->dense_seq == seq);
        pthread_rwlock_unlock(&s->lock);
        if (skip || (empty_only && !retry && !covered))
            continue;
        if (background)
            s->maintenance.gc_cursor = pos + 1;

        /* A failed unlink preserves the durable exclusion proof. Later
         * writes can only reference new append addresses. */
        if (retry) {
            pthread_rwlock_wrlock(&s->lock);
            rs_result e = rsi_failed(s) ? RS_IO : retire_locked(s, id, retired);
            pthread_rwlock_unlock(&s->lock);
            return e;
        }
        uint64_t live;
        uint32_t refs;
        rs_result e = walk_source(s, id, end, false, false, &live, &refs);
        if (e)
            return e;
        if (empty_only && refs)
            continue;
        if (refs && !rsi_relocation_worthwhile(s, end, live, refs)) {
            pthread_rwlock_wrlock(&s->lock);
            seg = &s->segments.entries[pos];
            seg->dense = true;
            seg->dense_seq = seq;
            pthread_rwlock_unlock(&s->lock);
            if (background)
                return RS_NOT_FOUND;
            continue;
        }
        if (refs) {
            pthread_rwlock_wrlock(&s->lock);
            if (id >= s->index.base.cut >> 32)
                e = rsi_checkpoint_locked(s);
            pthread_rwlock_unlock(&s->lock);
            if (e)
                return e;
            e = walk_source(s, id, end, true, background, &live, &refs);
            /* Background already advances its cursor. Manual passes would
             * otherwise hit the same unmovable source on every retry. */
            if (!background && e == RS_NO_SPACE) {
                empty_only = true;
                continue;
            }
            if (e)
                return e;
            /* Recheck after conditional moves. Neither an estimate nor a
             * partially completed copy may authorize retirement. */
            e = walk_source(s, id, end, false, false, &live, &refs);
            if (e || refs)
                return e ? e : RS_BUSY;
        }
        pthread_rwlock_wrlock(&s->lock);
        e = exclude_locked(s, id, empty_only);
        if (!e)
            e = retire_locked(s, id, retired);
        pthread_rwlock_unlock(&s->lock);
        return e;
    }
    return empty_only ? RS_NO_SPACE : RS_NOT_FOUND;
}
rs_result rs_compact(rs_store *s, uint32_t *retired) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance.serial);
    rs_result e = rsi_compact_locked(s, retired, false);
    pthread_mutex_unlock(&s->maintenance.serial);
    return e;
}
