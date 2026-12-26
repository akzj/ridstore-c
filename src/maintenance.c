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

enum { RELOCATION_LIMIT = 64 };

static rs_result finish_moves(rs_batch **pending, rs_result status) {
    rs_batch *b = *pending;
    *pending = NULL;
    if (!b)
        return status;
    if (status || !rsi_batch_size(b)) {
        rs_result e = rs_abort(b);
        return e ? e : status;
    }
    rs_test_point("before-relocation-commit");
    rs_result e = rs_commit(b, NULL);
    if (e == RS_OK)
        rs_test_point("after-relocation-commit");
    return e == RS_CONFLICT ? RS_OK : e;
}

static rs_result relocate(rs_store *s, rs_batch **pending, uint32_t limit, uint64_t rid,
                          uint64_t addr, const void *data, size_t len) {
    if (!*pending) {
        rs_result e = rsi_relocation_begin(s, pending);
        if (e)
            return e;
    }
    rs_result e = rsi_relocation_put(*pending, rid, addr, data, len);
    if (e == RS_NOT_FOUND)
        return RS_OK;
    if (!e)
        rs_test_point("relocation-staged");
    if (!e && rsi_batch_size(*pending) == limit)
        return finish_moves(pending, RS_OK);
    return e;
}

/* The maintenance mutex serializes retirement; the file stays open while
 * the foreground writer continues to publish newer versions. */
static rs_result walk_source(rs_store *s, uint32_t seg, uint32_t end, bool copy, bool background,
                             uint64_t *live) {
    rs_test_point("gc-source-scan");
    char path[32];
    rsi_segment_name(path, seg);
    int fd = openat(s->dir, path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        return RS_IO;
    *live = 0;
    rs_result e = RS_OK;
    uint32_t limit =
        s->format.max_changes < RELOCATION_LIMIT ? s->format.max_changes : RELOCATION_LIMIT;

    rs_batch *pending = NULL;
    uint64_t batch_bytes = 0, scanned = 0, copied = 0;
    bool paused = false;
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
            e = rsi_mapping_get(s, r.arg, &now);
            pthread_rwlock_unlock(&s->lock);
            if (e)
                break;
            if (now == addr) {
                *live += n;

                if (copy) {
                    if (pending && s->options.gc_batch_bytes &&
                        batch_bytes + n > s->options.gc_batch_bytes) {
                        e = finish_moves(&pending, RS_OK);
                        if (e)
                            break;
                    }
                    if (!pending)
                        batch_bytes = 0;
                    if (background && s->options.gc_bytes_per_second && m->credit < n) {
                        paused = true;
                        break;
                    }
                    if (background && !pending) {
                        pthread_mutex_lock(&s->control);
                        bool busy = s->writer.queued > s->options.queue_depth / 2;
                        pthread_mutex_unlock(&s->control);
                        if (busy) {
                            paused = true;
                            break;
                        }
                    }
                    /* Empty values still need checksum verification and relocation. */
                    void *data = r.len ? rsi_alloc(s, 1, r.len) : NULL;
                    if (r.len && !data) {
                        e = RS_NOMEM;
                        break;
                    }
                    e = rsi_log_payload(fd, addr, &frame, data);
                    if (!e) {
                        rs_test_point("before-relocate");
                        e = relocate(s, &pending, limit, r.arg, addr, data, r.len);
                        batch_bytes += n;
                        copied += n;
                        if (background && s->options.gc_bytes_per_second)
                            m->credit -= n;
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
    atomic_fetch_add(&m->scan_bytes, scanned);
    atomic_fetch_add(&m->copy_bytes, copied);
    if (copy)
        e = finish_moves(&pending, e);
    if (!e && paused) {
        atomic_fetch_add(&m->yields, 1);
        return RS_BUSY;
    }
    return e;
}

/* No new references can enter an unpinned sealed segment. If the count
 * stays constant across the scan, the measured set is exact. */
static rs_result measure(rs_store *s, uint32_t pos, uint32_t id, uint32_t end, uint32_t refs,
                         uint64_t *live) {
    if (*live)
        return RS_OK;
    rs_result e = walk_source(s, id, end, false, false, live);
    if (e)
        return e;
    pthread_rwlock_wrlock(&s->lock);
    segment_entry *seg = &s->segments.entries[pos];
    if (seg->live == refs)
        seg->measured = (uint32_t)*live;
    pthread_rwlock_unlock(&s->lock);
    return RS_OK;
}
static bool worthwhile(rs_store *s, uint32_t end, uint64_t live, uint32_t count) {
    uint32_t limit =
        s->format.max_changes < RELOCATION_LIMIT ? s->format.max_changes : RELOCATION_LIMIT;
    uint64_t cost = live + (count / limit) * rsi_span(COMMIT, 16 * limit);
    if (count % limit)
        cost += rsi_span(COMMIT, 16 * (count % limit));
    /* The byte cap may force extra partial batches. Bound their headers. */
    if (s->options.gc_batch_bytes && s->options.gc_batch_bytes < live)
        cost += (uint64_t)(count - (count + limit - 1) / limit) * HEADER;
    return live * 2 <= end - SEG_HEADER && cost < end - SEG_HEADER;
}

static rs_result compact(rs_store *s, uint32_t *retired, bool background) {
    if (retired)
        *retired = 0;
    pthread_rwlock_rdlock(&s->lock);
    uint32_t limit = s->segments.count - 1;
    bool failed = s->failed;
    /* Empty segments need no copy budget. Always select one first in the worker. */
    uint32_t first = 0;
    if (background)
        for (uint32_t j = 0; j < limit; j++) {
            segment_entry *seg = &s->segments.entries[j];
            if (!seg->live && !seg->pending) {
                first = j;
                break;
            }
        }
    pthread_rwlock_unlock(&s->lock);
    if (failed)
        return RS_IO;
    /* Maintenance is serialized. The writer can only append entries. */
    for (uint32_t pos = first; pos < limit; pos++) {
        pthread_rwlock_rdlock(&s->lock);
        uint32_t i = s->segments.entries[pos].id;
        uint32_t end = s->segments.entries[pos].end;
        uint32_t refs = s->segments.entries[pos].live;
        uint64_t live = s->segments.entries[pos].measured;
        /* Even empty values need a Put header. A concurrent overwrite
         * can only make a skipped candidate cheaper on the next pass. */
        bool skip = !end || refs * rsi_span(PUT, 0) * 2 > end - SEG_HEADER ||
                    s->segments.entries[pos].pending;
        pthread_rwlock_unlock(&s->lock);
        if (skip)
            continue;
        rs_result e = RS_OK;
        if (refs) {
            bool stable = live != 0;
            e = measure(s, pos, i, end, refs, &live);
            if (e)
                return e;
            /* Defer the first measurement to a later tick and bound scan work. */
            if (background && !stable)
                return RS_NOT_FOUND;
            if (!worthwhile(s, end, live, refs))
                continue;
            pthread_rwlock_wrlock(&s->lock);
            if (i >= s->base.cut >> 32)
                e = rsi_checkpoint_locked(s, 0);
            pthread_rwlock_unlock(&s->lock);
            if (e)
                return e;
            e = walk_source(s, i, end, true, background, &live);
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
    rs_result e = compact(s, retired, false);
    pthread_mutex_unlock(&s->maintenance.serial);
    return e;
}

/* Sealed count bounds useful work. Stop on the first empty scan, error,
 * or elapsed budget. A single relocation is never interrupted mid-flight. */
static rs_result reclaim_tick(rs_store *s, uint32_t sealed) {
    enum { MAX_RETIRE = 16, BUDGET_NS = 8000000 };
    struct timespec start;
    if (clock_gettime(CLOCK_MONOTONIC, &start))
        return RS_IO;
    uint64_t rate = s->options.gc_bytes_per_second;
    if (rate) {
        maintenance_state *m = &s->maintenance;
        uint64_t ns = (uint64_t)start.tv_sec * 1000000000 + start.tv_nsec;
        uint64_t cap = rsi_span(PUT, s->format.max_value);
        if (cap < rate)
            cap = rate;
        if (!m->last_ns)
            m->credit = rate;
        else {
            uint64_t elapsed = ns - m->last_ns;
            uint64_t secs = elapsed / 1000000000;
            uint64_t earned =
                secs > cap / rate ? cap : secs * rate + (elapsed % 1000000000) * rate / 1000000000;
            if (earned) {
                m->credit += earned;
                if (m->credit > cap)
                    m->credit = cap;
            } else
                ns = m->last_ns;
        }
        m->last_ns = ns;
    }
    for (uint32_t i = 0; i < sealed && i < MAX_RETIRE; i++) {
        if (i) {
            struct timespec now;
            if (clock_gettime(CLOCK_MONOTONIC, &now))
                return RS_IO;
            if ((now.tv_sec - start.tv_sec) * 1000000000LL + now.tv_nsec - start.tv_nsec >=
                BUDGET_NS)
                break;
        }
        rs_result e = compact(s, NULL, true);
        if (e == RS_BUSY)
            return RS_OK;
        if (e)
            return e;
    }
    return RS_OK;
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
        uint32_t sealed = s->segments.count - 1;
        pthread_rwlock_unlock(&s->lock);
        if (!e && sealed)
            e = reclaim_tick(s, sealed);
        pthread_rwlock_wrlock(&s->lock);
        s->maintenance.error = e == RS_NOT_FOUND ? RS_OK : e;
        pthread_rwlock_unlock(&s->lock);
        pthread_mutex_unlock(&s->maintenance.serial);
        pthread_mutex_lock(&s->control);
    }
    pthread_mutex_unlock(&s->control);
    return NULL;
}
