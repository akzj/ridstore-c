#include "engine/internal.h"
#include "engine/runtime.h"
#include "transaction/history.h"
#include "storage/log.h"
#include "mapping/backend.h"
#include "storage/manifest.h"
#include "base/io.h"
#include "storage/index.h"
#include "base/budget.h"
#include <fcntl.h>
#include <sys/stat.h>
#include <errno.h>
#include <unistd.h>

static rs_result replay_commit(rs_store *s, record r, uint64_t addr, const uint8_t *p) {
    if (r.arg != s->index.seq + 1)
        return RS_CORRUPT;
    uint64_t prev = 0;
    for (uint32_t i = 0; i < r.len; i += 16) {
        uint64_t id = rsi_u64(p + i), a = rsi_u64(p + i + 8);
        if (id <= prev || id > s->ids.rid_high || a >= addr)
            return RS_CORRUPT;
        prev = id;
        if (a) {
            rs_result e = rsi_log_verify_put(s, a, id, r.batch);
            if (e)
                return e;
        }
    }
    /* The last crash may have left both an active and a frozen delta. */
    if (s->index.active.used + r.len / 16 > 2ull * s->format.delta_limit)
        return RS_CORRUPT;
    rs_result e = rsi_index_reserve(s, r.len / 16);
    if (!e)
        rsi_mapping_apply(&s->index, p, r.len);
    return e;
}

static rs_result scan(rs_store *s, uint32_t id, uint64_t size, bool links, bool *sealed) {
    uint32_t end = size > s->format.capacity ? s->format.capacity : (uint32_t)size;
    uint32_t off = SEG_HEADER;
    if (id == s->index.base.cut >> 32 && (uint32_t)s->index.base.cut > end)
        return RS_CORRUPT;
    if (!s->verify && id == s->index.base.cut >> 32)
        off = (uint32_t)s->index.base.cut;
    s->log.end = end;
    while (off < size) {
        /* Only interpret a link at a frame boundary, never inside a value. */
        if (links && size - off == SEAL_BYTES) {
            uint8_t got[SEAL_BYTES], want[SEAL_BYTES];
            rs_result e = rsi_transfer(s->log.fd, got, sizeof got, off, false);
            if (e)
                return e;
            rsi_segment_seal(&s->format, id, off, want);
            if (!memcmp(got, want, sizeof got)) {
                if (id == UINT32_MAX)
                    return RS_CORRUPT;
                *sealed = true;
                break;
            }
            if (size > end || !memcmp(got + 4, "SEAL", 4))
                return RS_CORRUPT;
        }
        if (size - off < SEAL_BYTES)
            break;
        if (end - off < SEAL_BYTES)
            return RS_CORRUPT;
        uint64_t addr = rsi_address(id, off);
        log_frame frame;
        rs_result e = rsi_log_frame(&s->format, s->log.fd, addr, end, &frame);
        if (e)
            return e;
        if (!frame.span)
            break;
        record r = frame.rec;
        uint32_t type = r.type;
        uint8_t *data = r.len ? rsi_alloc(&s->budget, 1, r.len) : NULL;
        if (r.len && !data)
            return RS_NOMEM;
        e = rsi_log_payload(s->log.fd, addr, &frame, data);
        if (!e && addr < s->index.base.cut) {
            if (addr + frame.span > s->index.base.cut)
                e = RS_CORRUPT;
        } else if (!e && type == RESERVE) {
            if (r.batch < s->ids.rid_high || r.arg < s->ids.bid_high)
                e = RS_CORRUPT;
            s->ids.rid_high = r.batch;
            s->ids.bid_high = r.arg;
        } else if (!e) {
            if (r.batch > s->ids.bid_high || (type == PUT && r.arg > s->ids.rid_high))
                e = RS_CORRUPT;
            if (!e && type == COMMIT)
                e = replay_commit(s, r, addr, data);
            if (!e && (type == COMMIT || type == ABORT))
                rsi_remember(s, r.batch, type == COMMIT ? r.arg : 0);
        }
        rsi_free(data);
        if (e)
            return e;
        off += (uint32_t)frame.span;
    }
    s->log.end = off;
    return RS_OK;
}

/* An unpublished successor can contain at most the header. Never
 * discard data just because its predecessor has lost a link. */
static rs_result check_orphan(rs_store *s, uint32_t id) {
    char path[32];
    rsi_segment_name(path, id);
    int fd = openat(s->dir, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0)
        return RS_IO;
    struct stat st;
    rs_result e = fstat(fd, &st) ? RS_IO : RS_OK;
    if (!e && (!S_ISREG(st.st_mode) || st.st_size > SEG_HEADER))
        e = RS_CORRUPT;
    if (!e && st.st_size) {
        uint8_t h[SEG_HEADER], want[SEG_HEADER];
        rsi_segment_header(&s->format, id, want);
        e = rsi_transfer(fd, h, st.st_size, 0, false);
        if (!e && memcmp(h, want, st.st_size))
            e = RS_CORRUPT;
    }
    close(fd);
    return e;
}

static rs_result finish_tail(rs_store *s, uint32_t remaining, uint64_t size) {
    /* A complete suffix can disappear without leaving a malformed frame.
     * Check an independent caller watermark before any tail repair or cleanup. */
    if (s->index.seq < s->options.minimum_commit_seq)
        return RS_CORRUPT;
    if (remaining > 2)
        return RS_CORRUPT;
    if (remaining == 2) {
        rs_result e = check_orphan(s, s->log.seg + 1);
        if (e)
            return e;
        s->segments.count--;
    }
    if (s->log.end == size)
        return RS_OK;
    if (s->verify || (size > s->format.capacity && size - s->log.end >= SEAL_BYTES))
        return RS_CORRUPT;
    return ftruncate(s->log.fd, s->log.end) ? RS_IO : RS_OK;
}

static rs_result recover_segments(rs_store *s) {
    uint32_t witness = s->log.seg, cut = s->index.base.cut >> 32;
    for (uint32_t pos = 0; pos < s->segments.count; pos++) {
        segment_entry *entry = &s->segments.entries[pos];
        uint32_t id = entry->id;
        bool history = id < cut;
        bool links = id > s->format.legacy_last && !s->format.legacy_manifest;
        s->log.seg = id;
        if (id == cut) {
            /* All earlier lengths are now known for snapshot validation. */
            rs_result e = rsi_index_open(s);
            if (e)
                return e;
        }
        char path[32];
        rsi_segment_name(path, id);
        int mode = id >= witness && s->segments.count - pos <= 2 && !s->verify ? O_RDWR : O_RDONLY;
        s->log.fd = openat(s->dir, path, mode | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
        if (s->log.fd < 0)
            return errno == ENOENT ? RS_CORRUPT : RS_IO;
        struct stat st;
        if (fstat(s->log.fd, &st))
            return RS_IO;
        if (!S_ISREG(st.st_mode) || st.st_size < SEG_HEADER)
            return RS_CORRUPT;
        uint64_t size = st.st_size;
        if (size > (uint64_t)s->format.capacity + (links ? SEAL_BYTES : 0) ||
            (s->format.legacy_manifest && id < witness && size != entry->end))
            return RS_CORRUPT;
        uint8_t h[SEG_HEADER], want[SEG_HEADER];
        rsi_segment_header(&s->format, id, want);
        rs_result e = rsi_transfer(s->log.fd, h, sizeof h, 0, false);
        if (e)
            return e;
        if (memcmp(h, want, sizeof h))
            return RS_CORRUPT;
        bool sealed = id <= s->format.legacy_last;
        if (history && links) {
            if (size < SEG_HEADER + SEAL_BYTES)
                return RS_CORRUPT;
            size -= SEAL_BYTES;
            rsi_segment_seal(&s->format, id, (uint32_t)size, want);
            e = rsi_transfer(s->log.fd, h, SEAL_BYTES, size, false);
            if (e)
                return e;
            if (memcmp(h, want, SEAL_BYTES))
                return RS_CORRUPT;
            sealed = true;
        }
        if (sealed && size % 8)
            return RS_CORRUPT;
        bool scan_links = links && !history;
        if (!history || s->verify) {
            e = scan(s, id, size, scan_links, &sealed);
            if (e)
                return e;
            if (sealed && size - s->log.end != (scan_links ? SEAL_BYTES : 0))
                return RS_CORRUPT;
        } else
            s->log.end = (uint32_t)size;
        if (!sealed)
            return id < witness ? RS_CORRUPT : finish_tail(s, s->segments.count - pos, size);
        /* A process death can leave a complete seal in cache before
         * fsync returns. Only the final link may still be unsynced,
         * since the next rotation cannot begin until publication. */
        if (!s->verify && links && id >= witness && s->segments.count - pos == 2 &&
            rsi_flush(s->log.fd))
            return RS_IO;
        entry->end = s->log.end;
        close(s->log.fd);
        s->log.fd = -1;
    }
    return RS_CORRUPT;
}

rs_result rsi_recovery_open(rs_store *s, bool create) {
    if (create) {
        rs_result e = rsi_random_id(s->format.uuid);
        if (e)
            return e;
        s->format.capacity = RIDSTORE_SEGMENT_SIZE;
        s->index.base.cut = rsi_address(1, SEG_HEADER);
        s->format.delta_limit = RIDSTORE_DELTA_LIMIT;
        s->format.max_value = RIDSTORE_MAX_RECORD_SIZE;
        s->format.max_changes = RIDSTORE_MAX_BATCH_MUTATIONS;
        return rsi_rotate(s);
    }
    rs_result e = rsi_manifest_load(s);
    if (e)
        return e;
    if (!s->format.legacy_manifest) {
        e = rsi_segments_discover(&s->segments, &s->budget, s->dir, s->index.base.cut >> 32,
                                  s->log.seg);
        if (e)
            return e;
    }
    uint32_t highest = s->segments.entries[s->segments.count - 1].id;
    e = recover_segments(s);
    if (e)
        return e;
    if (s->verify)
        return rsi_index_verify(s);
    /* The previous process may have stopped just after renaming CURRENT.
     * Persist that directory entry before unlinking any older dependencies. */
    if (rsi_flush(s->log.fd) || rsi_flush(s->dir))
        return RS_IO;
    s->ids.rid = s->ids.rid_high;
    s->ids.bid = s->ids.bid_high;
    if (s->format.legacy_manifest)
        e = rsi_segments_cleanup_legacy(&s->segments, s->dir, s->log.seg);
    if (e)
        return e;
    e = rsi_backend_cleanup(&s->index);
    if (e)
        return e;
    if (unlinkat(s->dir, "CURRENT.tmp", 0) && errno != ENOENT)
        return RS_IO;
    if (highest > s->log.seg || (s->format.legacy_manifest && s->log.seg < UINT32_MAX)) {
        char path[32];
        rsi_segment_name(path, s->log.seg + 1);
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    e = rsi_flush(s->dir);
    if (!e && s->format.legacy_manifest) {
        e = rsi_install(s, &s->index.base);
        if (!e)
            s->format.legacy_manifest = false;
    }
    return e;
}
