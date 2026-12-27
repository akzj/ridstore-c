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

/* A short write may omit bytes, but cannot contradict fields already
 * present. Only the final, unsealed segment can reach this check. */
static rs_result check_short_tail(rs_store *s, uint64_t size) {
    uint32_t off = s->log.end, id = s->log.seg;
    uint64_t left = size - off;
    uint8_t h[HEADER] = {0};
    size_t n = left < sizeof h ? (size_t)left : sizeof h;
    rs_result e = rsi_transfer(s->log.fd, h, n, off, false);
    if (e)
        return e;
    if (n < SEAL_BYTES && !s->format.legacy_manifest && id != UINT32_MAX) {
        uint8_t seal[SEAL_BYTES];
        rsi_segment_seal(&s->format, id, off, seal);
        if (!memcmp(h, seal, n))
            return RS_OK;
    }
    /* Missing high bytes are zero for the smallest possible LE length.
     * Until a type byte arrives any legal record may match. */
    uint32_t len = rsi_u32(h);
    if (n <= 4) {
        for (uint32_t type = PUT; type <= RESERVE; type++)
            if (rsi_log_fits(&s->format, off, type, len))
                return RS_OK;
        return RS_CORRUPT;
    }
    uint32_t type = rsi_u32(h + 4);
    if (!rsi_log_fits(&s->format, off, type, len))
        return RS_CORRUPT;
    if (!len && rsi_u32(h + 8))
        return RS_CORRUPT;
    uint64_t batch = rsi_u64(h + 16);
    if (type == RESERVE) {
        if (n >= 24 && batch < s->ids.rid_high)
            return RS_CORRUPT;
    } else if (batch > s->ids.bid_high || (n >= 24 && !batch))
        return RS_CORRUPT;
    if (type == COMMIT && n > 24) {
        uint8_t next[8];
        rsi_set64(next, s->index.seq + 1);
        if (s->index.seq == UINT64_MAX || memcmp(h + 24, next, n - 24))
            return RS_CORRUPT;
    }
    if (type == PUT && rsi_u64(h + 24) > s->ids.rid_high)
        return RS_CORRUPT;
    /* scan already checked the CRC of any complete header. */
    if (left < HEADER + (uint64_t)len)
        return RS_OK;
    /* Only alignment padding is missing. The complete payload must verify. */
    log_frame frame = {.rec = {.type = type, .len = len}, .checksum = rsi_u32(h + 8)};
    void *data = rsi_alloc(&s->budget, 1, len);
    if (!data)
        return RS_NOMEM;
    e = rsi_log_payload(s->log.fd, rsi_address(id, off), &frame, data);
    rsi_free(data);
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
    rs_result e = check_short_tail(s, size);
    if (e)
        return e;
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
        bool writable = id >= witness && s->segments.count - pos <= 2 && !s->verify;
        uint64_t size;
        rs_result e = rsi_segment_open_file(s->dir, &s->format, id, writable, &s->log.fd, &size);
        if (e)
            return e;
        if (size > (uint64_t)s->format.capacity + (links ? SEAL_BYTES : 0) ||
            (s->format.legacy_manifest && id < witness && size != entry->end))
            return RS_CORRUPT;
        bool sealed = id <= s->format.legacy_last;
        if (history && links) {
            if (size < SEG_HEADER + SEAL_BYTES)
                return RS_CORRUPT;
            uint8_t h[SEAL_BYTES], want[SEAL_BYTES];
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
    /* The manifest now supplies actual record and batch limits. Protect
     * fixed buffers alongside the Channel without charging replay twice. */
    if (!s->verify &&
        (!rsi_budget_reserve_buffer(&s->budget, rsi_log_buffer_size(s)) ||
         !rsi_budget_reserve_buffer(&s->budget, rsi_commit_payload(s->format.max_changes))))
        return RS_NOMEM;
    uint32_t highest;
    e = rsi_segments_discover(&s->segments, &s->budget, s->dir, s->index.base.cut >> 32,
                              s->log.seg, &highest);
    /* Legacy manifests omit uninstalled successors. Check before replay
     * can truncate the active tail. For 04 the seal chain decides. */
    if (!e && s->format.legacy_manifest && highest > s->log.seg)
        e = check_orphan(s, highest);
    if (e)
        return e;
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
    if (highest > s->log.seg) {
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
