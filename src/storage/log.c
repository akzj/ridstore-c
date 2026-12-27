#include "base/deadline.h"
#include "engine/internal.h"
#include "storage/log.h"
#include "storage/flusher.h"
#include "storage/manifest.h"
#include "base/budget.h"
#include "base/io.h"
#include <unistd.h>

_Static_assert(RIDSTORE_MAX_RECORD_SIZE > 0 && RIDSTORE_MAX_BATCH_MUTATIONS > 0,
               "limits must be positive");
_Static_assert(RIDSTORE_SEGMENT_SIZE <= UINT32_MAX &&
                   RIDSTORE_SEGMENT_SIZE >= 96ull + ((RIDSTORE_MAX_RECORD_SIZE + 7ull) & ~7ull) &&
                   RIDSTORE_SEGMENT_SIZE >= 96ull + 16ull * RIDSTORE_MAX_BATCH_MUTATIONS,
               "largest record must fit in an empty segment");

size_t rsi_log_buffer_size(const rs_store *s) {
    size_t put = rsi_span(PUT, s->format.max_value);
    size_t commit = rsi_span(COMMIT, rsi_commit_payload(s->format.max_changes));
    size_t largest = put > commit ? put : commit;
    return s->options.buffer_bytes > largest ? s->options.buffer_bytes : largest;
}

rs_result rsi_rotate(rs_store *s) {
    /* No topology or I/O changes until the successor fits in memory.
     * A rejected append must not poison earlier, still pending commits. */
    if (s->log.seg == UINT32_MAX)
        return RS_LIMIT;
    uint32_t id = s->log.seg + 1;
    rs_result reserved = rsi_segments_reserve(&s->segments, &s->budget, s->segments.count + 1);
    if (reserved)
        return reserved;
    int fd = -1;
    bool rotate = s->log.seg != 0;
    /* The successor must be durable before a link to it can survive.
     * Do not expose intermediate topology to readers or new checkpoints. */
    if (rotate) {
        rs_result e = rsi_drain(s, false);
        if (e)
            return e;
        rsi_writer_io_begin(s);
    }
    rs_result e = rotate ? rsi_flusher_wait(s) : RS_OK;
    if (!e)
        e = rsi_segment_create(s->dir, &s->format, id, &fd);
    if (rotate) {
        if (!e) {
            uint8_t seal[SEAL_BYTES];
            rsi_segment_seal(&s->format, s->log.seg, s->log.end, seal);
            rs_test_point("before-seal");
            e = rsi_transfer(s->log.fd, seal, sizeof seal, s->log.end, true);
            if (!e)
                e = rsi_flush(s->log.fd);
            if (!e)
                rs_test_point("after-seal");
        }
        rsi_writer_io_end(s);
        if (!e)
            s->log.synced_end = rsi_address(s->log.seg, s->log.end);
        if (rsi_failed(s))
            e = RS_IO;
        /* The successor name or a partial seal may now be on disk. */
        if (e)
            rsi_fail(s, e);
    }
    if (e) {
        if (fd >= 0)
            close(fd);
        return e;
    }
    if (rotate) {
        s->segments.entries[s->segments.count - 1].end = s->log.end;
        close(s->log.fd);
    }
    s->log.seg = id;
    rsi_segment_append(&s->segments, id, 0);
    s->log.fd = fd;
    s->log.end = SEG_HEADER;
    return rotate ? RS_OK : rsi_install(s, &s->index.base);
}

static rs_result rsi_log_transfer(const log_state *log, bool sync) {
    if (log->buffered) {
        rs_test_point("buffer-write");
        rs_result e =
            rsi_transfer(log->fd, log->buffer, log->buffered, log->end - log->buffered, true);
        rs_test_point("buffer-write-end");
        if (e)
            return e;
    }
    return sync ? rsi_flush(log->fd) : RS_OK;
}

static rs_result rsi_log_complete(rs_store *s, rs_result e) {
    if (e)
        rsi_fail(s, e);
    else if (s->log.buffered) {
        s->log.buffered = 0;
        s->log.writes++;
    }
    return e;
}

rs_result rsi_drain(rs_store *s, bool sync) {
    if (rsi_failed(s))
        return RS_IO;
    if (sync && rsi_flusher_wait(s))
        return rsi_log_complete(s, RS_IO);
    rs_result e = rsi_log_transfer(&s->log, sync);
    if (!e && sync)
        s->log.synced_end = rsi_address(s->log.seg, s->log.end);
    return rsi_log_complete(s, e);
}

rs_result rsi_write_tail(rs_store *s) {
    if (s->maintenance.building)
        return rsi_drain(s, false);
    if (rsi_failed(s))
        return RS_IO;
    if (!s->log.buffered)
        return RS_OK;
    rsi_writer_io_begin(s);
    rs_result e = rsi_log_transfer(&s->log, false);
    rs_test_point("tail-wait");
    rsi_writer_io_end(s);
    return rsi_log_complete(s, e);
}

rs_result rsi_append(rs_store *s, record r, record_payload data, bool sync, uint64_t *addr) {
    if (rsi_failed(s))
        return RS_IO;
    size_t n = rsi_span(r.type, r.len);
    if (n > s->log.buffer_size || n > s->format.capacity - SEG_HEADER)
        return RS_LIMIT;
    if (n > s->format.capacity - s->log.end) {
        rs_result e = rsi_rotate(s);
        if (e)
            return e;
    }
    if (n > s->log.buffer_size - s->log.buffered && rsi_drain(s, false))
        return RS_IO;
    if (!s->log.buffered)
        s->log.deadline = rsi_after_ms(s->options.flush_ms);
    uint8_t *p = s->log.buffer + s->log.buffered;
    uint64_t a = rsi_address(s->log.seg, s->log.end);
    if (r.type == PUT)
        rs_test_point("put-encode-start");
    rsi_encode(p, a, r, data);
    if (r.type == PUT)
        rs_test_point("put-encode-end");
    size_t h = rsi_header_size(r.type);
    if (r.len) {
        rs_test_point("append-copy-start");
        memcpy(p + h, data.bytes, r.len);
        rs_test_point("append-copy-end");
    }
    memset(p + h + r.len, 0, n - h - r.len);
    s->log.end += (uint32_t)n;
    s->log.buffered += n;
    if (addr)
        *addr = a;
    /* Put threshold writes belong to the Writer after Batch pins the address. */
    if (sync || (r.type != PUT && s->log.buffered >= s->options.buffer_bytes)) {
        rs_result e = rsi_drain(s, sync);
        if (e)
            return r.type == COMMIT ? RS_UNKNOWN : e;
    }
    return RS_OK;
}

bool rsi_log_fits(const store_format *fmt, uint32_t off, uint32_t type, uint32_t len) {
    if (type < PUT || type > RESERVE || off > fmt->capacity ||
        rsi_span(type, len) > fmt->capacity - off)
        return false;
    if (type == PUT)
        return len <= fmt->max_value;
    if (type == COMMIT)
        return len && !(len % CHANGE_BYTES) && len / CHANGE_BYTES <= fmt->max_changes;
    return !len;
}

/* Get may fetch a bounded payload prefix alongside the header. Scanners
 * request just the header and retain the same framing and CRC checks. */
static rs_result read_frame(const store_format *fmt, int fd, uint64_t addr, uint32_t end,
                            log_frame *out, uint8_t *h, size_t wanted) {
    uint32_t off = (uint32_t)addr;
    if (off < SEG_HEADER || off % 8 || off > end || end > fmt->capacity)
        return RS_CORRUPT;
    uint32_t left = end - off;
    out->span = 0;
    if (left < 16)
        return RS_OK;
    rs_result e = rsi_transfer(fd, h, left < wanted ? left : wanted, off, false);
    if (e)
        return e;
    uint32_t type = rsi_u32(h + 4);
    if (type < PUT || type > RESERVE)
        return RS_CORRUPT;
    if (left < rsi_header_size(type))
        return RS_OK;
    e = rsi_decode(h, addr, &out->rec);
    if (e)
        return e;
    uint32_t len = out->rec.len;
    uint64_t bytes = rsi_span(type, len);
    if (!rsi_log_fits(fmt, off, type, len))
        return RS_CORRUPT;
    if (bytes <= left)
        out->span = (uint32_t)bytes;
    out->checksum = rsi_u32(h + 8);
    return RS_OK;
}
rs_result rsi_log_frame(const store_format *fmt, int fd, uint64_t addr, uint32_t end,
                        log_frame *out) {
    uint8_t h[HEADER];
    return read_frame(fmt, fd, addr, end, out, h, sizeof h);
}

static rs_result finish_payload(int fd, uint64_t addr, const log_frame *frame, void *data,
                                size_t copied) {
    uint32_t len = frame->rec.len;
    if (copied < len) {
        off_t off = (off_t)(uint32_t)addr + rsi_header_size(frame->rec.type) + copied;
        rs_result e = rsi_transfer(fd, (uint8_t *)data + copied, len - copied, off, false);
        if (e)
            return e;
    }
    return rsi_crc(data, len) == frame->checksum ? RS_OK : RS_CORRUPT;
}

rs_result rsi_log_payload(int fd, uint64_t addr, const log_frame *frame, void *data) {
    return finish_payload(fd, addr, frame, data, 0);
}

static rs_result put_header(const record_pin *pin, const store_format *fmt, uint64_t rid,
                            uint64_t bid, log_frame *frame, uint8_t *header, size_t wanted) {
    rs_result e = read_frame(fmt, pin->fd, pin->addr, pin->end, frame, header, wanted);
    if (e)
        return e;
    if (!frame->span || frame->rec.type != PUT || frame->rec.arg != rid ||
        (bid && frame->rec.batch != bid))
        return RS_CORRUPT;
    return RS_OK;
}
rs_result rsi_log_read(const record_pin *pin, const store_format *fmt, uint64_t rid, void *buf,
                       size_t *len) {
    enum { PREFIX_BYTES = 256 };
    uint8_t scratch[HEADER + PREFIX_BYTES];
    size_t prefix = *len < PREFIX_BYTES ? *len : PREFIX_BYTES;
    log_frame frame;
    rs_result e = put_header(pin, fmt, rid, 0, &frame, scratch, HEADER + prefix);
    if (e)
        return e;
    size_t capacity = *len;
    *len = frame.rec.len;
    if (capacity < *len)
        return RS_SMALL;
    /* A complete PUT frame guarantees these bytes were in the bounded read.
     * Never expose padding, adjacent records or partial values on RS_SMALL. */
    size_t copied = *len < prefix ? *len : prefix;
    if (copied)
        memcpy(buf, scratch + HEADER, copied);
    return finish_payload(pin->fd, pin->addr, &frame, buf, copied);
}
/* Offline replay may borrow the active fd. Earlier files require a private descriptor. */
rs_result rsi_log_verify_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t bid) {
    bool borrow = (addr >> 32) == s->log.seg;
    record_pin pin = {.fd = s->log.fd, .end = s->log.end, .addr = addr};
    rs_result e = borrow ? RS_OK : rsi_segment_open(&s->segments, s->dir, &s->log, addr, &pin);
    if (e)
        return e;
    log_frame frame;
    uint8_t h[HEADER];
    e = put_header(&pin, &s->format, rid, bid, &frame, h, sizeof h);
    if (!e && (addr < s->index.base.cut || s->verify)) {
        size_t n = frame.rec.len;
        void *tmp = n ? rsi_alloc(&s->budget, 1, n) : NULL;
        e = n && !tmp ? RS_NOMEM : rsi_log_payload(pin.fd, addr, &frame, tmp);
        rsi_free(tmp);
    }
    if (!borrow)
        close(pin.fd);
    return e;
}
