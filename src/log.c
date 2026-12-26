#include "internal.h"
#include "log.h"
#include "manifest.h"
#include "budget.h"
#include "io.h"
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

_Static_assert(RIDSTORE_MAX_RECORD_SIZE > 0 && RIDSTORE_MAX_BATCH_MUTATIONS > 0,
               "limits must be positive");
_Static_assert(RIDSTORE_SEGMENT_SIZE <= UINT32_MAX &&
                   RIDSTORE_SEGMENT_SIZE >= 96ull + ((RIDSTORE_MAX_RECORD_SIZE + 7ull) & ~7ull) &&
                   RIDSTORE_SEGMENT_SIZE >= 96ull + 16ull * RIDSTORE_MAX_BATCH_MUTATIONS,
               "largest record must fit in an empty segment");

void rsi_segment_name(char path[32], uint32_t id) {
    snprintf(path, 32, "seg-%08x", id);
}
void rsi_segment_header(rs_store *s, uint32_t id, uint8_t *h) {
    memset(h, 0, SEG_HEADER);
    memcpy(h, "RIDSEG01", 8);
    rsi_set32(h + 8, 1);
    rsi_set32(h + 12, id);
    memcpy(h + 16, s->format.uuid, 16);
    rsi_set32(h + 32, s->format.capacity);
    rsi_set32(h + 60, rsi_crc(h, 60));
}

rs_result rsi_rotate(rs_store *s) {
    if (s->log.seg == UINT32_MAX)
        return RS_LIMIT;
    uint32_t id = s->log.seg + 1;
    uint32_t *ends = rsi_grow(s, s->log.ends, sizeof *ends * (size_t)id);
    if (!ends)
        return RS_NOMEM;
    s->log.ends = ends;
    if (s->log.seg) {
        if (rsi_flush(s->log.fd))
            return RS_IO;
        ends[s->log.seg - 1] = s->log.end;
    }
    ends[id - 1] = 0;
    char path[32];
    rsi_segment_name(path, id);
    int fd = openat(s->dir, path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        return RS_IO;
    uint8_t h[SEG_HEADER];
    rsi_segment_header(s, id, h);
    rs_result e = rsi_transfer(fd, h, sizeof h, 0, true);
    if (!e)
        e = rsi_flush(fd);
    if (!e)
        e = rsi_flush(s->dir);
    if (!e) {
        s->log.seg = id;
        e = rsi_install(s);
    }
    if (e) {
        close(fd);
        return e;
    }
    if (s->log.fd >= 0)
        close(s->log.fd);
    s->log.fd = fd;
    s->log.end = SEG_HEADER;
    return RS_OK;
}

rs_result rsi_drain(rs_store *s, bool sync) {
    if (s->failed)
        return RS_IO;
    rs_result e = RS_OK;
    if (s->log.buffered) {
        rs_test_point("buffer-write");
        e = rsi_transfer(s->log.fd, s->log.buffer, s->log.buffered, s->log.end - s->log.buffered,
                         true);
        if (!e) {
            s->log.buffered = 0;
            s->log.writes++;
        }
    }
    if (!e && sync)
        e = rsi_flush(s->log.fd);
    if (e)
        s->failed = true;
    return e;
}

rs_result rsi_append(rs_store *s, record r, const void *data, bool sync, uint64_t *addr) {
    if (s->failed)
        return RS_IO;
    size_t n = rsi_span(r.type, r.len);
    if (n > s->log.buffer_size || n > s->format.capacity - SEG_HEADER)
        return RS_LIMIT;
    if (n > s->format.capacity - s->log.end) {
        rs_result e = rsi_drain(s, false);
        if (!e)
            e = rsi_rotate(s);
        if (e) {
            s->failed = true;
            return e;
        }
    }
    if (n > s->log.buffer_size - s->log.buffered && rsi_drain(s, false))
        return RS_IO;
    if (!s->log.buffered)
        s->log.deadline = rsi_after_ms(s->options.flush_ms);
    uint8_t *p = s->log.buffer + s->log.buffered;
    uint64_t a = rsi_address(s->log.seg, s->log.end);
    rsi_encode(p, a, r, data);
    size_t h = rsi_header_size(r.type);
    if (r.len)
        memcpy(p + h, data, r.len);
    memset(p + h + r.len, 0, n - h - r.len);
    s->log.end += (uint32_t)n;
    s->log.buffered += n;
    if (addr)
        *addr = a;
    if (sync || s->log.buffered >= s->options.buffer_bytes) {
        rs_result e = rsi_drain(s, sync);
        if (e)
            return r.type == COMMIT ? RS_UNKNOWN : e;
    }
    return RS_OK;
}

rs_result rsi_log_pin(rs_store *s, uint64_t addr, record_pin *out) {
    uint32_t id = (uint32_t)(addr >> 32), off = (uint32_t)addr;
    if (!id || id > s->log.seg || off < SEG_HEADER || off % 8)
        return RS_CORRUPT;
    uint32_t end = id == s->log.seg ? s->log.end : s->log.ends[id - 1];
    if (off > end || end - off < HEADER)
        return RS_CORRUPT;
    int fd;
    if (id == s->log.seg) {
        /* Rotation may close the original as soon as we drop the lock.
         * The duplicate shares a file offset, so all I/O must stay positional. */
        fd = fcntl(s->log.fd, F_DUPFD_CLOEXEC, 0);
    } else {
        char path[32];
        rsi_segment_name(path, id);
        fd = openat(s->dir, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    }
    if (fd < 0)
        return RS_IO;
    *out = (record_pin){fd, end, addr};
    return RS_OK;
}

rs_result rsi_log_frame(const store_format *fmt, int fd, uint64_t addr, uint32_t end,
                        log_frame *out) {
    uint32_t off = (uint32_t)addr;
    if (off < SEG_HEADER || off % 8 || off > end || end > fmt->capacity)
        return RS_CORRUPT;
    uint32_t left = end - off;
    out->span = 0;
    if (left < 16)
        return RS_OK;
    uint8_t h[HEADER];
    rs_result e = rsi_transfer(fd, h, left < HEADER ? left : HEADER, off, false);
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
    if ((type == PUT && len > fmt->max_value) || (type == COMMIT && len / 16 > fmt->max_changes) ||
        bytes > fmt->capacity - off)
        return RS_CORRUPT;
    if (bytes <= left)
        out->span = (uint32_t)bytes;
    out->checksum = rsi_u32(h + 8);
    return RS_OK;
}
rs_result rsi_log_payload(int fd, uint64_t addr, const log_frame *frame, void *data) {
    uint32_t len = frame->rec.len;
    rs_result e =
        rsi_transfer(fd, data, len, (uint32_t)addr + rsi_header_size(frame->rec.type), false);
    if (!e && rsi_crc(data, len) != frame->checksum)
        return RS_CORRUPT;
    return e;
}
static rs_result put_header(const record_pin *pin, const store_format *fmt, uint64_t rid,
                            uint64_t bid, log_frame *frame) {
    rs_result e = rsi_log_frame(fmt, pin->fd, pin->addr, pin->end, frame);
    if (e)
        return e;
    if (!frame->span || frame->rec.type != PUT || frame->rec.arg != rid ||
        (bid && frame->rec.batch != bid))
        return RS_CORRUPT;
    return RS_OK;
}
rs_result rsi_log_read(const record_pin *pin, const store_format *fmt, uint64_t rid, void *buf,
                       size_t *len) {
    log_frame frame;
    rs_result e = put_header(pin, fmt, rid, 0, &frame);
    if (e)
        return e;
    size_t capacity = *len;
    *len = frame.rec.len;
    if (capacity < *len)
        return RS_SMALL;
    return rsi_log_payload(pin->fd, pin->addr, &frame, buf);
}
/* Offline replay may borrow the active fd. Earlier files require a private descriptor. */
rs_result rsi_log_verify_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t bid) {
    bool borrow = (addr >> 32) == s->log.seg;
    record_pin pin = {s->log.fd, s->log.end, addr};
    rs_result e = borrow ? RS_OK : rsi_log_pin(s, addr, &pin);
    if (e)
        return e;
    log_frame frame;
    e = put_header(&pin, &s->format, rid, bid, &frame);
    if (!e && (addr < s->base.cut || s->verify)) {
        size_t n = frame.rec.len;
        void *tmp = n ? rsi_alloc(s, 1, n) : NULL;
        e = n && !tmp ? RS_NOMEM : rsi_log_payload(pin.fd, addr, &frame, tmp);
        rsi_free(tmp);
    }
    if (!borrow)
        close(pin.fd);
    return e;
}
