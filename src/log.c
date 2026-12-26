#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

_Static_assert(RIDSTORE_MAX_RECORD_SIZE > 0 && RIDSTORE_MAX_BATCH_MUTATIONS > 0,
               "limits must be positive");
_Static_assert(RIDSTORE_SEGMENT_SIZE <= UINT32_MAX &&
                   RIDSTORE_SEGMENT_SIZE >= 96ull + ((RIDSTORE_MAX_RECORD_SIZE + 7ull) & ~7ull) &&
                   RIDSTORE_SEGMENT_SIZE >= 96ull + 16ull * RIDSTORE_MAX_BATCH_MUTATIONS,
               "largest record must fit in an empty segment");

rs_result transfer(int fd, void *buf, size_t n, off_t off, bool write_mode) {
    uint8_t *p = buf;
    while (n) {
        if (rs_test_fail(write_mode ? "write" : "read"))
            return RS_IO;
        size_t count = n;
        if (rs_test_fail("short"))
            count = 1;
        if (rs_test_fail("interrupt")) {
            errno = EINTR;
            continue;
        }
        ssize_t k = write_mode ? pwrite(fd, p, count, off) : pread(fd, p, count, off);
        if (k < 0 && errno == EINTR)
            continue;
        if (k < 0)
            return RS_IO;
        if (!k)
            return write_mode ? RS_IO : RS_CORRUPT;
        n -= (size_t)k;
        p += k;
        off += k;
    }
    return RS_OK;
}
rs_result flush(int fd) {
    if (rs_test_fail("sync"))
        return RS_IO;
    while (fsync(fd) < 0)
        if (errno != EINTR)
            return RS_IO;
    return RS_OK;
}
static void name(char path[32], uint32_t id) {
    snprintf(path, 32, "seg-%08x", id);
}
static void segment_header(rs_store *s, uint32_t id, uint8_t *h) {
    memset(h, 0, SEG_HEADER);
    memcpy(h, "RIDSEG01", 8);
    set32(h + 8, 1);
    set32(h + 12, id);
    memcpy(h + 16, s->uuid, 16);
    set32(h + 32, s->capacity);
    set32(h + 60, crc(h, 60));
}

/* CURRENT has a sealed end per segment. Zero denotes retired or active. */
rs_result install(rs_store *s) {
    size_t n = 88 + 4ull * s->seg;
    uint8_t *p = rs_alloc(s, 1, n);
    if (!p)
        return RS_NOMEM;
    memcpy(p, "RIDLOG02", 8);
    memcpy(p + 8, s->uuid, 16);
    set32(p + 24, s->capacity);
    set32(p + 28, s->max_value);
    set32(p + 32, s->max_changes);
    set32(p + 36, s->seg);
    set32(p + 40, s->delta_limit);
    set64(p + 44, s->generation);
    set64(p + 52, s->covered);
    set64(p + 60, s->cut);
    set64(p + 68, s->base_rid);
    set64(p + 76, s->base_bid);
    for (uint32_t i = 0; i < s->seg; i++)
        set32(p + 84 + 4ull * i, s->ends[i]);
    set32(p + n - 4, crc(p, n - 4));
    int fd = openat(s->dir, "CURRENT.tmp", O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
    rs_result e = fd < 0 ? RS_IO : transfer(fd, p, n, 0, true);
    rs_free(p);
    if (!e)
        e = flush(fd);
    if (fd >= 0 && close(fd))
        e = RS_IO;
    if (!e)
        rs_test_point("before-install");
    if (!e && rs_test_fail("rename"))
        e = RS_IO;
    if (!e && renameat(s->dir, "CURRENT.tmp", s->dir, "CURRENT"))
        e = RS_IO;
    if (!e)
        rs_test_point("after-rename");
    return e ? e : flush(s->dir);
}

static rs_result load(rs_store *s) {
    int fd = openat(s->dir, "CURRENT", O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
        return RS_IO;
    struct stat st;
    uint8_t h[84];
    rs_result e = fstat(fd, &st) ? RS_IO : transfer(fd, h, sizeof h, 0, false);
    if (!e) {
        s->seg = u32(h + 36);
        if (memcmp(h, "RIDLOG02", 8) || !s->seg || st.st_size != 88 + 4 * (off_t)s->seg)
            e = RS_CORRUPT;
    }
    size_t n = 88 + 4ull * s->seg;
    uint8_t *p = NULL;
    if (!e && !(p = rs_alloc(s, 1, n)))
        e = RS_NOMEM;
    if (!e)
        e = transfer(fd, p, n, 0, false);
    close(fd);
    if (!e && crc(p, n - 4) != u32(p + n - 4))
        e = RS_CORRUPT;
    if (!e) {
        memcpy(s->uuid, p + 8, 16);
        s->capacity = u32(p + 24);
        s->max_value = u32(p + 28);
        s->max_changes = u32(p + 32);
        s->delta_limit = u32(p + 40);
        s->generation = u64(p + 44);
        s->seq = s->covered = u64(p + 52);
        s->cut = u64(p + 60);
        s->rid_high = s->base_rid = u64(p + 68);
        s->bid_high = s->base_bid = u64(p + 76);
        if (!s->max_changes || !s->max_value || s->delta_limit < s->max_changes ||
            !(s->cut >> 32) || s->cut >> 32 > s->seg || (uint32_t)s->cut < SEG_HEADER ||
            s->cut % 8 || (!s->generation && (s->covered || s->cut != address(1, SEG_HEADER))) ||
            96 + 16ull * s->max_changes > s->capacity ||
            SEG_HEADER + span(PUT, s->max_value) > s->capacity)
            e = RS_CORRUPT;
        else if (s->max_value > RIDSTORE_MAX_RECORD_SIZE ||
                 s->max_changes > RIDSTORE_MAX_BATCH_MUTATIONS ||
                 s->delta_limit > RIDSTORE_DELTA_LIMIT)
            e = RS_INCOMPATIBLE;
    }
    if (!e && !(s->ends = rs_alloc(s, s->seg, sizeof *s->ends)))
        e = RS_NOMEM;
    if (!e) {
        for (uint32_t i = 0; i < s->seg; i++)
            s->ends[i] = u32(p + 84 + 4ull * i);
        if (s->ends[s->seg - 1])
            e = RS_CORRUPT;
    }
    rs_free(p);
    return e;
}

static rs_result rotate(rs_store *s) {
    if (s->seg == UINT32_MAX)
        return RS_LIMIT;
    uint32_t id = s->seg + 1;
    uint32_t *ends = rs_grow(s, s->ends, sizeof *ends * (size_t)id);
    if (!ends)
        return RS_NOMEM;
    s->ends = ends;
    if (s->seg) {
        if (flush(s->fd))
            return RS_IO;
        ends[s->seg - 1] = s->end;
    }
    ends[id - 1] = 0;
    char path[32];
    name(path, id);
    int fd = openat(s->dir, path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        return RS_IO;
    uint8_t h[SEG_HEADER];
    segment_header(s, id, h);
    rs_result e = transfer(fd, h, sizeof h, 0, true);
    if (!e)
        e = flush(fd);
    if (!e)
        e = flush(s->dir);
    if (!e) {
        s->seg = id;
        e = install(s);
    }
    if (e) {
        close(fd);
        return e;
    }
    if (s->fd >= 0)
        close(s->fd);
    s->fd = fd;
    s->end = SEG_HEADER;
    return RS_OK;
}

rs_result drain(rs_store *s, bool sync) {
    if (s->failed)
        return RS_IO;
    rs_result e = RS_OK;
    if (s->buffered) {
        rs_test_point("buffer-write");
        e = transfer(s->fd, s->buffer, s->buffered, s->end - s->buffered, true);
        if (!e) {
            s->buffered = 0;
            s->writes++;
        }
    }
    if (!e && sync)
        e = flush(s->fd);
    if (e)
        s->failed = true;
    return e;
}

rs_result append(rs_store *s, record r, const void *data, bool sync, uint64_t *addr) {
    if (s->failed)
        return RS_IO;
    size_t n = span(r.type, r.len);
    if (n > s->buffer_size || n > s->capacity - SEG_HEADER)
        return RS_LIMIT;
    if (n > s->capacity - s->end) {
        rs_result e = drain(s, false);
        if (!e)
            e = rotate(s);
        if (e) {
            s->failed = true;
            return e;
        }
    }
    if (n > s->buffer_size - s->buffered && drain(s, false))
        return RS_IO;
    if (!s->buffered)
        s->deadline = after_ms(s->options.flush_ms);
    uint8_t *p = s->buffer + s->buffered;
    uint64_t a = address(s->seg, s->end);
    encode(p, a, r, data);
    size_t h = header_size(r.type);
    if (r.len)
        memcpy(p + h, data, r.len);
    memset(p + h + r.len, 0, n - h - r.len);
    s->end += (uint32_t)n;
    s->buffered += n;
    if (addr)
        *addr = a;
    if (sync || s->buffered >= s->options.buffer_bytes) {
        rs_result e = drain(s, sync);
        if (e)
            return r.type == COMMIT ? RS_UNKNOWN : e;
    }
    return RS_OK;
}

static rs_result get_record(rs_store *s, uint64_t addr, uint64_t rid, uint64_t bid, void *buf,
                            size_t *len, bool pin) {
    uint32_t id = (uint32_t)(addr >> 32), off = (uint32_t)addr;
    uint32_t end = id && id <= s->seg ? (id == s->seg ? s->end : s->ends[id - 1]) : 0;
    int fd = s->fd;
    rs_result err = RS_OK;
    bool owned = pin || id != s->seg;
    if (!id || off < SEG_HEADER || off % 8 || off > end || end - off < HEADER)
        err = RS_CORRUPT;
    else if (owned) {
        char path[32];
        name(path, id);
        fd = openat(s->dir, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0)
            err = RS_IO;
    }
    if (pin)
        pthread_rwlock_unlock(&s->lock);
    if (err)
        return err;
    if (pin)
        rs_test_point("reader-pinned");
    uint8_t h[HEADER];
    record r;
    rs_result e = transfer(fd, h, sizeof h, off, false);
    if (!e)
        e = decode(h, addr, &r);
    if (!e && (r.type != PUT || r.arg != rid || (bid && r.batch != bid) || r.len > s->max_value ||
               span(PUT, r.len) > end - off))
        e = RS_CORRUPT;
    if (!e && len) {
        if (*len < r.len)
            e = RS_SMALL;
        *len = r.len;
    }
    /* References across a checkpoint can point before the replay cut. */
    if (!e && !len && (addr < s->cut || s->verify)) {
        uint8_t *tmp = r.len ? rs_alloc(s, 1, r.len) : NULL;
        if (r.len && !tmp)
            e = RS_NOMEM;
        if (!e)
            e = transfer(fd, tmp, r.len, off + HEADER, false);
        if (!e && crc(tmp, r.len) != u32(h + 8))
            e = RS_CORRUPT;
        rs_free(tmp);
    }
    if (!e && len) {
        e = transfer(fd, buf, r.len, off + HEADER, false);
        if (!e && crc(buf, r.len) != u32(h + 8))
            e = RS_CORRUPT;
    }
    if (owned)
        close(fd);
    return e;
}

rs_result read_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t bid, void *buf, size_t *len) {
    return get_record(s, addr, rid, bid, buf, len, false);
}
rs_result pinned_get(rs_store *s, uint64_t addr, uint64_t rid, void *buf, size_t *len) {
    return get_record(s, addr, rid, 0, buf, len, true);
}

static rs_result scan(rs_store *s, uint32_t id, uint32_t end) {
    uint32_t off = SEG_HEADER;
    if (id == s->cut >> 32 && (uint32_t)s->cut > end)
        return RS_CORRUPT;
    if (!s->verify) {
        if (id < s->cut >> 32)
            return RS_OK;
        if (id == s->cut >> 32)
            off = (uint32_t)s->cut;
    }
    s->end = end;
    while (off < end) {
        uint32_t left = end - off;
        if (left < 16)
            break;
        uint8_t h[HEADER];
        rs_result e = transfer(s->fd, h, left < HEADER ? left : HEADER, off, false);
        if (e)
            return e;
        uint32_t type = u32(h + 4);
        if (type < PUT || type > RESERVE)
            return RS_CORRUPT;
        if (left < header_size(type))
            break;
        uint64_t addr = address(id, off);
        record r;
        e = decode(h, addr, &r);
        if (e)
            return e;
        if ((type == PUT && r.len > s->max_value) ||
            (type == COMMIT && r.len / 16 > s->max_changes) ||
            span(type, r.len) > s->capacity - off)
            return RS_CORRUPT;
        if (span(type, r.len) > left)
            break;
        uint8_t *data = r.len ? rs_alloc(s, 1, r.len) : NULL;
        if (r.len && !data)
            return RS_NOMEM;
        e = transfer(s->fd, data, r.len, off + header_size(type), false);
        if (!e && crc(data, r.len) != u32(h + 8))
            e = RS_CORRUPT;
        if (!e && addr < s->cut) {
            if (addr + span(type, r.len) > s->cut)
                e = RS_CORRUPT;
        } else if (!e && type == RESERVE) {
            if (r.batch < s->rid_high || r.arg < s->bid_high)
                e = RS_CORRUPT;
            s->rid_high = r.batch;
            s->bid_high = r.arg;
        } else if (!e) {
            if (r.batch > s->bid_high || (type == PUT && r.arg > s->rid_high))
                e = RS_CORRUPT;
            if (!e && type == COMMIT)
                e = replay_commit(s, r, addr, data);
        }
        rs_free(data);
        if (e)
            return e;
        off += (uint32_t)span(type, r.len);
    }
    if (off != end) {
        if (id != s->seg || s->verify)
            return RS_CORRUPT;
        if (ftruncate(s->fd, off))
            return RS_IO;
    }
    s->end = off;
    return RS_OK;
}

rs_result log_start(rs_store *s, bool create) {
    if (create) {
        int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
        if (fd < 0)
            return RS_IO;
        ssize_t n = read(fd, s->uuid, 16);
        close(fd);
        if (n != 16)
            return RS_IO;
        s->capacity = RIDSTORE_SEGMENT_SIZE;
        s->cut = address(1, SEG_HEADER);
        s->delta_limit = RIDSTORE_DELTA_LIMIT;
        s->max_value = RIDSTORE_MAX_RECORD_SIZE;
        s->max_changes = RIDSTORE_MAX_BATCH_MUTATIONS;
        return rotate(s);
    }
    rs_result e = load(s);
    if (e)
        return e;
    e = snapshot_open(s);
    if (e)
        return e;
    char path[32];
    for (uint32_t id = 1;; id++) {
        name(path, id);
        bool last = id == s->seg;
        if (!last && !s->ends[id - 1]) {
            if (id >= s->cut >> 32)
                return RS_CORRUPT;
            continue;
        }
        s->fd =
            openat(s->dir, path, (last && !s->verify ? O_RDWR : O_RDONLY) | O_CLOEXEC | O_NOFOLLOW);
        if (s->fd < 0)
            return errno == ENOENT ? RS_CORRUPT : RS_IO;
        struct stat st;
        if (fstat(s->fd, &st))
            return RS_IO;
        if (st.st_size < SEG_HEADER || st.st_size > s->capacity ||
            (!last && st.st_size != s->ends[id - 1]))
            return RS_CORRUPT;
        uint8_t h[SEG_HEADER], want[SEG_HEADER];
        segment_header(s, id, want);
        e = transfer(s->fd, h, sizeof h, 0, false);
        if (e)
            return e;
        if (memcmp(h, want, sizeof h))
            return RS_CORRUPT;
        e = scan(s, id, (uint32_t)st.st_size);
        if (e)
            return e;
        if (last)
            break;
        close(s->fd);
        s->fd = -1;
    }
    if (s->verify)
        return snapshot_verify(s);
    /* The previous process may have stopped just after renaming CURRENT.
     * Persist that directory entry before unlinking any older dependencies. */
    if (flush(s->fd) || flush(s->dir))
        return RS_IO;
    s->rid = s->rid_high;
    s->bid = s->bid_high;
    for (uint32_t id = 1; id < s->seg; id++) {
        if (s->ends[id - 1])
            continue;
        name(path, id);
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    /* A failed rotation can leave only the next, unpublished segment. */
    if (s->generation > 1) {
        snprintf(path, sizeof path, "map-%016llx", (unsigned long long)(s->generation - 1));
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    if (s->generation < UINT64_MAX) {
        snprintf(path, sizeof path, "map-%016llx", (unsigned long long)(s->generation + 1));
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    if (unlinkat(s->dir, "CURRENT.tmp", 0) && errno != ENOENT)
        return RS_IO;
    if (s->seg < UINT32_MAX) {
        name(path, s->seg + 1);
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    return flush(s->dir);
}
