#include "internal.h"
#include "runtime.h"
#include "log.h"
#include "snapshot.h"
#include "manifest.h"
#include "io.h"
#include "mapping.h"
#include "budget.h"
#include <fcntl.h>
#include <dirent.h>
#include <stdio.h>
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
    rs_result e = rsi_mapping_reserve(s, r.len / 16);
    if (!e)
        rsi_mapping_apply(s, p, r.len, NULL);
    return e;
}

static rs_result scan(rs_store *s, uint32_t id, uint32_t end) {
    uint32_t off = SEG_HEADER;
    if (id == s->base.cut >> 32 && (uint32_t)s->base.cut > end)
        return RS_CORRUPT;
    if (!s->verify) {
        if (id < s->base.cut >> 32)
            return RS_OK;
        if (id == s->base.cut >> 32)
            off = (uint32_t)s->base.cut;
    }
    s->log.end = end;
    while (off < end) {
        uint64_t addr = rsi_address(id, off);
        log_frame frame;
        rs_result e = rsi_log_frame(&s->format, s->log.fd, addr, end, &frame);
        if (e)
            return e;
        if (!frame.span)
            break;
        record r = frame.rec;
        uint32_t type = r.type;
        uint8_t *data = r.len ? rsi_alloc(s, 1, r.len) : NULL;
        if (r.len && !data)
            return RS_NOMEM;
        e = rsi_log_payload(s->log.fd, addr, &frame, data);
        if (!e && addr < s->base.cut) {
            if (addr + frame.span > s->base.cut)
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
        }
        rsi_free(data);
        if (e)
            return e;
        off += (uint32_t)frame.span;
    }
    if (off != end) {
        if (id != s->log.seg || s->verify)
            return RS_CORRUPT;
        if (ftruncate(s->log.fd, off))
            return RS_IO;
    }
    s->log.end = off;
    return RS_OK;
}

/* After a crash the retired file can outlive publication. Enumerate
 * actual names instead of issuing one unlink per historical segment. */
static rs_result cleanup_retired(rs_store *s) {
    if (s->segments.count == s->log.seg)
        return RS_OK;
    int fd = fcntl(s->dir, F_DUPFD_CLOEXEC, 0);
    if (fd < 0)
        return RS_IO;
    DIR *dir = fdopendir(fd);
    if (!dir) {
        close(fd);
        return RS_IO;
    }
    rs_result result = RS_OK;
    for (;;) {
        errno = 0;
        struct dirent *d = readdir(dir);
        if (!d) {
            if (errno)
                result = RS_IO;
            break;
        }
        const char *name = d->d_name;
        if (strncmp(name, "seg-", 4) || strlen(name) != 12)
            continue;
        uint32_t id = 0;
        for (unsigned i = 4; i < 12; i++) {
            char c = name[i];
            if (c >= '0' && c <= '9')
                id = id * 16 + (c - '0');
            else if (c >= 'a' && c <= 'f')
                id = id * 16 + (c - 'a' + 10);
            else {
                id = 0;
                break;
            }
        }
        if (id && id < s->log.seg && !rsi_segment_find(&s->segments, id) &&
            unlinkat(s->dir, name, 0) && errno != ENOENT) {
            result = RS_IO;
            break;
        }
    }
    if (closedir(dir))
        return RS_IO;
    return result;
}

rs_result rsi_recovery_open(rs_store *s, bool create) {
    if (create) {
        int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
        if (fd < 0)
            return RS_IO;
        ssize_t n = read(fd, s->format.uuid, 16);
        close(fd);
        if (n != 16)
            return RS_IO;
        s->format.capacity = RIDSTORE_SEGMENT_SIZE;
        s->base.cut = rsi_address(1, SEG_HEADER);
        s->format.delta_limit = RIDSTORE_DELTA_LIMIT;
        s->format.max_value = RIDSTORE_MAX_RECORD_SIZE;
        s->format.max_changes = RIDSTORE_MAX_BATCH_MUTATIONS;
        return rsi_rotate(s);
    }
    rs_result e = rsi_manifest_load(s);
    if (e)
        return e;
    e = rsi_snapshot_open(s);
    if (e)
        return e;
    char path[32];
    for (uint32_t pos = 0; pos < s->segments.count; pos++) {
        segment_entry *entry = &s->segments.entries[pos];
        uint32_t id = entry->id;
        bool last = id == s->log.seg;
        rsi_segment_name(path, id);
        s->log.fd =
            openat(s->dir, path, (last && !s->verify ? O_RDWR : O_RDONLY) | O_CLOEXEC | O_NOFOLLOW);
        if (s->log.fd < 0)
            return errno == ENOENT ? RS_CORRUPT : RS_IO;
        struct stat st;
        if (fstat(s->log.fd, &st))
            return RS_IO;
        if (st.st_size < SEG_HEADER || st.st_size > s->format.capacity ||
            (!last && st.st_size != entry->end))
            return RS_CORRUPT;
        uint8_t h[SEG_HEADER], want[SEG_HEADER];
        rsi_segment_header(s, id, want);
        e = rsi_transfer(s->log.fd, h, sizeof h, 0, false);
        if (e)
            return e;
        if (memcmp(h, want, sizeof h))
            return RS_CORRUPT;
        e = scan(s, id, (uint32_t)st.st_size);
        if (e)
            return e;
        if (last)
            break;
        close(s->log.fd);
        s->log.fd = -1;
    }
    if (s->verify)
        return rsi_snapshot_verify(s);
    e = rsi_mapping_recount_delta(s);
    if (e)
        return e;
    /* The previous process may have stopped just after renaming CURRENT.
     * Persist that directory entry before unlinking any older dependencies. */
    if (rsi_flush(s->log.fd) || rsi_flush(s->dir))
        return RS_IO;
    s->ids.rid = s->ids.rid_high;
    s->ids.bid = s->ids.bid_high;
    e = cleanup_retired(s);
    if (e)
        return e;
    /* A failed rotation can leave only the next, unpublished segment. */
    if (s->base.generation > 1) {
        snprintf(path, sizeof path, "map-%016llx", (unsigned long long)(s->base.generation - 1));
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    if (s->base.generation < UINT64_MAX) {
        snprintf(path, sizeof path, "map-%016llx", (unsigned long long)(s->base.generation + 1));
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    if (unlinkat(s->dir, "CURRENT.tmp", 0) && errno != ENOENT)
        return RS_IO;
    if (s->log.seg < UINT32_MAX) {
        rsi_segment_name(path, s->log.seg + 1);
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    return rsi_flush(s->dir);
}
