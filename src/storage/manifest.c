#include "engine/internal.h"
#include "storage/segment.h"
#include "storage/manifest.h"
#include "base/codec.h"
#include "base/io.h"
#include "base/budget.h"
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <stdio.h>

/* RIDLOG02 is dense. RIDLOG03 stores sorted (id,end) pairs with the
 * active segment last. Never publish a retiring entry in the new cut. */
rs_result rsi_install(rs_store *s, uint32_t retire, const backend_state *base) {
    uint32_t count = s->segments.count - (retire != 0);
    uint64_t payload = rsi_manifest_payload(s->log.seg, count);
    bool sparse = payload < 4ull * s->log.seg;
    if (payload > SIZE_MAX - 88)
        return RS_LIMIT;
    size_t n = 88 + payload;
    uint8_t *p = rsi_alloc(&s->budget, 1, n);
    if (!p)
        return RS_NOMEM;
    memcpy(p, sparse ? RSI_FORMAT_TAG "03" : RSI_FORMAT_TAG "02", 8);
    memcpy(p + 8, s->format.uuid, 16);
    rsi_set32(p + 24, s->format.capacity);
    rsi_set32(p + 28, s->format.max_value);
    rsi_set32(p + 32, s->format.max_changes);
    rsi_set32(p + 36, s->log.seg);
    rsi_set32(p + 40, s->format.delta_limit);
    rsi_set64(p + 44, base->generation);
    rsi_set64(p + 52, base->covered);
    rsi_set64(p + 60, base->cut);
    rsi_set64(p + 68, base->reserved_rid);
    rsi_set64(p + 76, base->reserved_bid);
    uint8_t *out = p + 84;
    for (uint32_t i = 0; i < s->segments.count; i++) {
        segment_entry *entry = &s->segments.entries[i];
        if (entry->id == retire)
            continue;
        if (sparse) {
            rsi_set32(out, entry->id);
            rsi_set32(out + 4, entry->end);
            out += 8;
        } else {
            /* rsi_alloc zeroes all retired slots. */
            rsi_set32(p + 84 + 4ull * (entry->id - 1), entry->end);
        }
    }
    rsi_set32(p + n - 4, rsi_crc(p, n - 4));
    int fd = openat(s->dir, "CURRENT.tmp", O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
    rs_result e = fd < 0 ? RS_IO : rsi_transfer(fd, p, n, 0, true);
    rsi_free(p);
    if (!e)
        e = rsi_flush(fd);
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
    return e ? e : rsi_flush(s->dir);
}

static rs_result load_entries(rs_store *s, const uint8_t *p, size_t n, bool sparse) {
    uint32_t active = s->log.seg, cut = s->index.base.cut >> 32;
    uint32_t count = 0;
    if (sparse)
        count = n / 8;
    else {
        count = 1;
        for (size_t i = 0; i + 4 < n; i += 4)
            if (rsi_u32(p + i))
                count++;
    }
    rs_result e = rsi_segments_reserve(&s->segments, &s->budget, count);
    if (e)
        return e;
    uint32_t previous = 0;
    for (size_t pos = 0; pos < n; pos += sparse ? 8 : 4) {
        uint32_t id = sparse ? rsi_u32(p + pos) : pos / 4 + 1;
        uint32_t end = rsi_u32(p + pos + (sparse ? 4 : 0));
        if (!sparse && !end && id != active)
            continue;
        /* Every segment from the recovery cut through active is required. */
        if (id <= previous || id > active || (id > cut && id - previous != 1) ||
            (id == active ? end != 0 : (end < SEG_HEADER || end > s->format.capacity || end % 8)))
            return RS_CORRUPT;
        rsi_segment_append(&s->segments, id, end);
        previous = id;
    }
    return previous == active ? RS_OK : RS_CORRUPT;
}

rs_result rsi_manifest_load(rs_store *s) {
    int fd = openat(s->dir, "CURRENT", O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
        return RS_IO;
    struct stat st;
    uint8_t h[84];
    rs_result e = fstat(fd, &st) ? RS_IO : rsi_transfer(fd, h, sizeof h, 0, false);
    bool sparse = false;
    size_t n = 0;
    if (!e) {
        s->log.seg = rsi_u32(h + 36);
        sparse = !memcmp(h + 6, "03", 2);
        if ((memcmp(h, "RIDLOG", 6) && memcmp(h, "RIDRDX", 6) && memcmp(h, "RIDLSM", 6)) ||
            (!sparse && memcmp(h + 6, "02", 2)) || !s->log.seg || st.st_size < 92 ||
            (uint64_t)st.st_size > SIZE_MAX)
            e = RS_CORRUPT;
        else {
            n = (size_t)st.st_size;
            if (sparse ? ((n - 88) % 8 || (n - 88) / 8 > s->log.seg) : n != 88 + 4ull * s->log.seg)
                e = RS_CORRUPT;
        }
    }
    uint8_t *p = NULL;
    if (!e && !(p = rsi_alloc(&s->budget, 1, n)))
        e = RS_NOMEM;
    if (!e)
        e = rsi_transfer(fd, p, n, 0, false);
    close(fd);
    if (!e && rsi_crc(p, n - 4) != rsi_u32(p + n - 4))
        e = RS_CORRUPT;
    if (!e && memcmp(p, RSI_FORMAT_TAG, 6))
        e = RS_INCOMPATIBLE;
    if (!e) {
        memcpy(s->format.uuid, p + 8, 16);
        s->format.capacity = rsi_u32(p + 24);
        s->format.max_value = rsi_u32(p + 28);
        s->format.max_changes = rsi_u32(p + 32);
        s->format.delta_limit = rsi_u32(p + 40);
        s->index.base.generation = rsi_u64(p + 44);
        s->index.seq = s->index.base.covered = rsi_u64(p + 52);
        s->index.base.cut = rsi_u64(p + 60);
        s->ids.rid_high = s->index.base.reserved_rid = rsi_u64(p + 68);
        s->ids.bid_high = s->index.base.reserved_bid = rsi_u64(p + 76);
        if (!s->format.max_changes || !s->format.max_value ||
            s->format.delta_limit < s->format.max_changes || !(s->index.base.cut >> 32) ||
            s->index.base.cut >> 32 > s->log.seg || (uint32_t)s->index.base.cut < SEG_HEADER ||
            s->index.base.cut % 8 ||
            (!s->index.base.generation &&
             (s->index.base.covered || s->index.base.cut != rsi_address(1, SEG_HEADER))) ||
            96 + 16ull * s->format.max_changes > s->format.capacity ||
            SEG_HEADER + rsi_span(PUT, s->format.max_value) > s->format.capacity)
            e = RS_CORRUPT;
        else if (s->format.max_value > RIDSTORE_MAX_RECORD_SIZE ||
                 s->format.max_changes > RIDSTORE_MAX_BATCH_MUTATIONS ||
                 s->format.delta_limit > RIDSTORE_DELTA_LIMIT)
            e = RS_INCOMPATIBLE;
    }
    if (!e)
        e = load_entries(s, p + 84, n - 88, sparse);
    rsi_free(p);
    return e;
}
