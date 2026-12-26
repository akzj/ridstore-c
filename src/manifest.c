#include "internal.h"
#include "segment.h"
#include "manifest.h"
#include "codec.h"
#include "io.h"
#include "budget.h"
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <stdio.h>

/* CURRENT has a sealed end per segment. Zero denotes retired or active. */
rs_result rsi_install(rs_store *s) {
    size_t n = 88 + 4ull * s->log.seg;
    uint8_t *p = rsi_alloc(s, 1, n);
    if (!p)
        return RS_NOMEM;
    memcpy(p, "RIDLOG02", 8);
    memcpy(p + 8, s->format.uuid, 16);
    rsi_set32(p + 24, s->format.capacity);
    rsi_set32(p + 28, s->format.max_value);
    rsi_set32(p + 32, s->format.max_changes);
    rsi_set32(p + 36, s->log.seg);
    rsi_set32(p + 40, s->format.delta_limit);
    rsi_set64(p + 44, s->base.generation);
    rsi_set64(p + 52, s->base.covered);
    rsi_set64(p + 60, s->base.cut);
    rsi_set64(p + 68, s->base.reserved_rid);
    rsi_set64(p + 76, s->base.reserved_bid);
    for (uint32_t i = 0; i < s->log.seg; i++)
        rsi_set32(p + 84 + 4ull * i, s->segments.entries[i].end);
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

rs_result rsi_manifest_load(rs_store *s) {
    int fd = openat(s->dir, "CURRENT", O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
        return RS_IO;
    struct stat st;
    uint8_t h[84];
    rs_result e = fstat(fd, &st) ? RS_IO : rsi_transfer(fd, h, sizeof h, 0, false);
    if (!e) {
        s->log.seg = rsi_u32(h + 36);
        if (memcmp(h, "RIDLOG02", 8) || !s->log.seg || st.st_size != 88 + 4 * (off_t)s->log.seg)
            e = RS_CORRUPT;
    }
    size_t n = 88 + 4ull * s->log.seg;
    uint8_t *p = NULL;
    if (!e && !(p = rsi_alloc(s, 1, n)))
        e = RS_NOMEM;
    if (!e)
        e = rsi_transfer(fd, p, n, 0, false);
    close(fd);
    if (!e && rsi_crc(p, n - 4) != rsi_u32(p + n - 4))
        e = RS_CORRUPT;
    if (!e) {
        memcpy(s->format.uuid, p + 8, 16);
        s->format.capacity = rsi_u32(p + 24);
        s->format.max_value = rsi_u32(p + 28);
        s->format.max_changes = rsi_u32(p + 32);
        s->format.delta_limit = rsi_u32(p + 40);
        s->base.generation = rsi_u64(p + 44);
        s->index.seq = s->base.covered = rsi_u64(p + 52);
        s->base.cut = rsi_u64(p + 60);
        s->ids.rid_high = s->base.reserved_rid = rsi_u64(p + 68);
        s->ids.bid_high = s->base.reserved_bid = rsi_u64(p + 76);
        if (!s->format.max_changes || !s->format.max_value ||
            s->format.delta_limit < s->format.max_changes || !(s->base.cut >> 32) ||
            s->base.cut >> 32 > s->log.seg || (uint32_t)s->base.cut < SEG_HEADER ||
            s->base.cut % 8 ||
            (!s->base.generation &&
             (s->base.covered || s->base.cut != rsi_address(1, SEG_HEADER))) ||
            96 + 16ull * s->format.max_changes > s->format.capacity ||
            SEG_HEADER + rsi_span(PUT, s->format.max_value) > s->format.capacity)
            e = RS_CORRUPT;
        else if (s->format.max_value > RIDSTORE_MAX_RECORD_SIZE ||
                 s->format.max_changes > RIDSTORE_MAX_BATCH_MUTATIONS ||
                 s->format.delta_limit > RIDSTORE_DELTA_LIMIT)
            e = RS_INCOMPATIBLE;
    }
    if (!e)
        e = rsi_segments_reserve(s, s->log.seg);
    if (!e) {
        for (uint32_t i = 0; i < s->log.seg; i++)
            s->segments.entries[i].end = rsi_u32(p + 84 + 4ull * i);
        if (s->segments.entries[s->log.seg - 1].end)
            e = RS_CORRUPT;
    }
    rsi_free(p);
    return e;
}
