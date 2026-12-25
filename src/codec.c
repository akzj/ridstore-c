#include "internal.h"

uint32_t u32(const uint8_t *p) {
    return p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}
uint64_t u64(const uint8_t *p) {
    return address(u32(p + 4), u32(p));
}
void set32(uint8_t *p, uint32_t v) {
    for (unsigned i = 0; i < 4; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}
void set64(uint8_t *p, uint64_t v) {
    set32(p, (uint32_t)v);
    set32(p + 4, (uint32_t)(v >> 32));
}

/* Portable reference CRC32C. Keep the same vectors for accelerated paths. */
uint32_t crc(const void *data, size_t n) {
    const uint8_t *p = data;
    uint32_t c = UINT32_MAX;
    while (n--) {
        c ^= *p++;
        for (int i = 0; i < 8; i++)
            c = (c >> 1) ^ ((0u - (c & 1)) & 0x82f63b78u);
    }
    return ~c;
}

static uint32_t head_crc(const uint8_t *p, uint64_t addr) {
    uint8_t tmp[36];
    set64(tmp, addr);
    memcpy(tmp + 8, p, 12);
    size_t n = header_size(p[4]) - 16;
    memcpy(tmp + 20, p + 16, n);
    return crc(tmp, 20 + n);
}

void encode(uint8_t *p, uint64_t addr, record r, const void *data) {
    set32(p, r.len);
    set32(p + 4, r.type);
    set32(p + 8, crc(data, r.len));
    set64(p + 16, r.batch);
    if (r.type != ABORT)
        set64(p + 24, r.arg);
    set32(p + 12, head_crc(p, addr));
}

rs_result decode(const uint8_t *p, uint64_t addr, record *r) {
    uint32_t type = u32(p + 4);
    if (type < PUT || type > RESERVE || head_crc(p, addr) != u32(p + 12))
        return RS_CORRUPT;
    *r = (record){type, u32(p), u64(p + 16), type == ABORT ? 0 : u64(p + 24)};
    if (type != RESERVE && !r->batch)
        return RS_CORRUPT;
    if (type == PUT && !r->arg)
        return RS_CORRUPT;
    if (type == COMMIT && (!r->arg || !r->len || r->len % 16))
        return RS_CORRUPT;
    if (type >= ABORT && r->len)
        return RS_CORRUPT;
    return RS_OK;
}
