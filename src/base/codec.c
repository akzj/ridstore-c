#include "base/codec.h"

#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && defined(__AARCH64EL__) &&              \
    !defined(RS_PORTABLE_CRC)
#include <arm_acle.h>
#define RSI_ARM_CRC 1
#endif

uint32_t rsi_u32(const uint8_t *p) {
    return p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}
uint64_t rsi_u64(const uint8_t *p) {
    return rsi_address(rsi_u32(p + 4), rsi_u32(p));
}
void rsi_set32(uint8_t *p, uint32_t v) {
    for (unsigned i = 0; i < 4; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}
void rsi_set64(uint8_t *p, uint64_t v) {
    rsi_set32(p, (uint32_t)v);
    rsi_set32(p + 4, (uint32_t)(v >> 32));
}

/* Only use instructions guaranteed by the compilation target. */
uint32_t rsi_crc(const void *data, size_t n) {
    const uint8_t *p = data;
    uint32_t c = UINT32_MAX;
#ifdef RSI_ARM_CRC
    while (n >= sizeof(uint64_t)) {
        uint64_t word;
        memcpy(&word, p, sizeof word);
        c = __crc32cd(c, word);
        n -= sizeof word;
        p += sizeof word;
    }
    while (n--)
        c = __crc32cb(c, *p++);
#else
    while (n--) {
        c ^= *p++;
        for (int i = 0; i < 8; i++)
            c = (c >> 1) ^ ((0u - (c & 1)) & 0x82f63b78u);
    }
#endif
    return ~c;
}

static uint32_t head_crc(const uint8_t *p, uint64_t addr) {
    uint8_t tmp[36];
    rsi_set64(tmp, addr);
    memcpy(tmp + 8, p, 12);
    size_t n = rsi_header_size(p[4]) - 16;
    memcpy(tmp + 20, p + 16, n);
    return rsi_crc(tmp, 20 + n);
}

void rsi_encode(uint8_t *p, uint64_t addr, record r, record_payload data) {
    rsi_set32(p, r.len);
    rsi_set32(p + 4, r.type);
    rsi_set32(p + 8, data.crc ? *data.crc : rsi_crc(data.bytes, r.len));
    rsi_set64(p + 16, r.batch);
    if (r.type != ABORT)
        rsi_set64(p + 24, r.arg);
    rsi_set32(p + 12, head_crc(p, addr));
}

rs_result rsi_decode(const uint8_t *p, uint64_t addr, record *r) {
    uint32_t type = rsi_u32(p + 4);
    if (type < PUT || type > RESERVE || head_crc(p, addr) != rsi_u32(p + 12))
        return RS_CORRUPT;
    *r = (record){type, rsi_u32(p), rsi_u64(p + 16), type == ABORT ? 0 : rsi_u64(p + 24)};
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
