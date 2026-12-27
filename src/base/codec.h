#ifndef RIDSTORE_PRIVATE_CODEC_H
#define RIDSTORE_PRIVATE_CODEC_H
#include "ridstore.h"
#include <string.h>

enum { PUT = 1, COMMIT, ABORT, RESERVE, SEG_HEADER = 64, HEADER = 32 };
typedef struct {
    uint32_t type, len;
    uint64_t batch, arg;
} record;
/* Borrowed until append returns. A NULL checksum requests local CRC32C. */
typedef struct {
    const void *bytes;
    const uint32_t *crc;
} record_payload;
static inline uint64_t rsi_address(uint32_t segment, uint32_t offset) {
    return ((uint64_t)segment << 32) | offset;
}
static inline uint32_t rsi_header_size(uint32_t type) {
    return type == ABORT ? 24 : 32;
}
enum { CHANGE_BYTES = 16 };
static inline uint32_t rsi_commit_payload(uint32_t changes) {
    return CHANGE_BYTES * changes;
}
static inline uint64_t rsi_span(uint32_t type, uint32_t len) {
    return (rsi_header_size(type) + (uint64_t)len + 7) & ~UINT64_C(7);
}
uint32_t rsi_u32(const uint8_t *p);
uint64_t rsi_u64(const uint8_t *p);
void rsi_set32(uint8_t *p, uint32_t v);
void rsi_set64(uint8_t *p, uint64_t v);
uint32_t rsi_crc(const void *data, size_t n);
void rsi_encode(uint8_t *p, uint64_t addr, record r, record_payload data);
rs_result rsi_decode(const uint8_t *p, uint64_t addr, record *r);
#endif
