#ifndef RS_INTERNAL_H
#define RS_INTERNAL_H
#include "ridstore.h"
#include <stdbool.h>
#include <string.h>

enum { PUT = 1, COMMIT, ABORT, RESERVE, SEG_HEADER = 64, HEADER = 32 };
typedef struct {
    uint32_t type, len;
    uint64_t batch, arg;
} record;
typedef struct { uint64_t id, addr; } entry;

struct rs_store {
    int dir, fd;
    uint8_t uuid[16];
    uint32_t seg, end, capacity, max_value, max_changes;
    uint32_t *ends;
    uint64_t seq, rid, bid, rid_high, bid_high;
    entry *map;
    size_t slots, used, batches;
    bool failed;
};

static inline uint64_t address(uint32_t segment, uint32_t offset) {
    return ((uint64_t)segment << 32) | offset;
}
static inline uint32_t header_size(uint32_t type) { return type == ABORT ? 24 : 32; }
static inline uint64_t span(uint32_t type, uint32_t len) {
    return (header_size(type) + (uint64_t)len + 7) & ~UINT64_C(7);
}
uint32_t u32(const uint8_t *p);
uint64_t u64(const uint8_t *p);
void set32(uint8_t *p, uint32_t v);
void set64(uint8_t *p, uint64_t v);
uint32_t crc(const void *data, size_t n);
void encode(uint8_t *p, uint64_t addr, record r, const void *data);
rs_result decode(const uint8_t *p, uint64_t addr, record *r);
rs_result log_start(rs_store *s, bool create);
rs_result append(rs_store *s, record r, const void *data, bool sync, uint64_t *addr);
rs_result read_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t bid,
                   void *buf, size_t *len);
rs_result replay_commit(rs_store *s, record r, uint64_t addr, const uint8_t *data);
#endif
