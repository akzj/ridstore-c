#ifndef RS_INTERNAL_H
#define RS_INTERNAL_H
#include "ridstore.h"
#include <stdbool.h>
#include <stdatomic.h>
#include <time.h>
#include <pthread.h>
#include <sys/types.h>
#include <string.h>

#ifdef RS_TESTING
void rs_test_point(const char *where);
bool rs_test_fail(const char *where);
#else
#define rs_test_fail(where) false
#define rs_test_point(where) ((void)0)
#endif
rs_result snapshot_verify(rs_store *s);
enum { PUT = 1, COMMIT, ABORT, RESERVE, SEG_HEADER = 64, HEADER = 32 };
typedef struct {
    uint32_t type, len;
    uint64_t batch, arg;
} record;
typedef struct {
    uint64_t id, addr;
} entry;

struct rs_store {
    int dir, fd;
    uint8_t uuid[16];
    uint32_t seg, end, capacity, max_value, max_changes;
    uint32_t *ends;
    uint64_t seq, rid, bid, rid_high, bid_high;
    entry *map;
    size_t slots, used, batches;
    bool failed, verify, recovering;
    rs_result fault;
    int snap;
    uint64_t generation, covered, cut, base_rid, base_bid, live, sync_groups;
    uint64_t *first;
    uint32_t pages, delta_limit;
    rs_batch *open;
    pthread_rwlock_t lock;
    pthread_mutex_t queue;
    struct request *head, *tail;
    pthread_t writer, maintainer;
    pthread_cond_t ready, space, tick, thaw;
    pthread_mutex_t maintenance;
    bool stop_writer, stop_maintenance, building;
    rs_options options;
    size_t queued, queued_bytes;
    uint64_t waits, writes, checkpoints, reclaimed;
    rs_result maintenance_error;
    uint8_t *buffer, *commit_buf;
    size_t buffered, buffer_size;
    struct timespec deadline;
    entry *frozen;
    size_t frozen_slots, frozen_used;
    size_t memory_limit;
    atomic_size_t memory;
    uint64_t reserve;
    rs_batch *pool;
};

static inline uint64_t address(uint32_t segment, uint32_t offset) {
    return ((uint64_t)segment << 32) | offset;
}
static inline uint32_t header_size(uint32_t type) {
    return type == ABORT ? 24 : 32;
}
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
void *rs_alloc(rs_store *s, size_t count, size_t size);
void *rs_grow(rs_store *s, void *old, size_t size);
void rs_free(void *p);
rs_result rs_space(rs_store *s, bool maintenance, uint64_t bytes);
rs_result drain(rs_store *s, bool sync);
struct timespec after_ms(uint32_t ms);
rs_result transfer(int fd, void *p, size_t n, off_t off, bool wr);
rs_result flush(int fd);
rs_result install(rs_store *s);
rs_result snapshot_open(rs_store *s);
rs_result snapshot_lookup(rs_store *s, uint64_t id, uint64_t *addr);
void wait_for_snapshot(rs_store *s);
rs_result checkpoint(rs_store *s, uint32_t retire);
rs_result log_start(rs_store *s, bool create);
rs_result append(rs_store *s, record r, const void *data, bool sync, uint64_t *addr);
rs_result pinned_get(rs_store *s, uint64_t addr, uint64_t rid, void *buf, size_t *len);
rs_result read_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t bid, void *buf, size_t *len);
rs_result replay_commit(rs_store *s, record r, uint64_t addr, const uint8_t *data);
#endif
