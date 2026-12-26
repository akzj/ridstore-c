#ifndef RIDSTORE_PRIVATE_INTERNAL_H
#define RIDSTORE_PRIVATE_INTERNAL_H
#if defined(RSI_RADIX)
#define RSI_FORMAT_TAG "RIDRDX"
#elif defined(RSI_LSM)
#define RSI_FORMAT_TAG "RIDLSM"
#else
#define RSI_FORMAT_TAG "RIDLOG"
#endif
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

typedef struct {
    uint64_t id, addr;
} entry;
typedef struct {
    entry *items;
    size_t slots, used;
} delta_table;

typedef struct {
    uint8_t uuid[16];
    uint32_t capacity, max_value, max_changes, delta_limit;
} store_format;
typedef struct {
    int fd;
    uint32_t seg, end;
    uint8_t *buffer;
    size_t buffered, buffer_size;
    struct timespec deadline;
    uint64_t writes;
} log_state;
typedef struct {
    uint64_t generation, covered, cut, reserved_rid, reserved_bid, live;
    int fd;
#if defined(RSI_RADIX) || defined(RSI_LSM)
    struct run_set *set;
    uint64_t extra_leaves;
#else
    uint64_t last_id, *first;
    uint8_t *checksums; /* LE page CRCs in the same allocation as first. */
#endif
    uint32_t pages;
} backend_state;
typedef struct {
    struct channel *channel;
    pthread_t thread;
    pthread_cond_t ready, space;
    size_t queued, queued_bytes;
    uint64_t waits, sync_groups, synced_batches, sync_ns, sync_max_ns;
    bool stop, syncing;
} writer_state;
typedef struct {
    pthread_t thread;
    pthread_mutex_t serial;
    pthread_cond_t tick, thaw;
    bool stop, building;
    uint64_t checkpoints, reclaimed, build_ns, install_ns;
    uint64_t credit, last_ns; /* background worker only */
    _Atomic uint64_t scans, scan_bytes, copy_bytes, yields;
    rs_result error;
} maintenance_state;

typedef struct {
    uint32_t id, end;
    uint32_t measured;       /* Live Put bytes, zero when unknown or empty. */
    uint32_t pending;        /* Final Put addresses held by open and staged batches. */
    uint32_t live;           /* Published RID references, protected by the state lock. */
    _Atomic uint32_t handle; /* 1-based slot index, zero when not cached */
} segment_entry;
typedef struct {
    /* Sorted by id, active segment last. Protected by the state lock. */
    segment_entry *entries;
    uint32_t count;
    size_t capacity;
    struct segment_slot *slots;
    uint32_t hand, limit, open;
    pthread_mutex_t mutex;
    pthread_cond_t available;
    uint64_t epoch, misses, evictions, waits;
    _Atomic uint64_t hits;
    atomic_bool notify;
} segment_directory;

enum { COMMIT_GROUP_LIMIT = 128 };

struct rs_store {
    int dir;
    store_format format;
    rs_options options;
    log_state log;
    segment_directory segments;
    backend_state base;
    struct cache_page *cache;
    size_t cache_slots;
    _Atomic uint64_t mapping_hits, mapping_misses;
    struct {
        delta_table active, frozen;
        uint64_t seq;
    } index;
    struct {
        uint64_t rid, bid, rid_high, bid_high;
    } ids;
    struct {
        /* Checkout of
         * pooled handles and reserved BIDs takes lock exclusive or shared
         * plus control. Status reads the open count under both locks. */
        rs_batch *pool;
        rs_batch *open[RIDSTORE_MAX_BATCHES];
        uint64_t staged_ids[COMMIT_GROUP_LIMIT];
        entry *history; /* Batch ID and CommitSeq (zero on abort). */
        size_t cursor;
        size_t batches;
        uint8_t *commit_buf;
        uint32_t *prior_segments; /* Parallel to encoded mutations, never persisted. */
        /* Each sorted Commit occupies [ends[i], ends[i+1]) in commit_buf. */
        uint32_t ends[COMMIT_GROUP_LIMIT + 1];
        unsigned staged;
    } txn;
    struct {
        atomic_size_t bytes;
#ifdef RSI_MEASURE_HEAP
        atomic_size_t peak;
#endif
        size_t limit;
        uint64_t reserve, available, rejections;
    } budget;

    /* lock protects publication, log topology and open batches. control
     * protects the FIFO and worker conditions. Never take lock under control. */
    pthread_rwlock_t lock;
    pthread_mutex_t control;
    writer_state writer;
    maintenance_state maintenance;
    uint64_t recovery_ns, replayed_commits;
    bool failed, verify;
};
#endif
