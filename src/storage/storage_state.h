#ifndef RSI_STORAGE_STATE_H
#define RSI_STORAGE_STATE_H
#include "base/common.h"
#include <pthread.h>
typedef struct {
    uint8_t uuid[16];
    uint32_t capacity, max_value, max_changes, delta_limit;
    uint32_t legacy_last; /* Last segment sealed without a footer before upgrade. */
    bool legacy_manifest;
} store_format;
typedef struct {
    int fd;
    uint32_t seg, end;
    uint8_t *buffer;
    size_t buffered, buffer_size;
    struct timespec deadline;
    uint64_t writes;
    uint64_t synced_end; /* Log prefix confirmed by synchronous drains or seals. */
} log_state;
typedef struct {
    pthread_t thread;
    pthread_cond_t kick, done;
    int fd;
    uint64_t requested, durable, groups, ns, max_ns;
    bool failed, stop, waiting, completion;
} flusher_state;
typedef struct {
    uint32_t id, end;
    uint64_t dense_seq;      /* Skip an unprofitable scan only at this sequence. */
    bool dense, verified_empty; /* Empty proof includes a durable cut. */
    uint32_t pending;        /* Final Put addresses held by open and staged batches. */
    _Atomic uint32_t handle; /* 1-based slot index, zero when not cached */
} segment_entry;
typedef struct {
    /* Sorted by id, active segment last. Protected by the state lock. */
    const store_format *format; /* Borrowed for descriptor validation. */
    segment_entry *entries;
    uint32_t count;
    uint32_t unlinked; /* Awaiting directory sync. Only one retirement at a time. */
    size_t capacity;
    struct segment_slot *slots;
    uint32_t hand, limit, open;
    pthread_mutex_t mutex;
    pthread_cond_t available;
    uint64_t epoch, misses, evictions, waits;
    _Atomic uint64_t hits;
    atomic_bool notify;
} segment_directory;
typedef struct {
    uint64_t reserve, available, rejections;
} space_state;
#endif
