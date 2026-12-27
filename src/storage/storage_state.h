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
typedef struct {
    uint64_t reserve, available, rejections;
} space_state;
#endif
