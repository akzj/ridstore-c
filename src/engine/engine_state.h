#ifndef RSI_ENGINE_STATE_H
#define RSI_ENGINE_STATE_H
#include "base/common.h"
#include <pthread.h>

/* Never retain a ring address or recycled batch. */
typedef struct {
    uint64_t end;
    struct reply *acks;
} pending_commit;
typedef struct {
    pending_commit entries[COMMIT_GROUP_LIMIT];
    uint64_t requested; /* Last end submitted to Flusher, under state. */
    uint64_t sync_groups, synced_batches, sync_ns, sync_max_ns, idle_published_batches;
} publication_state;

typedef struct {
    _Atomic size_t commit_groups;
    uint8_t *ring;
    size_t head, tail, wrap; /* Under control, includes the Writer-owned prefix. */
    pthread_t thread;
    pthread_cond_t ready, space;
    size_t queued, queued_bytes, largest_wait;
    _Atomic size_t blocked;                      /* Updated under control, sampled by the Writer. */
    struct pending_copy *first_copy, *last_copy; /* Under control, in FIFO order. */
    uint64_t waits;
    bool stop, io_active, parked;
} writer_state;
typedef struct {
    pthread_t thread;
    pthread_mutex_t serial;
    pthread_cond_t tick, thaw;
    bool stop, building;
    unsigned waiters;
    uint32_t gc_cursor; /* Next background candidate, under serial. */
    uint64_t checkpoints, reclaimed, build_ns, install_ns;
    uint64_t credit, last_ns; /* background worker only */
    _Atomic uint64_t scans, scan_bytes, copy_bytes, yields;
    rs_result error;
} maintenance_state;

#endif
