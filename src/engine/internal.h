#ifndef RSI_INTERNAL_H
#define RSI_INTERNAL_H
#include "engine/engine_state.h"
#include "storage/storage_state.h"
#include "transaction/txn_state.h"
#include "mapping/mapping_state.h"

/* Composition root. State layouts live with their respective modules. */
struct rs_store {
    int dir;
    store_format format;
    uint8_t instance[16]; /* Volatile token scope, never copied into the log. */
    rs_options options;
    log_state log;
    segment_directory segments;
    mapping index;
    id_allocator ids;
    batch_registry batches;
    commit_state commits;
    struct batch_history *history;
    memory_budget budget;
    space_state space;
    /* lock protects publication, log topology and batch contents. control
     * protects the FIFO and worker conditions. Never take lock under control. */
    /* root protects immutable backend handles during unlocked lookups.
     * When both locks are needed, take root before lock. */
    pthread_rwlock_t root, lock;
    pthread_mutex_t control;
    writer_state writer;
    publication_state publication;
    flusher_state flusher;
    maintenance_state maintenance;
    uint64_t recovery_ns, replayed_commits;
    _Atomic(rs_result) failure; /* Local Begin reads without state. */
    bool verify;
};

/* Terminal errors only. The first cause survives later cleanup errors.
 * Call with exclusive state, or before starting / after joining workers. */
static inline void rsi_fail(rs_store *s, rs_result cause) {
    rs_result healthy = RS_OK;
    atomic_compare_exchange_strong(&s->failure, &healthy, cause);
}

static inline bool rsi_failed(const rs_store *s) {
    return atomic_load(&s->failure) != RS_OK;
}

/* State protects all checkpoint predicates and the waiter count. A waiter
 * takes control before dropping state, so a wake cannot pass its cond_wait. */
static inline void rsi_snapshot_wake_locked(rs_store *s) {
    if (!s->maintenance.waiters)
        return;
    pthread_mutex_lock(&s->control);
    pthread_cond_broadcast(&s->maintenance.thaw);
    pthread_mutex_unlock(&s->control);
}

/* Single Writer only. A new checkpoint must not take a cut while a
 * partially staged group is exposed. Existing builders are independent:
 * their cut predates this group and they can still replace the root. */
static inline void rsi_writer_io_begin(rs_store *s) {
    s->writer.io_active = true;
    rs_test_point("writer-lock-end");
    pthread_rwlock_unlock(&s->lock);
}
static inline void rsi_writer_io_end(rs_store *s) {
    pthread_rwlock_wrlock(&s->lock);
    rs_test_point("writer-lock-start");
    s->writer.io_active = false;
    rsi_snapshot_wake_locked(s);
}
#endif
