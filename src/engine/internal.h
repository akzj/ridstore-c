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
    /* lock protects publication, log topology and open batches. control
     * protects the FIFO and worker conditions. Never take lock under control. */
    /* root protects immutable backend handles during unlocked lookups.
     * When both locks are needed, take root before lock. */
    pthread_rwlock_t root, lock;
    pthread_mutex_t control;
    writer_state writer;
    maintenance_state maintenance;
    uint64_t recovery_ns, replayed_commits;
    bool failed, verify;
};
#endif
