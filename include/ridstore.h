#ifndef RIDSTORE_H
#define RIDSTORE_H

#include <stddef.h>
#include <stdint.h>

#ifndef RIDSTORE_MAX_RECORD_SIZE
#define RIDSTORE_MAX_RECORD_SIZE (1024u * 1024u)
#endif
#ifndef RIDSTORE_MAX_BATCH_MUTATIONS
#define RIDSTORE_MAX_BATCH_MUTATIONS 4096u
#endif
#ifndef RIDSTORE_MAX_BATCH_CONDITIONS
#define RIDSTORE_MAX_BATCH_CONDITIONS 4096u
#endif
#ifndef RIDSTORE_SEGMENT_SIZE
#define RIDSTORE_SEGMENT_SIZE (256u * 1024u * 1024u)
#endif

typedef struct rs_store rs_store;
typedef struct rs_batch rs_batch;
typedef struct {
    uint8_t instance[16]; /* Valid only on the same open handle. */
    uint64_t addr;
} rs_token;

typedef enum {
    RS_OK,
    RS_INVALID,
    RS_NOT_FOUND,
    RS_SMALL,
    RS_CONFLICT,
    RS_BUSY,
    RS_LIMIT,
    RS_NOMEM,
    RS_IO,
    RS_CORRUPT,
    RS_INCOMPATIBLE,
    RS_UNKNOWN,
    RS_NO_SPACE
} rs_result;

#ifndef RIDSTORE_DELTA_LIMIT
#define RIDSTORE_DELTA_LIMIT 65536u
#endif
#ifndef RIDSTORE_STATUS_RETENTION
#define RIDSTORE_STATUS_RETENTION 1024u
#endif
#ifndef RIDSTORE_MAX_BATCHES
#define RIDSTORE_MAX_BATCHES 256u
#endif

typedef struct {
    size_t memory_limit;          /* bytes of engine heap per store */
    size_t queue_bytes;           /* Ring capacity including descriptors and alignment */
    size_t buffer_bytes;          /* append buffer, rounded up to fit one record */
    uint64_t reserve_bytes;       /* headroom for maintenance, checked on business log admission */
    uint32_t flush_ms;            /* maximum buffering delay before write, not sync */
    uint32_t maintenance_ms;      /* zero disables periodic maintenance */
    uint32_t disable_segment_gc; /* nonzero disables automatic GC, not checkpoints */
    uint32_t max_open_segments;   /* reader descriptors per store, zero selects 256 */
    uint32_t gc_bytes_per_second; /* periodic copying, zero disables throttling */
    uint32_t gc_batch_bytes;      /* soft limit, a single larger record is allowed */
    uint64_t gc_reserve_bytes;    /* protect checkpoint headroom during relocation */
    uint64_t minimum_commit_seq; /* Open rejects replay below this external floor. Zero disables. */
    size_t mapping_cache_bytes;   /* optional mapping page cache for point lookups */
} rs_options;

rs_options rs_defaults(void);
/* Create, open (including _ex), begin and commit_group_create clear
 * a supplied output handle on failure. */
rs_result rs_create_ex(const char *path, const rs_options *options, rs_store **out);
rs_result rs_open_ex(const char *path, const rs_options *options, rs_store **out);

/* Store calls may overlap. A batch belongs to one caller at a time.
 * Quiesce all callers before close. Do not share handles across fork.
 * Create requires a new directory. Close returns RS_BUSY for outstanding
 * batches or groups. Only RS_BUSY leaves a valid store available for retry. */
rs_result rs_create(const char *path, rs_store **out);
rs_result rs_open(const char *path, rs_store **out);
rs_result rs_close(rs_store *s);

/* RS_BUSY if all reader slots remain pinned for 100 ms.
 * *size is capacity on entry, required size on OK or SMALL. Token is optional. */
rs_result rs_get(rs_store *s, uint64_t id, void *buf, size_t *size, rs_token *token);
/* Opens a handle without waiting for earlier mutations or taking a snapshot.
 * May wait for durable BatchID reservation. Refilling can return RS_NO_SPACE.
 * RS_BUSY if all slots are in use. */
rs_result rs_begin(rs_store *s, rs_batch **out);
typedef enum {
    RS_BATCH_OPEN,
    RS_BATCH_COMMITTED,
    RS_BATCH_ABORTED,
    RS_BATCH_EXPIRED
} rs_batch_state;
typedef struct {
    rs_batch_state state;
    uint64_t commit_seq;
} rs_batch_info;
/* Save the ID before consuming the handle. IDs are local to a single database.
 * EXPIRED means inconclusive, including gaps and history covered by a checkpoint.
 * After RS_UNKNOWN reopen first. Only replayed terminal records survive reopen. */
uint64_t rs_batch_id(const rs_batch *b);
rs_result rs_batch_status(rs_store *s, uint64_t id, rs_batch_info *out);
rs_result rs_allocate(rs_batch *b, uint64_t *id);
/* Allocate count consecutive IDs to this batch in one synchronous request.
 * Each ID consumes a mutation slot. Unused IDs are never reissued. On error *first is unchanged. */
rs_result rs_allocate_range(rs_batch *b, uint32_t count, uint64_t *first);
/* Put replaces any prior value, including a deletion. Delete is idempotent.
 * Both require a nonzero RID within the allocator cursor. After recovery the
 * cursor includes gaps in previously reserved ranges. Use expect for CAS.
 * Put, delete and expect enqueue in FIFO order. Inputs may be reused on return.
 * RS_OK means accepted. Deferred errors fail the batch at wait or commit. */
rs_result rs_put(rs_batch *b, uint64_t id, const void *data, size_t len);
typedef struct {
    uint64_t id;
    const void *data;
    size_t len;
} rs_put_item;
/* Enqueue a nonempty array of Puts in order, with no intervening requests.
 * Admission is all or none. RS_LIMIT if the entire array cannot fit in
 * queue_bytes. Both the array and payloads may be reused on return.
 * As with rs_put, execution errors surface at batch_wait or commit. */
rs_result rs_putv(rs_batch *b, const rs_put_item *items, size_t count);
rs_result rs_delete(rs_batch *b, uint64_t id);
/* Check any RID at commit, independently of write order or membership.
 * A token from another Open returns RS_INVALID immediately.
 * NULL expects absence. Equal repeats are idempotent. A commit requires a write. */
rs_result rs_expect(rs_batch *b, uint64_t id, const rs_token *token);
/* Await earlier operations without committing or forcing a disk flush. */
rs_result rs_batch_wait(rs_batch *b);
/* Both consume the batch even on error. UNKNOWN requires reopening the store.
 * Abort releases pending writes even if its marker is denied with RS_NO_SPACE.
 * In that case a later reopen may report the batch as EXPIRED. */
rs_result rs_commit(rs_batch *b, uint64_t *seq);
rs_result rs_abort(rs_batch *b);

/* Single-owner, reusable wait group. Each commit is independent.
 * A failed store rejects new groups with RS_IO. Collect and destroy existing groups. */
typedef struct rs_commit_group rs_commit_group;
typedef struct {
    uint64_t batch_id;
    uint64_t commit_seq; /* zero on failure */
    rs_result result;
} rs_commit_result;
rs_result rs_commit_group_create(rs_store *s, size_t capacity, rs_commit_group **out);
/* May wait for queue space. Only RS_OK consumes b. RS_BUSY means group full.
 * Success here is admission only. Do not use b again after admission. */
rs_result rs_commit_async(rs_batch *b, rs_commit_group *group);
/* Admit a final Put and asynchronous commit as one FIFO request. On error
 * neither is enqueued and b remains open. On success reuse data immediately
 * and check the per-batch result at rs_commit_wait, as for rs_commit_async. */
rs_result rs_put_commit_async(rs_batch *b, uint64_t id, const void *data, size_t len,
                              rs_commit_group *group);
/* Returns submitted results in order and resets the group. Check each result,
 * including RS_UNKNOWN. On RS_SMALL, *count is required size and nothing is
 * consumed. An empty group returns RS_OK and a count of zero. */
rs_result rs_commit_wait(rs_commit_group *group, rs_commit_result *results, size_t capacity,
                         size_t *count);
/* RS_BUSY until all accepted submissions have been collected. */
rs_result rs_commit_group_destroy(rs_commit_group *group);

typedef struct {
    uint64_t commit_seq, covered_seq, log_bytes, sync_groups;
    uint32_t active_segment, sealed_segments, pinned_segments;
    size_t open_batches, delta_entries, frozen_entries, buffered_bytes, memory_bytes;
    size_t memory_reserve_bytes; /* Protected from client batches, groups and optional page cache. */
    size_t queued_bytes, queued_requests; /* Includes processing requests and their headers */
    uint64_t queue_waits, buffer_writes, checkpoints, reclaimed_segments;
    rs_result failure; /* First terminal cause, RS_OK while usable. */
    rs_result maintenance_error;
    uint64_t space_available, space_rejections; /* last filesystem sample, denied admissions */
    uint64_t synced_batches, group_sync_ns, group_sync_max_ns;
    uint64_t idle_published_batches; /* subset published on the sync thread */
    uint64_t checkpoint_build_ns, checkpoint_install_ns, recovery_ns, replayed_commits;
    uint64_t mapping_hits, mapping_misses;
    uint64_t gc_scans, gc_scan_bytes, gc_copy_bytes, gc_yields;
    uint32_t open_segments;
    uint64_t segment_hits, segment_misses, segment_evictions, segment_waits;
    rs_result mapping_cleanup_error; /* Retryable cleanup after successful root installation. */
    size_t open_commit_groups; /* Includes empty groups until destroy. */
} rs_stats;
/* Also fills stats on RS_IO so callers can diagnose a failed instance. */
rs_result rs_status(rs_store *s, rs_stats *stats);
/* Exact published count. May scan the full Mapping under the state read lock. */
rs_result rs_count_live(rs_store *s, uint64_t *out);
/* Wait for any maintenance pass to finish. Manual compaction remains available.
 * Enabling requires a nonzero maintenance_ms. The setting is not persisted. */
rs_result rs_set_background_gc(rs_store *s, int enabled);
/* Success covers publication. A failed obsolete-file removal is reported
 * in stats and retried before building another root and on clean close. */
rs_result rs_checkpoint(rs_store *s);
/* Reclaim one sealed segment. NOT_FOUND means no eligible candidate. */
rs_result rs_compact(rs_store *s, uint32_t *retired);
/* Offline full audit, no repair and no deletion of orphan files. */
rs_result rs_verify(const char *path);
#endif
