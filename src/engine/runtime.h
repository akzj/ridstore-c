#ifndef RIDSTORE_PRIVATE_RUNTIME_H
#define RIDSTORE_PRIVATE_RUNTIME_H
#include "ridstore.h"
#include <stdbool.h>

/* An offline verified handle holds the directory lock and has no workers. */
rs_result rsi_audit_open(const char *path, rs_store **out);
void rsi_audit_close(rs_store *s);
void *rsi_sync_main(void *arg);
void *rsi_writer_main(void *arg);
void *rsi_maintenance_main(void *arg);
/* Hold maintenance.serial, never the state lock. Foreground compaction
 * bypasses background pacing. The serial mutex excludes competing retirements. */
rs_result rsi_compact_locked(rs_store *s, uint32_t *retired, bool background);
rs_result rsi_recovery_open(rs_store *s, bool create);
/* Enter and leave with state write lock; both may temporarily release it. */
void rsi_wait_for_snapshot_locked(rs_store *s);
rs_result rsi_checkpoint_locked(rs_store *s);
/* GC only, maintenance.serial held. Source must be sealed, unpinned and empty.
 * Success proves replay and the durable Mapping no longer need this file.
 * reuse_only forbids building a new root if the proof changed during GC. */
rs_result rsi_checkpoint_exclude_locked(rs_store *s, uint32_t id, bool reuse_only);
#endif
