#ifndef RIDSTORE_PRIVATE_RUNTIME_H
#define RIDSTORE_PRIVATE_RUNTIME_H
#include "ridstore.h"
#include <stdbool.h>

/* An offline verified handle holds the directory lock and has no workers. */
rs_result rsi_audit_open(const char *path, rs_store **out);
void rsi_audit_close(rs_store *s);
void *rsi_writer_main(void *arg);
void *rsi_maintenance_main(void *arg);
rs_result rsi_relocation_put(rs_batch *b, uint64_t id, uint64_t old, const void *data, size_t n);
rs_result rsi_relocation_begin(rs_store *s, rs_batch **out);
rs_result rsi_recovery_open(rs_store *s, bool create);
/* Enter and leave with state write lock; both may temporarily release it. */
void rsi_wait_for_snapshot_locked(rs_store *s);
rs_result rsi_checkpoint_locked(rs_store *s, uint32_t retire);
#endif
