#ifndef RSI_FLUSHER_H
#define RSI_FLUSHER_H
#include "engine/internal.h"

/* One borrowed descriptor. The owner must wait before rotating it.
 * A later failure never invalidates the last successful durable offset. */
typedef struct {
    uint64_t durable, groups, ns, max_ns;
    bool failed;
} flush_result;
/* Observe only under control. Claim with collect_locked under the same lock. */
bool rsi_flusher_ready_locked(const rs_store *s);
bool rsi_flusher_caught_up_locked(const rs_store *s);
/* Sync worker only. Enter and return with control held. False on shutdown
 * or after reporting an error. Newer requests coalesce during I/O. */
bool rsi_flusher_step_locked(rs_store *s);
void rsi_flusher_stop(rs_store *s);
void rsi_flusher_request(rs_store *s, int fd, uint64_t target);
rs_result rsi_flusher_wait(rs_store *s);
/* Take the completion in the same critical section as the FIFO snapshot. */
flush_result rsi_flusher_collect_locked(rs_store *s);
flush_result rsi_flusher_collect(rs_store *s);
#endif
