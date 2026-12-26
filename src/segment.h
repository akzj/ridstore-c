#ifndef RIDSTORE_PRIVATE_SEGMENT_H
#define RIDSTORE_PRIVATE_SEGMENT_H
#include "internal.h"

typedef struct {
    int fd;
    uint32_t end;
    uint64_t addr;
    struct segment_slot *slot;
} record_pin;

/* Unpublished Put references, distinct from descriptor pins. Writer only. */
void rsi_pending_acquire(rs_store *s, uint64_t addr);
void rsi_pending_release(rs_store *s, uint64_t addr);
void rsi_segment_name(char path[32], uint32_t id);
void rsi_segment_header(rs_store *s, uint32_t id, uint8_t *h);
rs_result rsi_segment_create(rs_store *s, uint32_t id, int *out);
rs_result rsi_segments_init(rs_store *s);
void rsi_segments_destroy(rs_store *s);
segment_entry *rsi_segment_find(segment_directory *d, uint32_t id);
void rsi_segment_append(segment_directory *d, uint32_t id, uint32_t end);
rs_result rsi_segments_reserve(rs_store *s, uint32_t count);
/* Acquire with state lock. On BUSY drop it, wait and repeat the mapping lookup.
 * A pin holds a stable slot, never a pointer into the resizable directory. */
rs_result rsi_segment_pin(rs_store *s, uint64_t addr, record_pin *out, uint64_t *epoch);
rs_result rsi_segment_wait(rs_store *s, uint64_t epoch, const struct timespec *deadline);
void rsi_segment_unpin(rs_store *s, record_pin *pin);
void rsi_segment_retire(rs_store *s, uint32_t id);
void rsi_segment_stats(rs_store *s, rs_stats *out);
/* Offline replay owns and closes this descriptor. */
rs_result rsi_segment_open(rs_store *s, uint64_t addr, record_pin *out);
#endif
