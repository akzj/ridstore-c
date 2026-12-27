#ifndef RSI_SEGMENT_CACHE_H
#define RSI_SEGMENT_CACHE_H
#include "storage/segment.h"
typedef struct {
    int fd;
    uint32_t end;
    uint64_t addr;
    struct segment_slot *slot;
} record_pin;

rs_result rsi_segments_init(segment_directory *d, const store_format *format,
                            memory_budget *budget, uint32_t limit);
void rsi_segments_destroy(segment_directory *d);
/* Acquire with state lock. On BUSY drop it, wait and repeat the mapping lookup.
 * A pin holds a stable slot, never a pointer into the resizable directory. */
rs_result rsi_segment_pin(segment_directory *d, int dir, const log_state *log, uint64_t addr,
                          record_pin *out, uint64_t *epoch);
rs_result rsi_segment_wait(segment_directory *d, uint64_t epoch, const struct timespec *deadline);
void rsi_segment_unpin(segment_directory *d, record_pin *pin);
/* Retirement only. Drop the directory entry and invalidate future pins.
 * Current readers retain their descriptor through last unpin. */
void rsi_segment_detach(segment_directory *d, segment_entry *entry);
void rsi_segment_stats(segment_directory *d, rs_stats *out);
/* Offline replay owns and closes this descriptor. */
rs_result rsi_segment_open(segment_directory *d, int dir, const log_state *log, uint64_t addr,
                           record_pin *out);
#endif
