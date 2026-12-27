#ifndef RIDSTORE_PRIVATE_SEGMENT_H
#define RIDSTORE_PRIVATE_SEGMENT_H
#include "storage/storage_state.h"
#include "base/budget.h"

/* Unpublished Put references, distinct from descriptor pins. Writer only. */
void rsi_pending_acquire(segment_directory *d, uint64_t addr);
void rsi_pending_release(segment_directory *d, uint64_t addr);
/* Offline only. Legacy manifests supply the directory and require cleanup
 * after replay. For 04 build it from canonical filenames before replay. */
rs_result rsi_segments_discover(segment_directory *segments, memory_budget *budget, int directory,
                                uint32_t cut, uint32_t witness, uint32_t *highest);
rs_result rsi_segments_cleanup_legacy(segment_directory *segments, int directory, uint32_t active);
void rsi_segment_name(char path[32], uint32_t id);
enum { SEAL_BYTES = 16 };
void rsi_segment_seal(const store_format *format, uint32_t id, uint32_t end, uint8_t *out);
/* Open an existing segment. Validate the descriptor before handing it to
 * any reader. On failure no descriptor is transferred. */
rs_result rsi_segment_open_file(int dir, const store_format *format, uint32_t id, bool writable,
                                int *out, uint64_t *size);
void rsi_segment_header(const store_format *format, uint32_t id, uint8_t *h);
rs_result rsi_segment_create(int dir, const store_format *format, uint32_t id, int *out);
segment_entry *rsi_segment_find(segment_directory *d, uint32_t id);
void rsi_segment_append(segment_directory *d, uint32_t id, uint32_t end);
rs_result rsi_segments_reserve(segment_directory *d, memory_budget *budget, uint32_t count);
/* Exclusive state and cache mutex held. Descriptor detached first. */
void rsi_segment_remove(segment_directory *d, segment_entry *entry);
#endif
