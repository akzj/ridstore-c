#ifndef RSI_INDEX_H
#define RSI_INDEX_H
#include "engine/internal.h"
#include "mapping/mapping.h"
/* Enter and leave with the state read lock. May drop it during lookup.
 * Never retain directory entries across this call. */
rs_result rsi_index_read_locked(rs_store *s, uint64_t id, uint64_t *out);
/* Writer only. Enter and return with the state write lock. */
rs_result rsi_index_writer_locked(rs_store *s, uint64_t id, uint64_t *out);
static inline rs_result rsi_index_reserve(rs_store *s, size_t extra) {
    return rsi_mapping_reserve(&s->index, extra, s->format.delta_limit);
}
/* Replay before workers start. Publication holds the state write lock. */
rs_result rsi_index_open(rs_store *s);
rs_result rsi_index_verify(rs_store *s);
rs_result rsi_index_recount(rs_store *s);
void rsi_index_publish(rs_store *s, const uint8_t *p, uint32_t len, const uint32_t *prior);
#endif
