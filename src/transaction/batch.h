#ifndef RIDSTORE_PRIVATE_BATCH_H
#define RIDSTORE_PRIVATE_BATCH_H
#include "base/codec.h"
#include <stdbool.h>

struct space_sample;

/* Batch contents are private to batch.c. The writer owns mutation.
 * Other threads may inspect pins under the state lock. */
rs_store *rsi_batch_store(const rs_batch *b);
rs_result rsi_batch_error(const rs_batch *b);
void rsi_batch_fail(rs_batch *b, rs_result error);
/* Requires exclusive state access, or state read lock plus control. */
size_t rsi_batch_count(const rs_store *s);
size_t rsi_batch_size(const rs_batch *b);
void rsi_batch_dispose(rs_store *s);
bool rsi_batch_try_begin(rs_store *s, rs_batch **out);
rs_result rsi_batch_begin(rs_store *s, rs_batch **out, bool relocation);
rs_result rsi_batch_allocate(rs_batch *b, uint32_t count, uint64_t *first);
rs_result rsi_batch_put(rs_batch *b, uint64_t id, record_payload p, size_t n,
                        struct space_sample *sample);
rs_result rsi_batch_delete(rs_batch *b, uint64_t id);
rs_result rsi_batch_expect(rs_batch *b, uint64_t id, uint64_t expected);
rs_result rsi_batch_abort(rs_batch *b);
void rsi_batch_finish(rs_batch *b, rs_result result);
/* Stages a commit under the state write lock. The writer owns the sync barrier. */
rs_result rsi_batch_stage(rs_batch *b, uint64_t *seq);
#endif
