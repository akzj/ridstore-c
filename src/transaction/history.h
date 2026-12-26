#ifndef RIDSTORE_PRIVATE_HISTORY_H
#define RIDSTORE_PRIVATE_HISTORY_H
#include "ridstore.h"
rs_result rsi_history_init(rs_store *s);
void rsi_history_destroy(rs_store *s);
/* Replay or state write lock. Zero seq is a definite abort. */
void rsi_remember(rs_store *s, uint64_t id, uint64_t seq);
/* State read lock. Absence of evidence never implies abort. */
rs_batch_info rsi_history_lookup(const rs_store *s, uint64_t id);
#endif
