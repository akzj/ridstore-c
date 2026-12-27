#ifndef RSI_ALLOCATOR_H
#define RSI_ALLOCATOR_H
#include "base/common.h"
/* Batch IDs need no mapping entries. Only the durable ceiling is stored. */
enum { BID_WINDOW = 16384 };
/* Writer under state write lock. Reserve high water durably before issuance. */
rs_result rsi_issue_rids(rs_store *s, uint32_t count, uint64_t *out);
rs_result rsi_reserve_bids(rs_store *s, bool relocation, uint64_t *limit);
#endif
