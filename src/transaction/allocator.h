#ifndef RSI_ALLOCATOR_H
#define RSI_ALLOCATOR_H
#include "base/common.h"
/* Writer under state write lock. Reserve high water durably before issuance. */
rs_result rsi_issue(rs_store *s, bool batch, uint32_t count, uint64_t *out);
#endif
