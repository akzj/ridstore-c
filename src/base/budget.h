#ifndef RSI_BUDGET_H
#define RSI_BUDGET_H
#include "base/common.h"
/* The budget must outlive all allocations. Growth charges both buffers. */
typedef struct {
    atomic_size_t bytes;
#ifdef RSI_MEASURE_HEAP
    atomic_size_t peak;
#endif
    size_t limit;
} memory_budget;
void *rsi_alloc(memory_budget *s, size_t count, size_t size);
void *rsi_grow(memory_budget *s, void *old, size_t size);
void rsi_free(void *p);
#endif
