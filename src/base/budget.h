#ifndef RSI_BUDGET_H
#define RSI_BUDGET_H
#include "base/common.h"
/* The budget must outlive all allocations. Growth charges both buffers. */
typedef struct {
    atomic_size_t bytes;
#ifdef RSI_MEASURE_HEAP
    atomic_size_t peak;
#endif
    size_t limit, reserve; /* Fixed before worker startup. */
} memory_budget;
typedef enum { MEMORY_CORE, MEMORY_CLIENT } memory_class;
/* Startup only. Accumulate space protected from optional allocations without charging
 * the working set until the required buffer is actually allocated. */
bool rsi_budget_reserve_buffer(memory_budget *s, size_t bytes);
void *rsi_alloc_class(memory_budget *s, memory_class kind, size_t count, size_t size);
void *rsi_grow_class(memory_budget *s, memory_class kind, void *old, size_t size);
static inline void *rsi_alloc(memory_budget *s, size_t count, size_t size) {
    return rsi_alloc_class(s, MEMORY_CORE, count, size);
}
static inline void *rsi_grow(memory_budget *s, void *old, size_t size) {
    return rsi_grow_class(s, MEMORY_CORE, old, size);
}
void rsi_free(void *p);
#endif
