#ifndef RSI_ADMISSION_H
#define RSI_ADMISSION_H
#include "base/common.h"
rs_result rsi_space(rs_store *s, bool maintenance, uint64_t bytes);
/* Zero-initialize once per writer drain. Never share across drains. */
typedef struct space_sample {
    uint64_t ceiling, writes, generation;
    uint32_t segment, remaining;
} space_sample;
rs_result rsi_admit_put(rs_store *s, space_sample *sample, bool relocation, uint32_t len);
#endif
