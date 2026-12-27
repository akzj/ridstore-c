#ifndef RSI_ADMISSION_H
#define RSI_ADMISSION_H
#include "base/common.h"
rs_result rsi_space(rs_store *s, bool maintenance, uint64_t bytes);
/* Zero-initialize once per writer drain. Never share across drains. */
typedef struct space_sample {
    uint64_t ceiling, writes, generation;
    uint32_t segment, remaining;
} space_sample;
/* Delete adds no PUT, but its Commit and Mapping still consume space. */
rs_result rsi_admit_change(rs_store *s, space_sample *sample, bool relocation, uint64_t put_bytes);
rs_result rsi_admit_control(rs_store *s, bool relocation, uint32_t type);
#endif
