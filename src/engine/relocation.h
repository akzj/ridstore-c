#ifndef RSI_RELOCATION_H
#define RSI_RELOCATION_H
#include "storage/log.h"

/* One maintenance pass owns a session. Always finish, including after a
 * read error or voluntary yield. No source descriptor is retained. */
typedef struct {
    rs_batch *pending;
    uint64_t bytes, copied;
    bool background, paused;
} relocation;

bool rsi_relocation_worthwhile(rs_store *s, uint32_t end, uint64_t live, uint32_t count);
rs_result rsi_relocation_copy(rs_store *s, relocation *moves, int fd, uint64_t addr,
                              const log_frame *frame);
rs_result rsi_relocation_finish(rs_store *s, relocation *moves, rs_result status);
#endif
