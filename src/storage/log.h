#ifndef RIDSTORE_PRIVATE_LOG_H
#define RIDSTORE_PRIVATE_LOG_H
#include "base/codec.h"
#include "engine/internal.h"
#include <stdbool.h>

#include "storage/segment_cache.h"
typedef struct {
    record rec;
    uint32_t span, checksum;
} log_frame;
/* span=0 means physical short tail. Only active recovery may repair one. */
rs_result rsi_log_frame(const store_format *format, int fd, uint64_t addr, uint32_t end,
                        log_frame *frame);
rs_result rsi_log_payload(int fd, uint64_t addr, const log_frame *frame, void *data);
rs_result rsi_rotate(rs_store *s);
rs_result rsi_append(rs_store *s, record r, const void *data, bool sync, uint64_t *addr);
/* Transfer reads an immutable tail. Complete under the state write lock. */
rs_result rsi_log_transfer(const log_state *log, bool sync);
rs_result rsi_log_complete(rs_store *s, rs_result e);
rs_result rsi_drain(rs_store *s, bool sync);
rs_result rsi_log_read(const record_pin *pin, const store_format *fmt, uint64_t rid, void *buf,
                       size_t *len);
rs_result rsi_log_verify_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t batch);
#endif
