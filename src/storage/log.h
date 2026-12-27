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
/* Check the fields available before the full header and its CRC arrive. */
bool rsi_log_fits(const store_format *fmt, uint32_t off, uint32_t type, uint32_t len);
/* span=0 means physical short tail. Only active recovery may repair one. */
rs_result rsi_log_frame(const store_format *format, int fd, uint64_t addr, uint32_t end,
                        log_frame *frame);
rs_result rsi_log_payload(int fd, uint64_t addr, const log_frame *frame, void *data);
size_t rsi_log_buffer_size(const rs_store *s);
rs_result rsi_rotate(rs_store *s);
rs_result rsi_append(rs_store *s, record r, record_payload data, bool sync, uint64_t *addr);
/* Writer only. May drop state while transferring the immutable tail. */
rs_result rsi_write_tail(rs_store *s);
rs_result rsi_drain(rs_store *s, bool sync);
rs_result rsi_log_read(const record_pin *pin, const store_format *fmt, uint64_t rid, void *buf,
                       size_t *len);
rs_result rsi_log_verify_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t batch);
#endif
