#ifndef RIDSTORE_PRIVATE_LOG_H
#define RIDSTORE_PRIVATE_LOG_H
#include "codec.h"
#include "internal.h"
#include <stdbool.h>

typedef struct {
    int fd;
    uint32_t end;
    uint64_t addr;
} record_pin;
typedef struct {
    record rec;
    uint32_t span, checksum;
} log_frame;
/* span=0 means physical short tail. Only active recovery may repair one. */
rs_result rsi_log_frame(const store_format *format, int fd, uint64_t addr, uint32_t end,
                        log_frame *frame);
rs_result rsi_log_payload(int fd, uint64_t addr, const log_frame *frame, void *data);
void rsi_segment_name(char path[32], uint32_t id);
void rsi_segment_header(rs_store *s, uint32_t id, uint8_t *h);
rs_result rsi_rotate(rs_store *s);
rs_result rsi_append(rs_store *s, record r, const void *data, bool sync, uint64_t *addr);
rs_result rsi_drain(rs_store *s, bool sync);
/* Caller holds state lock through pin. Successful pin owns its fd until close. */
rs_result rsi_log_pin(rs_store *s, uint64_t addr, record_pin *out);
rs_result rsi_log_read(const record_pin *pin, const store_format *fmt, uint64_t rid, void *buf,
                       size_t *len);
rs_result rsi_log_verify_put(rs_store *s, uint64_t addr, uint64_t rid, uint64_t batch);
#endif
