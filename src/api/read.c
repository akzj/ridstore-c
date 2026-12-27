#include "engine/internal.h"
#include "storage/log.h"
#include "storage/index.h"
#include "base/deadline.h"

rs_result rs_get(rs_store *s, uint64_t id, void *buf, size_t *len, rs_token *t) {
    if (!s || !id || !len || (!buf && *len))
        return RS_INVALID;
    record_pin pin;
    uint64_t a = 0, epoch = 0;
    struct timespec deadline = {0};
    bool waiting = false;
    rs_result e;
    for (;;) {
        pthread_rwlock_rdlock(&s->lock);
        e = rsi_index_read_locked(s, id, &a);
        if (!e)
            e = a ? rsi_segment_pin(&s->segments, s->dir, &s->log, a, &pin, &epoch) : RS_NOT_FOUND;
        pthread_rwlock_unlock(&s->lock);
        if (e != RS_BUSY)
            break;
        if (!waiting) {
            deadline = rsi_after_ms(100);
            waiting = true;
        } else if (rsi_expired(deadline))
            return RS_BUSY;
        e = rsi_segment_wait(&s->segments, epoch, &deadline);
        if (e)
            return e;
    }
    if (e)
        return e;
    rs_test_point("reader-pinned");
    e = rsi_log_read(&pin, &s->format, id, buf, len);
    rsi_segment_unpin(&s->segments, &pin);
    if (!e && t) {
        memcpy(t->instance, s->instance, 16);
        t->addr = a;
    }
    return e;
}
