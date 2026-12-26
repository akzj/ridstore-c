#include "internal.h"
#include "log.h"
#include "batch.h"
#include "mapping.h"
#include <unistd.h>

rs_result rs_get(rs_store *s, uint64_t id, void *buf, size_t *len, rs_token *t) {
    if (!s || !id || !len || (!buf && *len))
        return RS_INVALID;
    pthread_rwlock_rdlock(&s->lock);
    if (s->failed) {
        pthread_rwlock_unlock(&s->lock);
        return RS_IO;
    }
    uint64_t a = 0;
    rs_result e = rsi_mapping_get(s, id, &a);
    if (e || !a) {
        pthread_rwlock_unlock(&s->lock);
        return e ? e : RS_NOT_FOUND;
    }
    record_pin pin;
    e = rsi_log_pin(s, a, &pin);
    pthread_rwlock_unlock(&s->lock);
    if (e)
        return e;
    rs_test_point("reader-pinned");
    e = rsi_log_read(&pin, &s->format, id, buf, len);
    close(pin.fd);
    if (!e && t) {
        memcpy(t->store, s->format.uuid, 16);
        t->addr = a;
    }
    return e;
}

rs_result rs_status(rs_store *s, rs_stats *out) {
    if (!s || !out)
        return RS_INVALID;
    pthread_rwlock_rdlock(&s->lock);
    rs_stats st = {.commit_seq = s->index.seq,
                   .covered_seq = s->base.covered,
                   .live_records = s->base.live,
                   .active_segment = s->log.seg,
                   .open_batches = s->txn.batches,
                   .delta_entries = s->index.active.used,
                   .log_bytes = s->log.end,
                   .sync_groups = s->writer.sync_groups};
    rs_result e = s->failed ? RS_IO : RS_OK;
    for (uint32_t i = 1; i < s->log.seg; i++) {
        if (!s->log.ends[i - 1])
            continue;
        st.sealed_segments++;
        st.log_bytes += s->log.ends[i - 1];
        if (rsi_batch_pins(s, i))
            st.pinned_segments++;
    }
    st.frozen_entries = s->index.frozen.used;
    st.buffered_bytes = s->log.buffered;
    st.memory_bytes = atomic_load(&s->budget.bytes);
    st.buffer_writes = s->log.writes;
    st.checkpoints = s->maintenance.checkpoints;
    st.reclaimed_segments = s->maintenance.reclaimed;
    st.maintenance_error = s->maintenance.error;
    pthread_mutex_lock(&s->control);
    st.queued_requests = s->writer.queued;
    st.queued_bytes = s->writer.queued_bytes;
    st.queue_waits = s->writer.waits;
    pthread_mutex_unlock(&s->control);
    if (!e)
        e = rsi_mapping_count(s, &st.live_records);
    if (!e)
        *out = st;
    pthread_rwlock_unlock(&s->lock);
    return e;
}
