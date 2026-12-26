#include "internal.h"
#include "log.h"
#include "batch.h"
#include "mapping.h"
#include "io.h"

rs_result rs_get(rs_store *s, uint64_t id, void *buf, size_t *len, rs_token *t) {
    if (!s || !id || !len || (!buf && *len))
        return RS_INVALID;
    record_pin pin;
    uint64_t a = 0, epoch = 0;
    struct timespec deadline = {0};
    rs_result e;
    for (;;) {
        pthread_rwlock_rdlock(&s->lock);
        e = rsi_mapping_get(s, id, &a);
        if (!e)
            e = a ? rsi_segment_pin(s, a, &pin, &epoch) : RS_NOT_FOUND;
        pthread_rwlock_unlock(&s->lock);
        if (e != RS_BUSY)
            break;
        struct timespec now = rsi_after_ms(0);
        if (!deadline.tv_sec)
            deadline = rsi_after_ms(100);
        else if (now.tv_sec > deadline.tv_sec ||
                 (now.tv_sec == deadline.tv_sec && now.tv_nsec >= deadline.tv_nsec))
            return RS_BUSY;
        e = rsi_segment_wait(s, epoch, &deadline);
        if (e)
            return e;
    }
    if (e)
        return e;
    rs_test_point("reader-pinned");
    e = rsi_log_read(&pin, &s->format, id, buf, len);
    rsi_segment_unpin(s, &pin);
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
                   .live_records = s->segments.entries[s->segments.count - 1].live,
                   .active_segment = s->log.seg,
                   .delta_entries = s->index.active.used,
                   .log_bytes = s->log.end,
                   .sync_groups = s->writer.sync_groups};
    rs_result e = s->failed ? RS_IO : RS_OK;
    st.sealed_segments = s->segments.count - 1;
    for (uint32_t i = 0; i < st.sealed_segments; i++) {
        segment_entry *entry = &s->segments.entries[i];
        st.live_records += entry->live;
        st.log_bytes += entry->end;
        if (entry->pending)
            st.pinned_segments++;
    }
    rsi_segment_stats(s, &st);
    st.frozen_entries = s->index.frozen.used;
    st.buffered_bytes = s->log.buffered;
    st.memory_bytes = atomic_load(&s->budget.bytes);
    st.buffer_writes = s->log.writes;
    st.synced_batches = s->writer.synced_batches;
    st.group_sync_ns = s->writer.sync_ns;
    st.group_sync_max_ns = s->writer.sync_max_ns;
    st.recovery_ns = s->recovery_ns;
    st.replayed_commits = s->replayed_commits;
    st.checkpoint_build_ns = s->maintenance.build_ns;
    st.checkpoint_install_ns = s->maintenance.install_ns;
    st.mapping_hits = atomic_load(&s->mapping_hits);
    st.mapping_misses = atomic_load(&s->mapping_misses);
    st.space_available = s->budget.available;
    st.space_rejections = s->budget.rejections;
    st.gc_scans = atomic_load(&s->maintenance.scans);
    st.gc_scan_bytes = atomic_load(&s->maintenance.scan_bytes);
    st.gc_copy_bytes = atomic_load(&s->maintenance.copy_bytes);
    st.gc_yields = atomic_load(&s->maintenance.yields);
    st.checkpoints = s->maintenance.checkpoints;
    st.reclaimed_segments = s->maintenance.reclaimed;
    st.maintenance_error = s->maintenance.error;
    pthread_mutex_lock(&s->control);
    st.open_batches = rsi_batch_count(s);
    st.queued_requests = s->writer.queued;
    st.queued_bytes = s->writer.queued_bytes;
    st.queue_waits = s->writer.waits;
    pthread_mutex_unlock(&s->control);
    if (!e)
        *out = st;
    pthread_rwlock_unlock(&s->lock);
    return e;
}
