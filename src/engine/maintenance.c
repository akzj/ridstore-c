#include "base/deadline.h"
#include "engine/internal.h"
#include "engine/runtime.h"
#include "base/io.h"
#include "base/codec.h"
#include <errno.h>

/* Sealed count bounds useful work. Stop on the first empty scan, error,
 * or elapsed budget. A single relocation is never interrupted mid-flight. */
static rs_result reclaim_tick(rs_store *s, uint32_t sealed) {
    enum { MAX_RETIRE = 16, BUDGET_NS = 8000000 };
    struct timespec start;
    if (clock_gettime(CLOCK_MONOTONIC, &start))
        return RS_IO;
    uint64_t rate = s->options.gc_bytes_per_second;
    if (rate) {
        maintenance_state *m = &s->maintenance;
        uint64_t ns = (uint64_t)start.tv_sec * 1000000000 + start.tv_nsec;
        uint64_t cap = rsi_span(PUT, s->format.max_value);
        if (cap < rate)
            cap = rate;
        if (!m->last_ns)
            m->credit = rate;
        else {
            uint64_t elapsed = ns - m->last_ns;
            uint64_t secs = elapsed / 1000000000;
            uint64_t earned =
                secs > cap / rate ? cap : secs * rate + (elapsed % 1000000000) * rate / 1000000000;
            if (earned) {
                m->credit += earned;
                if (m->credit > cap)
                    m->credit = cap;
            } else
                ns = m->last_ns;
        }
        m->last_ns = ns;
    }
    for (uint32_t i = 0; i < sealed && i < MAX_RETIRE; i++) {
        if (i) {
            struct timespec now;
            if (clock_gettime(CLOCK_MONOTONIC, &now))
                return RS_IO;
            if ((now.tv_sec - start.tv_sec) * 1000000000LL + now.tv_nsec - start.tv_nsec >=
                BUDGET_NS)
                break;
        }
        rs_result e = rsi_compact_locked(s, NULL, true);
        if (e == RS_BUSY)
            return RS_OK;
        if (e)
            return e;
    }
    return RS_OK;
}

void *rsi_maintenance_main(void *arg) {
    rs_store *s = arg;
    pthread_mutex_lock(&s->control);
    while (!s->maintenance.stop) {
        struct timespec until = rsi_after_ms(s->options.maintenance_ms);
        while (!s->maintenance.stop &&
               rsi_wait_until(&s->maintenance.tick, &s->control, &until) != ETIMEDOUT) {
        }
        if (s->maintenance.stop)
            break;
        pthread_mutex_unlock(&s->control);
        rs_test_point("maintenance-due");
        pthread_mutex_lock(&s->maintenance.serial);
        /* Close writes stop under both serial and control. It may have
         * won serial after this tick dropped control. */
        if (s->maintenance.stop) {
            pthread_mutex_unlock(&s->maintenance.serial);
            return NULL;
        }
        pthread_rwlock_wrlock(&s->lock);
        rs_result e = RS_OK;
        if (rsi_failed(s))
            e = RS_IO;
        else if (s->index.active.used &&
                 (s->index.active.used * 4 >= s->format.delta_limit * 3ull ||
                  s->log.seg > (s->index.base.cut >> 32)))
            e = rsi_checkpoint_locked(s);
        uint32_t sealed = s->segments.count - 1;
        pthread_rwlock_unlock(&s->lock);
        if (!e && sealed && !s->options.disable_segment_gc)
            e = reclaim_tick(s, sealed);
        pthread_rwlock_wrlock(&s->lock);
        s->maintenance.error = e == RS_NOT_FOUND ? RS_OK : e;
        pthread_rwlock_unlock(&s->lock);
        pthread_mutex_unlock(&s->maintenance.serial);
        pthread_mutex_lock(&s->control);
    }
    pthread_mutex_unlock(&s->control);
    return NULL;
}

rs_result rs_set_background_gc(rs_store *s, int enabled) {
    if (!s || (enabled && !s->options.maintenance_ms))
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance.serial);
    s->options.disable_segment_gc = !enabled;
    pthread_mutex_unlock(&s->maintenance.serial);
    return RS_OK;
}
