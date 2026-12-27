#ifndef RSI_DEADLINE_H
#define RSI_DEADLINE_H
#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <time.h>

/* Elapsed-time limits must survive wall-clock corrections. Callers retain
 * one absolute deadline across wakeups, lock changes and predicate retries. */
static inline struct timespec rsi_after_ms(uint32_t ms) {
    struct timespec t = {0};
    clock_gettime(CLOCK_MONOTONIC, &t);
    t.tv_sec += ms / 1000;
    t.tv_nsec += (ms % 1000) * 1000000L;
    if (t.tv_nsec >= 1000000000L) {
        t.tv_nsec -= 1000000000L;
        t.tv_sec++;
    }
    return t;
}

static inline bool rsi_expired(struct timespec end) {
    struct timespec now = rsi_after_ms(0);
    return now.tv_sec > end.tv_sec || (now.tv_sec == end.tv_sec && now.tv_nsec >= end.tv_nsec);
}

static inline int rsi_cond_init(pthread_cond_t *cond) {
#ifdef __APPLE__
    return pthread_cond_init(cond, NULL);
#else
    pthread_condattr_t attr;
    int rc = pthread_condattr_init(&attr);
    if (rc)
        return rc;
    rc = pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    if (!rc)
        rc = pthread_cond_init(cond, &attr);
    pthread_condattr_destroy(&attr);
    return rc;
#endif
}

static inline int rsi_wait_until(pthread_cond_t *cond, pthread_mutex_t *mutex,
                                 const struct timespec *end) {
#ifdef __APPLE__
    /* Darwin has no pthread_condattr_setclock. Recompute the remaining
     * duration from the original deadline, never from the wall clock. */
    struct timespec now = rsi_after_ms(0);
    struct timespec left = {end->tv_sec - now.tv_sec, end->tv_nsec - now.tv_nsec};
    if (left.tv_nsec < 0) {
        left.tv_nsec += 1000000000L;
        left.tv_sec--;
    }
    if (left.tv_sec < 0 || (!left.tv_sec && !left.tv_nsec))
        return ETIMEDOUT;
    return pthread_cond_timedwait_relative_np(cond, mutex, &left);
#else
    return pthread_cond_timedwait(cond, mutex, end);
#endif
}
#endif
