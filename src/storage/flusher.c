#include "storage/flusher.h"
#include "base/io.h"
#include <assert.h>

/* All cross-thread state is under control. Never take the state lock here. */
void *rsi_flusher_main(void *arg) {
    rs_store *s = arg;
    flusher_state *f = &s->flusher;
    pthread_mutex_lock(&s->control);
    while (!f->failed) {
        while (!f->stop && f->requested == f->durable)
            pthread_cond_wait(&f->kick, &s->control);
        if (f->requested == f->durable)
            break;
        /* Writes racing this call are covered only by a later sync. */
        uint64_t target = f->requested;
        int fd = f->fd;
        pthread_mutex_unlock(&s->control);
        uint64_t start = rsi_now_ns();
        rs_result rc = rsi_flush(fd);
        uint64_t ns = rsi_elapsed_ns(start);
        if (!rc)
            rs_test_point("publish-wait");
        pthread_mutex_lock(&s->control);
        if (rc)
            f->failed = true;
        else {
            f->durable = target;
            f->groups++;
            f->ns += ns;
            if (ns > f->max_ns)
                f->max_ns = ns;
        }
        if (!s->writer.completion && !s->writer.queued)
            pthread_cond_signal(&s->writer.ready);
        s->writer.completion = true;
        if (f->waiting && (f->failed || f->requested == f->durable))
            pthread_cond_signal(&f->done);
    }
    pthread_mutex_unlock(&s->control);
    return NULL;
}

void rsi_flusher_request(rs_store *s, int fd, uint64_t target) {
    flusher_state *f = &s->flusher;
    pthread_mutex_lock(&s->control);
    assert(target > f->requested);
    assert(f->requested == f->durable || f->fd == fd);
    if (f->requested == f->durable)
        pthread_cond_signal(&f->kick);
    f->requested = target;
    f->fd = fd;
    pthread_mutex_unlock(&s->control);
}

rs_result rsi_flusher_wait(rs_store *s) {
    flusher_state *f = &s->flusher;
    pthread_mutex_lock(&s->control);
    /* Only the descriptor owner can wait. Checkpoint cuts exclude pending
     * commits, and close joins the Writer before draining the log. */
    while (!f->failed && f->requested != f->durable) {
        assert(!f->waiting);
        f->waiting = true;
        pthread_cond_wait(&f->done, &s->control);
        f->waiting = false;
    }
    rs_result e = f->failed ? RS_IO : RS_OK;
    pthread_mutex_unlock(&s->control);
    return e;
}

flush_result rsi_flusher_collect_locked(rs_store *s) {
    flusher_state *f = &s->flusher;
    flush_result result = {f->durable, f->groups, f->ns, f->max_ns, f->failed};
    s->writer.completion = false;
    return result;
}

flush_result rsi_flusher_collect(rs_store *s) {
    pthread_mutex_lock(&s->control);
    flush_result result = rsi_flusher_collect_locked(s);
    pthread_mutex_unlock(&s->control);
    return result;
}

void rsi_flusher_stop(rs_store *s) {
    pthread_mutex_lock(&s->control);
    s->flusher.stop = true;
    pthread_cond_signal(&s->flusher.kick);
    pthread_mutex_unlock(&s->control);
    pthread_join(s->flusher.thread, NULL);
}
