#include "internal.h"
#include "runtime.h"
#include "batch.h"
#include "log.h"
#include "io.h"
#include <errno.h>

typedef enum {
    BEGIN,
    BEGIN_RELOCATION,
    ALLOCATE,
    WRITE,
    DELETE_ID,
    EXPECT,
    CANCEL,
    SUBMIT
} operation;
typedef struct request {
    operation op;
    rs_batch *b;
    rs_batch **out;
    uint64_t id, staged_seq, *result;
    const void *data;
    size_t len;
    rs_result rc;
    bool done;
    pthread_cond_t ready;
    struct request *next;
} request;

static rs_result execute(rs_store *s, request *j) {
    switch (j->op) {
    case BEGIN:
    case BEGIN_RELOCATION:
        return rsi_batch_begin(s, j->out, j->op == BEGIN_RELOCATION);
    case ALLOCATE:
        return rsi_batch_allocate(j->b, j->result);
    case WRITE:
        return rsi_batch_put(j->b, j->id, j->data, j->len);
    case DELETE_ID:
        return rsi_batch_delete(j->b, j->id);
    case EXPECT:
        return rsi_batch_expect(j->b, j->id, j->data);
    case CANCEL:
        return rsi_batch_abort(j->b);
    default:
        return RS_INVALID;
    }
}

static void run_group(rs_store *s, request *list, size_t budget) {
    rs_result prior = s->failed ? RS_IO : RS_OK;
    if (!prior && budget > s->format.delta_limit - s->index.active.used) {
        rsi_wait_for_snapshot_locked(s);
        if (s->failed)
            prior = RS_IO;
        else if (budget > s->format.delta_limit - s->index.active.used)
            prior = rsi_checkpoint_locked(s, 0);
    }
    bool wrote = false;
    for (request *j = list; j; j = j->next) {
        uint64_t seq = 0;
        j->rc = prior ? prior : rsi_batch_stage(j->b, &seq);
        if (!j->rc) {
            j->staged_seq = seq;
            wrote = true;
        }
        rsi_batch_finish(j->b);
    }
    if (!wrote)
        return;
    rs_test_point("before-commit-sync");
    if (rsi_drain(s, true)) {
        for (request *j = list; j; j = j->next)
            if (!j->rc)
                j->rc = RS_UNKNOWN;
    } else {
        rs_test_point("after-commit-sync");
        s->writer.sync_groups++;
        for (request *j = list; j; j = j->next)
            if (!j->rc && j->result)
                *j->result = j->staged_seq;
    }
}

static bool expired(struct timespec end) {
    struct timespec t = rsi_after_ms(0);
    return t.tv_sec > end.tv_sec || (t.tv_sec == end.tv_sec && t.tv_nsec >= end.tv_nsec);
}

/* Borrowing lasts through the reply. Only the writer mutates batch contents.
 * Never take the state lock while holding the queue mutex. */
void *rsi_writer_main(void *arg) {
    rs_store *s = arg;
    bool armed = false;
    struct timespec deadline = {0};
    for (;;) {
        pthread_mutex_lock(&s->control);
        while (!s->writer.head && !s->writer.stop) {
            if (!armed)
                pthread_cond_wait(&s->writer.ready, &s->control);
            else if (pthread_cond_timedwait(&s->writer.ready, &s->control, &deadline) == ETIMEDOUT)
                break;
        }
        request *list = s->writer.head;
        if (!list && s->writer.stop) {
            pthread_mutex_unlock(&s->control);
            break;
        }
        size_t budget = 0;
        if (list) {
            request *last = list;
            if (list->op == SUBMIT) {
                budget = rsi_batch_size(list->b);
                for (unsigned n = 1; n < 32 && last->next && last->next->op == SUBMIT; n++) {
                    if (budget + rsi_batch_size(last->next->b) > s->format.delta_limit)
                        break;
                    last = last->next;
                    budget += rsi_batch_size(last->b);
                }
            }
            s->writer.head = last->next;
            if (!s->writer.head)
                s->writer.tail = NULL;
            last->next = NULL;
            for (request *j = list; j; j = j->next) {
                s->writer.queued--;
                s->writer.queued_bytes -= j->len;
            }
            pthread_cond_broadcast(&s->writer.space);
        }
        pthread_mutex_unlock(&s->control);
        pthread_rwlock_wrlock(&s->lock);
        if (s->log.buffered && expired(s->log.deadline))
            rsi_drain(s, false);
        if (list) {
            if (list->op == SUBMIT)
                run_group(s, list, budget);
            else
                list->rc = execute(s, list);
        }
        armed = s->log.buffered && !s->failed;
        deadline = s->log.deadline;
        pthread_rwlock_unlock(&s->lock);
        pthread_mutex_lock(&s->control);
        for (request *j = list; j; j = j->next) {
            j->done = true;
            pthread_cond_signal(&j->ready);
        }
        pthread_mutex_unlock(&s->control);
    }
    return NULL;
}

static rs_result submit(rs_store *s, request j) {
    if (!s)
        return RS_INVALID;
    if (j.len > s->format.max_value || j.len > s->options.queue_bytes)
        return RS_LIMIT;
    if (pthread_cond_init(&j.ready, NULL)) {
        if (j.op == SUBMIT || j.op == CANCEL) {
            pthread_rwlock_wrlock(&s->lock);
            rsi_batch_finish(j.b);
            pthread_rwlock_unlock(&s->lock);
        }
        return RS_IO;
    }
    pthread_mutex_lock(&s->control);
    while (s->writer.queued >= s->options.queue_depth ||
           s->writer.queued_bytes > s->options.queue_bytes - j.len) {
        s->writer.waits++;
        rs_test_point("queue-wait");
        pthread_cond_wait(&s->writer.space, &s->control);
    }
    if (s->writer.tail)
        s->writer.tail->next = &j;
    else
        s->writer.head = &j;
    s->writer.tail = &j;
    s->writer.queued++;
    s->writer.queued_bytes += j.len;
    pthread_cond_signal(&s->writer.ready);
    while (!j.done)
        pthread_cond_wait(&j.ready, &s->control);
    pthread_mutex_unlock(&s->control);
    pthread_cond_destroy(&j.ready);
    return j.rc;
}

rs_result rs_begin(rs_store *s, rs_batch **b) {
    return submit(s, (request){.op = BEGIN, .out = b});
}
rs_result rs_allocate(rs_batch *b, uint64_t *id) {
    return submit(rsi_batch_store(b), (request){.op = ALLOCATE, .b = b, .result = id});
}
rs_result rs_put(rs_batch *b, uint64_t id, const void *data, size_t n) {
    return submit(rsi_batch_store(b),
                  (request){.op = WRITE, .b = b, .id = id, .data = data, .len = n});
}
rs_result rs_delete(rs_batch *b, uint64_t id) {
    return submit(rsi_batch_store(b), (request){.op = DELETE_ID, .b = b, .id = id});
}
rs_result rs_expect(rs_batch *b, uint64_t id, const rs_token *t) {
    return submit(rsi_batch_store(b), (request){.op = EXPECT, .b = b, .id = id, .data = t});
}
rs_result rs_abort(rs_batch *b) {
    return submit(rsi_batch_store(b), (request){.op = CANCEL, .b = b});
}
rs_result rs_commit(rs_batch *b, uint64_t *seq) {
    return submit(rsi_batch_store(b), (request){.op = SUBMIT, .b = b, .result = seq});
}

rs_result rsi_relocation_begin(rs_store *s, rs_batch **out) {
    return submit(s, (request){.op = BEGIN_RELOCATION, .out = out});
}
