#include "base/budget.h"
#include "engine/channel.h"
#include "transaction/batch.h"

typedef struct {
    reply ack;
    uint64_t id;
} commit_slot;

struct rs_commit_group {
    rs_store *store;
    reply_gate gate;
    size_t capacity, used;
    commit_slot slots[];
};

rs_result rs_commit_group_create(rs_store *s, size_t capacity, rs_commit_group **out) {
    if (!out)
        return RS_INVALID;
    *out = NULL;
    if (!s || !capacity)
        return RS_INVALID;
    if (capacity > (SIZE_MAX - sizeof(rs_commit_group)) / sizeof(commit_slot))
        return RS_LIMIT;
    if (rsi_failed(s))
        return RS_IO;
    rs_commit_group *g = rsi_alloc_class(&s->budget, MEMORY_CLIENT, 1,
                                         sizeof *g + capacity * sizeof(commit_slot));
    if (!g)
        return RS_NOMEM;
    if (pthread_mutex_init(&g->gate.mutex, NULL)) {
        rsi_free(g);
        return RS_IO;
    }
    if (pthread_cond_init(&g->gate.ready, NULL)) {
        pthread_mutex_destroy(&g->gate.mutex);
        rsi_free(g);
        return RS_IO;
    }
    g->store = s;
    g->capacity = capacity;
    atomic_fetch_add(&s->writer.commit_groups, 1);
    *out = g;
    return RS_OK;
}

static rs_result submit(rs_batch *b, rs_commit_group *g, request req, const void *data) {
    if (!g || rsi_batch_store(b) != g->store)
        return RS_INVALID;
    if (g->used == g->capacity)
        return RS_BUSY;
    /* Writer can recycle b before send returns. Only the slot survives. */
    commit_slot *slot = &g->slots[g->used];
    *slot = (commit_slot){.ack.gate = &g->gate, .id = rs_batch_id(b)};
    req.batch = b;
    req.ack = &slot->ack;
    rs_result e = rsi_channel_send(g->store, req, data);
    if (!e)
        g->used++;
    return e;
}

rs_result rs_commit_async(rs_batch *b, rs_commit_group *g) {
    return submit(b, g, (request){.op = SUBMIT}, NULL);
}

rs_result rs_put_commit_async(rs_batch *b, uint64_t id, const void *data, size_t n,
                              rs_commit_group *g) {
    if (!b || !g || !id || (n && !data))
        return RS_INVALID;
    if (n > UINT32_MAX)
        return RS_LIMIT;
    return submit(b, g, (request){.op = WRITE_SUBMIT, .id = id, .len = (uint32_t)n}, data);
}

rs_result rs_commit_wait(rs_commit_group *g, rs_commit_result *results, size_t capacity,
                         size_t *count) {
    if (!g || !count)
        return RS_INVALID;
    *count = g->used;
    if (capacity < g->used)
        return RS_SMALL;
    if (!g->used)
        return RS_OK;
    if (!results)
        return RS_INVALID;
    rsi_channel_wait(&g->gate, g->used);
    for (size_t i = 0; i < g->used; i++) {
        const commit_slot *slot = &g->slots[i];
        results[i] = (rs_commit_result){.batch_id = slot->id,
                                       .commit_seq = slot->ack.rc ? 0 : slot->ack.value,
                                       .result = slot->ack.rc};
    }
    g->used = 0;
    return RS_OK;
}

rs_result rs_commit_group_destroy(rs_commit_group *g) {
    if (!g)
        return RS_INVALID;
    if (g->used)
        return RS_BUSY;
    pthread_cond_destroy(&g->gate.ready);
    pthread_mutex_destroy(&g->gate.mutex);
    rs_store *s = g->store;
    rsi_free(g);
    atomic_fetch_sub(&s->writer.commit_groups, 1);
    return RS_OK;
}
