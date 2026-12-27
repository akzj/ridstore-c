#include "engine/internal.h"
#include "engine/channel.h"
#include "transaction/batch.h"
rs_result rs_begin(rs_store *s, rs_batch **out) {
    if (!out)
        return RS_INVALID;
    *out = NULL;
    if (!s)
        return RS_INVALID;
    rs_result e = rsi_batch_begin(s, out, BEGIN_LOCAL);
    if (e || *out)
        return e;
    return rsi_channel_call(s, (request){.op = BEGIN}, NULL, out, NULL);
}
rs_result rs_allocate(rs_batch *b, uint64_t *id) {
    return rs_allocate_range(b, 1, id);
}
rs_result rs_allocate_range(rs_batch *b, uint32_t count, uint64_t *first) {
    if (!b || !first || !count)
        return RS_INVALID;
    return rsi_channel_call(rsi_batch_store(b), (request){.op = ALLOCATE, .batch = b, .arg = count},
                            NULL, NULL, first);
}
rs_result rs_put(rs_batch *b, uint64_t id, const void *data, size_t n) {
    if (!b || !id || (n && !data))
        return RS_INVALID;
    if (n > UINT32_MAX)
        return RS_LIMIT;
    return rsi_channel_send(rsi_batch_store(b),
                            (request){.op = WRITE, .batch = b, .id = id, .len = (uint32_t)n}, data);
}
rs_result rs_putv(rs_batch *b, const rs_put_item *items, size_t count) {
    if (!b || !items || !count)
        return RS_INVALID;
    if (count == 1)
        return rs_put(b, items->id, items->data, items->len);
    return rsi_channel_putv(rsi_batch_store(b), b, items, count);
}
rs_result rs_delete(rs_batch *b, uint64_t id) {
    if (!id)
        return RS_INVALID;
    return rsi_channel_send(rsi_batch_store(b), (request){.op = DELETE_ID, .batch = b, .id = id},
                            NULL);
}
rs_result rs_expect(rs_batch *b, uint64_t id, const rs_token *t) {
    rs_store *s = rsi_batch_store(b);
    if (!s || !id || (t && (!t->addr || memcmp(s->format.uuid, t->store, 16))))
        return RS_INVALID;
    return rsi_channel_send(
        s, (request){.op = EXPECT, .batch = b, .id = id, .arg = t ? t->addr : 0}, NULL);
}
rs_result rs_batch_wait(rs_batch *b) {
    return rsi_channel_call(rsi_batch_store(b), (request){.op = BARRIER, .batch = b}, NULL, NULL,
                            NULL);
}
rs_result rs_abort(rs_batch *b) {
    return rsi_channel_call(rsi_batch_store(b), (request){.op = CANCEL, .batch = b}, NULL, NULL,
                            NULL);
}
rs_result rs_commit(rs_batch *b, uint64_t *seq) {
    return rsi_channel_call(rsi_batch_store(b), (request){.op = SUBMIT, .batch = b}, NULL, NULL,
                            seq);
}
