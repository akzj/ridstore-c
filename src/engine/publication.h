#ifndef RSI_PUBLICATION_H
#define RSI_PUBLICATION_H
#include "engine/channel.h"

/* Writer-owned. Never retain a ring address or a recycled batch. */
typedef struct {
    uint64_t end;
    reply *acks;
} pending_commit;
typedef struct {
    pending_commit entries[COMMIT_GROUP_LIMIT];
    uint64_t requested;
} publication;

void rsi_publication_add(rs_store *s, publication *p, reply *ack);
/* Caller owns the returned chain until it is handed to Channel once. */
reply *rsi_publication_collect(rs_store *s, publication *p, flush_result f);
void rsi_publication_submit(rs_store *s, publication *p);
void rsi_publication_fence(rs_store *s, publication *p);
#endif
