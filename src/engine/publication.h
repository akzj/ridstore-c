#ifndef RSI_PUBLICATION_H
#define RSI_PUBLICATION_H
#include "engine/channel.h"

/* Under the state write lock. Only the Writer stages new commits. */
void rsi_publication_add(rs_store *s, reply *ack);
/* Caller owns the returned chain until it is handed to Channel once. */
reply *rsi_publication_collect(rs_store *s, flush_result f);
void rsi_publication_submit(rs_store *s);
void rsi_publication_fence(rs_store *s);
#endif
