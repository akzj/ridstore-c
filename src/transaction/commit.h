#ifndef RIDSTORE_PRIVATE_COMMIT_H
#define RIDSTORE_PRIVATE_COMMIT_H
#include "engine/internal.h"

typedef struct {
    entry change;
    uint64_t prior; /* Nonzero only for an existing RID observed by Put. */
    bool allocated, changed;
} mutation;
/* A mutable, borrowed view valid only during stage. On success the group
 * owns encoded Put references. Skipped GC copies stay with the caller. */
typedef struct {
    uint64_t id, observed_seq;
    mutation *items;
    size_t count;
    entry *conditions;
    size_t checks;
    bool relocation;
} commit_input;

rs_result rsi_commit_init(rs_store *s);
void rsi_commit_destroy(rs_store *s);
bool rsi_commit_pending(const rs_store *s, uint64_t id);
bool rsi_commit_fits(const rs_store *s, size_t count);
static inline unsigned rsi_commit_count(const rs_store *s) {
    return s->commits.staged;
}
/* The Writer sees staged commits even before their group is published.
 * Publication moves the same sequence numbers from staged to index.seq. */
static inline uint64_t rsi_commit_visible_seq(const rs_store *s) {
    return s->index.seq + s->commits.staged;
}
/* Writer only. Lookup includes staged changes in reverse submission order. */
rs_result rsi_commit_lookup(rs_store *s, uint64_t id, uint64_t *addr);
rs_result rsi_commit_stage(rs_store *s, const commit_input *b, uint64_t *seq);
void rsi_commit_publish(rs_store *s, unsigned count);
void rsi_commit_release(rs_store *s);
#endif
