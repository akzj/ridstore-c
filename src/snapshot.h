#ifndef RIDSTORE_PRIVATE_SNAPSHOT_H
#define RIDSTORE_PRIVATE_SNAPSHOT_H
#include "backend.h"
rs_result rsi_snapshot_directory(rs_store *s, snapshot_state *base, size_t pages);
#endif
