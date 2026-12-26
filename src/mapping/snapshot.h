#ifndef RIDSTORE_PRIVATE_SNAPSHOT_H
#define RIDSTORE_PRIVATE_SNAPSHOT_H
#include "mapping/backend.h"
rs_result rsi_snapshot_directory(mapping *s, backend_state *base, size_t pages);
#endif
