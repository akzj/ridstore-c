#ifndef RIDSTORE_PRIVATE_MANIFEST_H
#define RIDSTORE_PRIVATE_MANIFEST_H
#include "engine/internal.h"

enum { CURRENT_BYTES = 92 };
rs_result rsi_install(rs_store *s, const backend_state *base);
rs_result rsi_manifest_load(rs_store *s);
#endif
