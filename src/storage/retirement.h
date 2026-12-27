#ifndef RSI_RETIREMENT_H
#define RSI_RETIREMENT_H
#include "storage/segment.h"
/* Exclusive state. Call only after a durable checkpoint excludes the source.
 * Retry the same id after a directory sync error, without reopening its file. */
rs_result rsi_segment_retire(segment_directory *d, int dir, uint32_t id);
#endif
