#include <stdbool.h>
enum fault { NONE, ALLOC, DESCRIPTOR, READ, WRITE, SYNC, FULL, PARTIAL, SHORT_WRITE, INTERRUPT };
void hold_writer(bool hold);
void wait_writer(void);
void arm(enum fault kind, unsigned nth);
bool disarm(void);
void balanced(void);
bool relocated(void);
bool frozen(void);
bool sync_pending(void);
