#ifndef LAKE_NATIVE_PROFILE_H
#define LAKE_NATIVE_PROFILE_H
#include "postgres.h"
#include <time.h>
typedef struct LnpMark { double wall, cpu; int depth; } LnpMark;
extern PGDLLEXPORT bool LnpEnabled;
extern PGDLLEXPORT LnpMark LnpEnter(void);
extern PGDLLEXPORT void LnpLeave(LnpMark mark, int metric, uint64 amount);
#endif
