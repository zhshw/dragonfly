// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdlib.h>
#include <time.h>

// Shift CLOCK_REALTIME by STREAM_CLOCK_OFFSET_MS. Monotonic clocks are unchanged.
static int (*real_clock_gettime)(clockid_t, struct timespec*);
static long long offset_ms;

__attribute__((constructor)) static void init(void) {
  real_clock_gettime = dlsym(RTLD_NEXT, "clock_gettime");
  const char* value = getenv("STREAM_CLOCK_OFFSET_MS");
  offset_ms = value ? atoll(value) : 0;
}

int clock_gettime(clockid_t clock, struct timespec* ts) {
  int result = real_clock_gettime(clock, ts);
  if (result == 0 && clock == CLOCK_REALTIME && offset_ms != 0) {
    long long ns = ts->tv_nsec + (offset_ms % 1000) * 1000000;
    ts->tv_sec += offset_ms / 1000 + ns / 1000000000;
    ns %= 1000000000;
    if (ns < 0) {
      ns += 1000000000;
      ts->tv_sec -= 1;
    }
    ts->tv_nsec = ns;
  }
  return result;
}
