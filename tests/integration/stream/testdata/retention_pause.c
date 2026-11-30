// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <string.h>
#include <unistd.h>

static int (*real_unlinkat)(int, const char*, int);

__attribute__((constructor)) static void init(void) {
  real_unlinkat = dlsym(RTLD_NEXT, "unlinkat");
}

static int ends_with(const char* path, const char* suffix) {
  size_t length = strlen(path), suffix_length = strlen(suffix);
  return length >= suffix_length && strcmp(path + length - suffix_length, suffix) == 0;
}

int unlinkat(int dir, const char* file, int flags) {
  int saved_errno = errno;
  if (dir >= 0 && (ends_with(file, ".log") || ends_with(file, ".checkpoint.part"))) {
    int fd = openat(dir, ".stream-retention-pause", O_RDONLY | O_CLOEXEC);
    if (fd >= 0) {
      char boundary = 0;
      ssize_t size = read(fd, &boundary, 1);
      close(fd);
      // The temporary snapshot is removed after the immutable name is durable.
      // The segment itself is removed after the new recovery marker is durable.
      if (size == 1 && ((boundary == 'p' && ends_with(file, ".checkpoint.part")) ||
                        (boundary == 's' && ends_with(file, ".log")))) {
        if (real_unlinkat(dir, ".stream-retention-pause", 0) == 0) {
          fd = openat(dir, ".stream-retention-paused", O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC,
                      0600);
          if (fd >= 0) {
            ssize_t result = write(fd, file, strlen(file));
            close(fd);
            if (result == (ssize_t)strlen(file))
              raise(SIGSTOP);
          }
        }
      }
    }
  }
  errno = saved_errno;
  return real_unlinkat(dir, file, flags);
}
