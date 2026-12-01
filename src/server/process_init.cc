// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/process_init.h"

#include <absl/flags/parse.h>
#include <absl/flags/reflection.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <unistd.h>

#ifdef __linux__
#include <grp.h>
#include <pwd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#endif

#include "base/logging.h"

#ifdef __APPLE__
#include <crt_externs.h>
#define environ (*_NSGetEnviron())
#else
extern char** environ;
#endif

namespace dfly {
using namespace std;

#ifdef __linux__
// Drops privileges to the specified user (username or numeric uid).
// Must be called after ports are bound (so we can bind privileged ports first)
// and BEFORE service.Init() to avoid racing with background snapshot loading.
// Returns false on failure.
bool DropPrivilegesToUser(const string& user_spec, const string& data_dir) {
  // Resolve user — accept username or numeric uid.
  // For numeric UIDs not in /etc/passwd (common in distroless containers),
  // fall back to using the raw UID with gid=uid and no supplementary groups.
  uid_t uid;
  gid_t gid;
  struct passwd* pw = nullptr;
  if (absl::SimpleAtoi(user_spec, &uid)) {
    pw = getpwuid(uid);  // may be NULL for UIDs not in /etc/passwd
  } else {
    pw = getpwnam(user_spec.c_str());
    if (!pw) {
      LOG(ERROR) << "--user: unknown user '" << user_spec << "'";
      return false;
    }
  }

  if (pw) {
    uid = pw->pw_uid;
    gid = pw->pw_gid;
  } else {
    // Numeric UID without passwd entry — use uid as gid.
    gid = uid;
    LOG(INFO) << "--user: uid " << uid << " not in /etc/passwd, using gid=" << gid;
  }

  // Recursively chown the data directory so the new user can access existing snapshots.
  // Only when --dir is explicitly set. Uses lchown to avoid following symlinks.
  if (!data_dir.empty()) {
    namespace fs = std::filesystem;
    auto do_chown = [&](const fs::path& p) {
      if (lchown(p.c_str(), uid, gid) != 0) {
        LOG(WARNING) << "lchown(" << p << ") failed: " << strerror(errno);
      }
    };
    do_chown(data_dir);
    std::error_code ec;
    fs::recursive_directory_iterator it(data_dir, ec);
    for (; !ec && it != fs::recursive_directory_iterator(); it.increment(ec)) {
      do_chown(it->path());
    }
    if (ec) {
      LOG(WARNING) << "Error iterating " << data_dir << ": " << ec.message();
    }
  }

  // Drop supplementary groups first, then gid, then uid.
  // Order is critical: after setuid we no longer have permission to call setgid.
  if (pw) {
    if (initgroups(pw->pw_name, gid) != 0) {
      LOG(ERROR) << "initgroups failed: " << strerror(errno);
      return false;
    }
  } else {
    if (setgroups(0, nullptr) != 0) {
      LOG(ERROR) << "setgroups failed: " << strerror(errno);
      return false;
    }
  }

  if (setgid(gid) != 0) {
    LOG(ERROR) << "setgid(" << gid << ") failed: " << strerror(errno);
    return false;
  }

  if (setuid(uid) != 0) {
    LOG(ERROR) << "setuid(" << uid << ") failed: " << strerror(errno);
    return false;
  }

  LOG(INFO) << "Dropped privileges to uid=" << uid << " gid=" << gid;
  return true;
}
#endif  // __linux__

void ParseFlagsFromEnv() {
  const auto& flags = absl::GetAllFlags();
  for (char** env = environ; *env != nullptr; env++) {
    constexpr string_view kPrefix = "DFLY_";
    string_view environ_var = *env;
    if (absl::StartsWith(environ_var, kPrefix)) {
      // Per 'man environ', environment variables are included with their values
      // in the format "name=value". Need to strip them apart, in order to work with flags object
      pair<string_view, string_view> environ_pair =
          absl::StrSplit(absl::StripPrefix(environ_var, kPrefix), absl::MaxSplits('=', 1));
      const auto& [flag_name, flag_value] = environ_pair;
      if (flag_name == "DEV_ENV" || flag_name == "PASSWORD") {
        // The version checker and password lookup read these variables directly.
        continue;
      }

      auto entry = flags.find(flag_name);
      if (entry != flags.end()) {
        if (absl::flags_internal::WasPresentOnCommandLine(flag_name)) {
          continue;
        }
        string error;
        auto& flag = entry->second;
        bool success = flag->ParseFrom(flag_value, &error);
        if (!success) {
          LOG(FATAL) << "could not parse flag " << flag->Name()
                     << " from environment variable. Error: " << error;
        }
      } else {
        LOG(FATAL) << "unknown environment variable DFLY_" << flag_name;
      }
    }
  }
}

}  // namespace dfly
