// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <string>
#include <string_view>

namespace dfly {

struct LockTagOptions {
  bool enabled = false;
  char open_locktag = '{';
  char close_locktag = '}';
  unsigned skip_n_end_delimiters = 0;
  std::string prefix;

  // Returns the tag according to the rules defined by this options object.
  std::string_view Tag(std::string_view key) const;

  bool operator==(const LockTagOptions&) const = default;

  // Called for every key that is sharded or locked. The options never change at runtime.
  static const LockTagOptions& instance() {
    return instance_;
  }

  // Sets instance() from the flags. Called once at startup, and by tests that change the flags.
  static void InitFromFlags();

 private:
  static LockTagOptions instance_;
};

}  // namespace dfly
