// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <string>

namespace dfly {

void ParseFlagsFromEnv();
#ifdef __linux__
bool DropPrivilegesToUser(const std::string& user_spec, const std::string& data_dir);
#endif

}  // namespace dfly
