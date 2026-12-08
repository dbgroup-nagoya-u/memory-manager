/*
 * Copyright 2026 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// the corresponding header
#include "dbgroup/memory/epoch_based_gc.hpp"

// C++ standard libraries
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <stdexcept>

namespace dbgroup::memory::component
{
/*############################################################################*
 * Internal utilities for error handling
 *############################################################################*/

void
AbortWithIllegalPageSize(  //
    const size_t page_size) noexcept
{
  // format the page size without allocation (the zero-filled buffer keeps a null terminator)
  constexpr size_t kBufSize = std::numeric_limits<size_t>::digits10 + 2;
  std::array<char, kBufSize> buf{};
  static_cast<void>(std::to_chars(buf.data(), buf.data() + buf.size() - 1, page_size));

  static_cast<void>(std::fputs("[memory_manager] FATAL: The illegal page size ", stderr));
  static_cast<void>(std::fputs(buf.data(), stderr));
  static_cast<void>(std::fputs(" was given.\n", stderr));
  std::abort();
}

void
ThrowThreadIDOutOfRange()
{
  throw std::out_of_range{
      "EpochBasedGC: The thread ID exceeded the maximum number of threads at construction."};
}

void
ThrowNoGCThreads()
{
  throw std::invalid_argument{"EpochBasedGC: The number of cleaner threads must be positive."};
}

}  // namespace dbgroup::memory::component
