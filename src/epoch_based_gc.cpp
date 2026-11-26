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
#include <cstddef>
#include <iostream>
#include <stdexcept>
#include <string>

namespace dbgroup::memory::component
{
/*############################################################################*
 * Internal utilities for error handling
 *############################################################################*/

void
ThrowIllegalPageSize(  //
    const size_t page_size)
{
  throw std::runtime_error{"The illegal page size " + std::to_string(page_size) + " was given."};
}

void
WarnIllegalPageSize(  //
    const size_t page_size)
{
  std::cerr << "[WARN] The illegal page size " << page_size << " was given.\n";
}

void
ThrowThreadIDOutOfRange()
{
  throw std::out_of_range{
      "EpochBasedGC: The thread ID exceeded the maximum number of threads at construction."};
}

}  // namespace dbgroup::memory::component
