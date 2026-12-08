/*
 * Copyright 2021 Database Group, Nagoya University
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

#ifndef MEMORY_MANAGER_DBGROUP_MEMORY_UTILITY_HPP_
#define MEMORY_MANAGER_DBGROUP_MEMORY_UTILITY_HPP_

// C++ standard libraries
#include <cstddef>
#include <new>
#include <type_traits>

// our libraries
#include <dbgroup/constants.hpp>

namespace dbgroup::memory
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The default time interval for garbage collection (100 ms).
constexpr size_t kDefaultGCTime = 100;

/// @brief The default number of worker threads for garbage collection.
constexpr size_t kDefaultGCThreadNum = 1;

/// @brief The default number of worker threads for garbage collection.
constexpr size_t kDefaultReusePageCapacity = 32;

/// @brief The default alignment size for dynamically allocated instances.
constexpr size_t kDefaultAlignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__;

/*############################################################################*
 * Utility classes
 *############################################################################*/

/**
 * @brief A default GC information.
 *
 */
struct DefaultTarget {
  /// @brief Use the void type to avoid calling a destructor.
  using T = void;

  /// @brief Do not reuse pages after GC (release immediately).
  static constexpr bool kReusePages = false;

  /// @brief The size of reused pages to be filled with zeros (zero for no filling).
  static constexpr size_t kZeroFillSize = 0;
};

/**
 * @brief A dummy struct for representing fixed-length pages.
 *
 * @tparam kPageSize A target page size.
 * @note GCC 11 cannot use `GetAlignValOnVirtualPages` in `alignas` because it calls
 * `std::bit_ceil`, so this struct computes the same alignment directly from
 * power-of-two page sizes.
 */
template <size_t kPageSize>
struct alignas(kPageSize < kVMPageSize ? kPageSize : kVMPageSize) Page {
  /*##########################################################################*
   * GC settings
   *##########################################################################*/

  /// @brief Use the void type to avoid calling a destructor.
  using T = void;

  /// @brief Reuse pages after GC.
  static constexpr bool kReusePages = true;

  /// @brief Fill reused pages with zeros.
  static constexpr size_t kZeroFillSize = kPageSize;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr Page() noexcept = default;

  constexpr Page(const Page&) noexcept = default;
  constexpr Page(Page&&) noexcept = default;

  constexpr auto operator=(const Page&) noexcept -> Page& = default;
  constexpr auto operator=(Page&&) noexcept -> Page& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  constexpr ~Page() = default;

  /*##########################################################################*
   * Public member variables
   *##########################################################################*/

  /// @brief A data buffer.
  std::byte buf[kPageSize];
};

/// @brief 512B pages.
using Page512 = Page<k512>;

/// @brief 1KiB pages.
using Page1Ki = Page<k1Ki>;

/// @brief 2KiB pages.
using Page2Ki = Page<k2Ki>;

/// @brief 4KiB pages.
using Page4Ki = Page<k4Ki>;

/// @brief 8KiB pages.
using Page8Ki = Page<k8Ki>;

/// @brief 16KiB pages.
using Page16Ki = Page<k16Ki>;

/// @brief 32KiB pages.
using Page32Ki = Page<k32Ki>;

/// @brief 64KiB pages.
using Page64Ki = Page<k64Ki>;

/// @brief Common page sizes (512, 1KiB, 2KiB, ..., 64KiB).
#define DBGROUP_MEMORY_PAGE_TYPES \
  Page512, Page1Ki, Page2Ki, Page4Ki, Page8Ki, Page16Ki, Page32Ki, Page64Ki

/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @brief Allocate a memory region with alignments.
 *
 * @tparam T A target class.
 * @param size The size of target class.
 * @return The address of an allocated one.
 */
template <class T>
inline auto
Allocate(                           //
    const size_t size = sizeof(T))  //
    -> T*
{
  if constexpr (alignof(T) <= kDefaultAlignment) {
    return static_cast<T*>(::operator new(size));
  } else {
    return static_cast<T*>(::operator new(size, static_cast<std::align_val_t>(alignof(T))));
  }
}

/**
 * @brief A deleter function to release aligned pages.
 *
 * @tparam T A target class.
 * @param ptr The address of allocations to be released.
 */
template <class T = void>
inline void
Release(  //
    const void* const ptr) noexcept
{
  if constexpr (std::is_same_v<T, void>) {
    ::operator delete(const_cast<void*>(ptr));
  } else {
    if constexpr (alignof(T) <= kDefaultAlignment) {
      ::operator delete(const_cast<void*>(ptr));
    } else {
      ::operator delete(const_cast<void*>(ptr), static_cast<std::align_val_t>(alignof(T)));
    }
  }
}

}  // namespace dbgroup::memory

#endif  // MEMORY_MANAGER_DBGROUP_MEMORY_UTILITY_HPP_
