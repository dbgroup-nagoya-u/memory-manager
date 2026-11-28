/*
 * Copyright 2024 Database Group, Nagoya University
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

#ifndef MEMORY_MANAGER_DBGROUP_MEMORY_MAPPING_TABLE_HPP_
#define MEMORY_MANAGER_DBGROUP_MEMORY_MAPPING_TABLE_HPP_

// C++ standard libraries
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

// our libraries
#include <dbgroup/constants.hpp>

// local sources
#include "dbgroup/memory/component/mapping_table_base.hpp"

namespace dbgroup::memory
{
/*############################################################################*
 * Classes for garbage collection
 *############################################################################*/

/**
 * @brief A garbage instance for reusing a deleted page ID.
 *
 * @note This instance does not refer to its mapping table, so garbage
 * collectors can recycle page IDs even after the table is destroyed.
 */
struct PageIDGarbage {
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param free_list The list of reusable page IDs in a mapping table.
   * @param cell The slot of a deleted page ID.
   * @param pid A deleted page ID.
   */
  PageIDGarbage(  //
      component::PageIDFreeList* free_list,
      std::atomic<void*>* cell,
      uint64_t pid) noexcept
      : free_list{free_list}
      , cell{cell}
      , pid{pid}
  {
  }

  PageIDGarbage(const PageIDGarbage&) = delete;
  PageIDGarbage(PageIDGarbage&&) = delete;

  auto operator=(const PageIDGarbage&) -> PageIDGarbage& = delete;
  auto operator=(PageIDGarbage&&) -> PageIDGarbage& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /// @brief Reuse the page ID after garbage collection.
  ~PageIDGarbage() { free_list->Push(*cell, pid); }

  /*##########################################################################*
   * Public member variables
   *##########################################################################*/

  /// @brief The list of reusable page IDs.
  component::PageIDFreeList* free_list;

  /// @brief The slot of the page ID.
  std::atomic<void*>* cell;

  /// @brief The deleted page ID.
  uint64_t pid;
};

/**
 * @brief A target class of garbage collectors for deleted page IDs.
 *
 */
struct PageIDTarget {
  /// @brief Call the destructor to reuse page IDs.
  using T = PageIDGarbage;

  /// @brief Release garbage instances immediately.
  static constexpr bool kReusePages = false;
};

/**
 * @brief A type function for adding `PageIDTarget` to garbage collectors.
 *
 * @tparam GC A class of garbage collectors (or their builders) with variadic
 * target classes (e.g., `EpochBasedGC<Targets...>`).
 */
template <class GC>
struct AddPageIDTarget;

/**
 * @brief A type function for adding `PageIDTarget` to garbage collectors.
 *
 * @tparam GCTemplate A class template of garbage collectors (or their builders).
 * @tparam Targets Target classes of garbage collectors.
 * @note This function does not add `PageIDTarget` if `Targets` contains it.
 */
template <template <class...> class GCTemplate, class... Targets>
struct AddPageIDTarget<GCTemplate<Targets...>> {
  /// @brief A class of garbage collectors (or their builders) containing `PageIDTarget`.
  using type = std::conditional_t<(std::is_same_v<Targets, PageIDTarget> || ...),
                                  GCTemplate<Targets...>,
                                  GCTemplate<Targets..., PageIDTarget>>;
};

/**
 * @brief An alias for adding `PageIDTarget` to garbage collectors.
 *
 * @tparam GC A class of garbage collectors (or their builders) with variadic
 * target classes (e.g., `EpochBasedGC<Targets...>`).
 */
template <class GC>
using AddPageIDTarget_t = typename AddPageIDTarget<GC>::type;

/*############################################################################*
 * Mapping tables
 *############################################################################*/

/**
 * @brief A class for managing page IDs and their logical pointers.
 *
 * @tparam GC A class of garbage collectors containing `PageIDTarget`.
 * @note This table shares the ownership of a given garbage collector and
 * releases it in the destructor. If others still own the collector at that
 * time, the destructor leaks the stored pages and internal arrays with a
 * warning because the collector may recycle deleted page IDs later. To avoid
 * the leak, release the other owners before destroying this table.
 */
template <class GC>
class MappingTable : public component::MappingTableBase
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new mapping table.
   *
   * @param page_size The size of pages stored in this table.
   * @param gc A garbage collector to defer reusing deleted page IDs.
   * @exception `std::invalid_argument` if `gc` is `nullptr`.
   * @note Stored pages must be allocated with the alignment of
   * `GetAlignValOnVirtualPages(page_size)` (e.g., `Allocate<Page4Ki>()`).
   */
  MappingTable(  //
      const size_t page_size,
      std::shared_ptr<GC> gc)
      : MappingTableBase{page_size, std::move(gc)}
  {
    static_assert(sizeof(MappingTable) == kVMPageSize);
  }

  MappingTable(const MappingTable&) = delete;
  MappingTable(MappingTable&&) = delete;

  auto operator=(const MappingTable&) -> MappingTable& = delete;
  auto operator=(MappingTable&&) -> MappingTable& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the MappingTable object.
   *
   * @note This destructor will release all the stored pages with the alignment
   * of `GetAlignValOnVirtualPages(page_size)` unless others still own the
   * garbage collector.
   */
  ~MappingTable() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @return The garbage collector shared with this table.
   */
  [[nodiscard]]
  auto
  GetGC() const noexcept  //
      -> GC*
  {
    return static_cast<GC*>(MappingTableBase::GetGC());
  }

  /**
   * @brief Delete a page ID and reuse it after garbage collection.
   *
   * @param pid A page ID to be deleted.
   * @note This function aborts the process if an invalid (e.g., not reserved)
   * page ID is given.
   * @note This function does not release the page stored in the slot, so
   * threads detaching the page must release it. Threads must not modify the
   * slot after this function.
   */
  void
  DeletePageID(  //
      const uint64_t pid)
  {
    auto& cell = GetCellForDeletion(pid);
    GetGC()->template AddGarbage<PageIDTarget>(new PageIDGarbage{GetFreeList(), &cell, pid});
  }

 private:
  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(GC::template HasTarget<PageIDTarget>(),
                "Garbage collectors must contain `PageIDTarget`.");
};

}  // namespace dbgroup::memory

#endif  // MEMORY_MANAGER_DBGROUP_MEMORY_MAPPING_TABLE_HPP_
