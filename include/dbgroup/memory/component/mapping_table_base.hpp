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

#ifndef MEMORY_MANAGER_DBGROUP_MEMORY_COMPONENT_MAPPING_TABLE_BASE_HPP_
#define MEMORY_MANAGER_DBGROUP_MEMORY_COMPONENT_MAPPING_TABLE_BASE_HPP_

// C++ standard libraries
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <new>
#include <utility>

// our libraries
#include <dbgroup/constants.hpp>

namespace dbgroup::memory::component
{
/**
 * @brief A list of reusable page IDs linked via their slots.
 *
 * @note This list is allocated separately from a mapping table so that
 * deferred page IDs can be recycled even after the table is destroyed (i.e.,
 * when the table leaks this list).
 */
struct PageIDFreeList {
  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Register a deleted page ID for reuse.
   *
   * @param cell The slot of a deleted page ID.
   * @param pid A deleted page ID.
   * @note The slot of the deleted page ID stores the next reusable page ID to
   * link reusable IDs without additional memory.
   */
  void Push(  //
      std::atomic<void*>& cell,
      uint64_t pid);

  /*##########################################################################*
   * Public member variables
   *##########################################################################*/

  /// @brief A mutex for modifying this list.
  std::mutex mtx{};

  /// @brief The first reusable page ID (zero for an empty list).
  uint64_t head{};

  /// @brief The number of reusable page IDs.
  std::atomic_size_t num{};
};

/**
 * @brief A base class of mapping tables independent of garbage collectors.
 *
 */
class alignas(kVMPageSize) MappingTableBase
{
 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The begin bit position of column IDs.
  static constexpr size_t kColShift = 1;

  /// @brief The begin bit position of row IDs.
  static constexpr size_t kRowShift = 16;

  /// @brief The begin bit position of sheet IDs.
  static constexpr size_t kSheetShift = 32;

  /// @brief A flag for indicating page IDs.
  static constexpr uint64_t kLPIDFlag = 1UL << 63UL;

  /// @brief The capacity of each array (rows and columns).
  static constexpr size_t kColNum = kVMPageSize / kWordSize;

  /// @brief The capacity of each array (rows and columns).
  static constexpr size_t kRowNum = kVMPageSize / kWordSize;

  /// @brief The capacity of each array (rows and columns).
  static constexpr size_t kSheetNum = (kVMPageSize - kCacheLineSize) / kWordSize;

  /// @brief The column ID for allocating the next row in advance.
  static constexpr size_t kPreallocColID = kColNum * 7 / 10;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  MappingTableBase(const MappingTableBase&) = delete;
  MappingTableBase(MappingTableBase&&) = delete;

  auto operator=(const MappingTableBase&) -> MappingTableBase& = delete;
  auto operator=(MappingTableBase&&) -> MappingTableBase& = delete;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @param pid A target page ID
   * @retval true if a given page ID is valid.
   * @retval false otherwise.
   */
  [[nodiscard]]
  static constexpr auto
  IsPageID(                         //
      const uint64_t pid) noexcept  //
      -> bool
  {
    const auto sheet_id = (pid >> kSheetShift) & kIDMask;
    const auto row_id = (pid >> kRowShift) & kIDMask;
    const auto col_id = pid & kIDMask;
    return pid >= kLPIDFlag && sheet_id < kSheetNum && row_id < kRowNum && col_id < kColNum;
  }

  /**
   * @return The size of pages stored in this table.
   */
  [[nodiscard]]
  constexpr auto
  GetPageSize() const noexcept  //
      -> size_t
  {
    return page_size_;
  }

  /**
   * @return A reserved page ID.
   * @note This function reuses a deleted page ID if possible, and the slot of
   * the returned page ID always contains `nullptr`.
   */
  [[nodiscard]]
  auto ReservePageID()  //
      -> uint64_t;

  /**
   * @brief Compute the memory usage of this table (excluding stored pages).
   *
   * @return The pair of the actual and reserved usage in bytes, where the
   * actual usage excludes unused slots in reserved spaces.
   */
  [[nodiscard]]
  auto GetMemoryUsage() const noexcept  //
      -> std::pair<size_t, size_t>;

  /*##########################################################################*
   * Public APIs for modifying table contents
   *##########################################################################*/

  /**
   * @brief Load a page from the corresponding slot of a given page ID.
   *
   * @tparam T An optional class template to cast the output.
   * @param pid A target page ID.
   * @return The address of a stored page.
   * @note This function sets a acquire fence.
   * @note This function aborts the process if an invalid page ID is given.
   */
  template <class T = void>
  [[nodiscard]]
  auto
  Load(                                   //
      const uint64_t pid) const noexcept  //
      -> T*
  {
    const auto& cell = GetCell(pid);
    return static_cast<T*>(cell.load(kAcquire));
  }

  /**
   * @brief Store a new page to the slot of a given page ID.
   *
   * @param pid A target page ID.
   * @param page A page to be stored.
   * @note This function sets a release fence.
   * @note This function aborts the process if an invalid page ID is given.
   */
  void
  Store(  //
      const uint64_t pid,
      const void* const page) noexcept
  {
    auto& cell = GetCell(pid);
    cell.store(const_cast<void*>(page), kRelease);
  }

  /**
   * @brief Compare-and-swap given pages on the slot of a given page ID (allowing spurious
   * failures).
   *
   * @tparam T A class of pages (deduced from `expected`).
   * @param pid A target page ID.
   * @param[in,out] expected An contained page.
   * @param desired A page to be stored.
   * @retval true if CAS succeeds.
   * @retval false otherwise.
   * @note This function sets release/acquire fences when the CAS succeeds/fails.
   * @note If CAS fails, `expected` is updated with the current page.
   * @note This function aborts the process if an invalid page ID is given.
   */
  template <class T>
  auto
  CAS(  //
      const uint64_t pid,
      T*& expected,
      const void* const desired) noexcept  //
      -> bool
  {
    return CASImpl<kWeakCAS>(pid, expected, desired);
  }

  /**
   * @brief Compare-and-swap given pages on the slot of a given page ID.
   *
   * @tparam T A class of pages (deduced from `expected`).
   * @param pid A target page ID.
   * @param[in,out] expected An contained page.
   * @param desired A page to be stored.
   * @retval true if CAS succeeds.
   * @retval false otherwise.
   * @note This function sets release/acquire fences when the CAS succeeds/fails.
   * @note If CAS fails, `expected` is updated with the current page.
   * @note This function aborts the process if an invalid page ID is given.
   */
  template <class T>
  auto
  CASStrong(  //
      const uint64_t pid,
      T*& expected,
      const void* const desired) noexcept  //
      -> bool
  {
    return CASImpl<kStrongCAS>(pid, expected, desired);
  }

 protected:
  /*##########################################################################*
   * Internal constructors
   *##########################################################################*/

  /**
   * @brief Construct a new mapping table.
   *
   * @param page_size The size of pages stored in this table.
   * @param gc A garbage collector to defer reusing deleted page IDs.
   * @exception `std::invalid_argument` if `gc` is `nullptr`.
   */
  MappingTableBase(  //
      size_t page_size,
      std::shared_ptr<void> gc);

  /*##########################################################################*
   * Internal destructors
   *##########################################################################*/

  /**
   * @brief Destroy the MappingTableBase object.
   *
   * @note This destructor releases the garbage collector first. If others
   * still own the collector, this destructor leaks the stored pages and
   * internal arrays because the collector may recycle deleted page IDs later.
   */
  ~MappingTableBase();

  /*##########################################################################*
   * Internal utilities for derived classes
   *##########################################################################*/

  /**
   * @return The address of the owned garbage collector.
   */
  [[nodiscard]]
  auto
  GetGC() const noexcept  //
      -> void*
  {
    return gc_.get();
  }

  /**
   * @return The list of reusable page IDs.
   */
  [[nodiscard]]
  auto
  GetFreeList() const noexcept  //
      -> PageIDFreeList*
  {
    return free_list_.get();
  }

  /**
   * @param pid A page ID to be deleted.
   * @return The reference of a corresponding cell.
   * @note This function aborts the process if an invalid (e.g., not reserved)
   * page ID is given.
   */
  auto GetCellForDeletion(    //
      uint64_t pid) noexcept  //
      -> std::atomic<void*>&;

 private:
  /*##########################################################################*
   * Internal classes
   *##########################################################################*/

  struct alignas(kVMPageSize) Row {
    std::atomic<void*> cols[kVMPageSize / kWordSize] = {};
  };

  struct alignas(kVMPageSize) Sheet {
    std::atomic<Row*> rows[kVMPageSize / kWordSize] = {};
  };

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The unit value for incrementing column IDs.
  static constexpr uint64_t kColUnit = 1UL;

  /// @brief The unit value for incrementing row IDs.
  static constexpr uint64_t kRowUnit = 1UL << kRowShift;

  /// @brief The unit value for incrementing table IDs.
  static constexpr uint64_t kSheetUnit = 1UL << kSheetShift;

  /// @brief A bit mask for extracting IDs.
  static constexpr uint64_t kIDMask = 0xFFFFUL;

  /// @brief The number of yields before helping a thread allocating a row.
  static constexpr size_t kMaxYieldNum = 100;

  /// @brief A flag for CAS allowing spurious failures.
  static constexpr bool kWeakCAS = true;

  /// @brief A flag for CAS without spurious failures.
  static constexpr bool kStrongCAS = false;

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param pid A target page ID.
   * @return The reference of a corresponding cell.
   * @note This function aborts the process if an invalid page ID is given.
   */
  [[nodiscard]]
  auto
  GetCell(                                //
      const uint64_t pid) const noexcept  //
      -> std::atomic<void*>&
  {
    if (!IsPageID(pid)) [[unlikely]] {
      AbortWithInvalidPageID("The process accessed an invalid page ID.");
    }
    return GetCellUnchecked(pid);
  }

  /**
   * @param pid A reserved page ID.
   * @return The reference of a corresponding cell.
   * @note This function does not validate a given page ID.
   */
  [[nodiscard]]
  auto
  GetCellUnchecked(                       //
      const uint64_t pid) const noexcept  //
      -> std::atomic<void*>&
  {
    const auto sheet_id = (pid >> kSheetShift) & kIDMask;
    const auto row_id = (pid >> kRowShift) & kIDMask;
    const auto col_id = pid & kIDMask;
    auto* const sheet = sheets_[sheet_id].load(kAcquire);
    auto* const row = sheet->rows[row_id].load(kAcquire);
    return row->cols[col_id];
  }

  /**
   * @brief Compare-and-swap given pages on the slot of a given page ID.
   *
   * @tparam kIsWeak `kWeakCAS` to allow spurious failures, `kStrongCAS` otherwise.
   * @tparam T A class of pages (deduced from `expected`).
   * @param pid A target page ID.
   * @param[in,out] expected An contained page.
   * @param desired A page to be stored.
   * @retval true if CAS succeeds.
   * @retval false otherwise.
   */
  template <bool kIsWeak, class T>
  auto
  CASImpl(  //
      const uint64_t pid,
      T*& expected,
      const void* const desired) noexcept  //
      -> bool
  {
    auto& cell = GetCell(pid);
    auto* exp = const_cast<void*>(static_cast<const void*>(expected));
    auto* const des = const_cast<void*>(desired);
    const auto success = kIsWeak ? cell.compare_exchange_weak(exp, des, kRelease, kAcquire)
                                 : cell.compare_exchange_strong(exp, des, kRelease, kAcquire);
    expected = static_cast<T*>(exp);  // `exp` is not modified if CAS succeeds
    return success;
  }

  /**
   * @brief Abort the process because of an invalid page ID.
   *
   * @param msg An error message.
   * @note An invalid page ID means that the structure using this table has
   * been broken, so no caller can recover from it. This function aborts the
   * process instead of throwing an exception to stop where it is detected.
   * @note This function is separated from `GetCell` to keep it small for inlining.
   */
  [[noreturn]] [[gnu::cold]]
  static void AbortWithInvalidPageID(  //
      const char* msg) noexcept;

  /**
   * @param cur_id A page ID (or the counter value) in a row.
   * @return The first page ID in the next row.
   * @note The returned ID may exceed the capacity of this table.
   */
  [[nodiscard]]
  static constexpr auto
  GetNextRowID(                        //
      const uint64_t cur_id) noexcept  //
      -> uint64_t
  {
    auto next_id = (cur_id + kRowUnit) & ~kIDMask;
    if (((next_id >> kRowShift) & kIDMask) >= kRowNum) [[unlikely]] {
      next_id = (next_id + kSheetUnit) & ~(kIDMask << kRowShift);
    }
    return next_id;
  }

  /**
   * @param cur_id A page ID (or the counter value) in a row.
   * @retval true if the next row has been allocated.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto HasNextRow(                     //
      uint64_t cur_id) const noexcept  //
      -> bool;

  /**
   * @brief Allocate the next row (and a new sheet if needed) if not exist.
   *
   * @param cur_id A page ID (or the counter value) in a row.
   * @retval true if the next row exists.
   * @retval false if this table has no space.
   */
  auto AllocateNextRow(  //
      uint64_t cur_id)   //
      -> bool;

  /**
   * @brief Move the overflowed counter to the first page ID in the next row.
   *
   * @param overflowed_id The overflowed counter value.
   * @retval true if the counter has been moved (by any thread).
   * @retval false if this table has no space.
   */
  auto AdvanceToNextRow(       //
      uint64_t overflowed_id)  //
      -> bool;

  /**
   * @brief Wait for a thread moving the overflowed counter to the next row.
   *
   * @param overflowed_id The overflowed counter value.
   * @return The current counter value.
   * @exception `std::runtime_error` if this table has no space.
   * @note If the counter does not change for a while, this function helps
   * moving it because the thread may be stalled.
   */
  auto WaitForNextRow(         //
      uint64_t overflowed_id)  //
      -> uint64_t;

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  // the members before sheets must fit in a cache line to fit a table in a page
  static_assert(sizeof(std::atomic_uint64_t) + sizeof(std::align_val_t)
                    + sizeof(std::unique_ptr<PageIDFreeList>) + sizeof(std::shared_ptr<void>)
                <= kCacheLineSize);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief An atomic counter for incrementing page IDs.
  std::atomic_uint64_t cnt_{};

  /// @brief The size of pages stored in this table.
  size_t page_size_{};

  /// @brief The alignment of stored pages.
  std::align_val_t page_align_{};

  /// @brief Reusable page IDs.
  std::unique_ptr<PageIDFreeList> free_list_{std::make_unique<PageIDFreeList>()};

  /// @brief A garbage collector to defer reusing deleted page IDs.
  std::shared_ptr<void> gc_{};

  /// @brief Mapping tables.
  alignas(kCacheLineSize) std::atomic<Sheet*> sheets_[kSheetNum] = {};
};

}  // namespace dbgroup::memory::component

#endif  // MEMORY_MANAGER_DBGROUP_MEMORY_COMPONENT_MAPPING_TABLE_BASE_HPP_
