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

#ifndef MEMORY_MANAGER_DBGROUP_MEMORY_COMPONENT_LIST_HOLDER_HPP_
#define MEMORY_MANAGER_DBGROUP_MEMORY_COMPONENT_LIST_HOLDER_HPP_

// C++ standard libraries
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/thread/id_manager.hpp>
#include <dbgroup/types.hpp>

// local sources
#include "dbgroup/memory/component/garbage_list.hpp"
#include "dbgroup/memory/component/reuse_list.hpp"

namespace dbgroup::memory::component
{
/**
 * @brief An interface class of garbage lists.
 *
 * @tparam Target A class for representing target garbage.
 */
template <class Target>
class alignas(kCacheLineSize) ListHolder
{
 public:
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using IDManager = ::dbgroup::thread::IDManager;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct an empty holder.
   *
   * @note This constructor does not allocate any list. The client thread
   * allocates lists when it adds the first garbage.
   */
  ListHolder() = default;

  ListHolder(const ListHolder&) = delete;
  ListHolder(ListHolder&&) = delete;

  auto operator=(const ListHolder&) -> ListHolder& = delete;
  auto operator=(ListHolder&&) -> ListHolder& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the object.
   *
   */
  ~ListHolder()
  {
    auto* const glist = reinterpret_cast<GarbageList*>(gc_glist_.load(kRelaxed));
    GarbageList::DestroyLists(glist);

    if constexpr (Target::kReusePages) {
      auto* const rlist = cl_rlist_.load(kAcquire);
      ReuseList::DestroyPages<Target>(rlist);
    }
  }

  /*##########################################################################*
   * Public APIs for clients
   *##########################################################################*/

  /**
   * @brief Add a new garbage instance.
   *
   * @param epoch An epoch when garbage is added.
   * @param garbage A new garbage instance.
   * @note This function allocates lists if this is the first garbage.
   */
  void
  AddGarbage(  //
      const Serial64_t epoch,
      void* const garbage)
  {
    auto* list = cl_glist_.load(kAcquire);
    if (!list) [[unlikely]] {
      list = InitializeLists();
    }
    GarbageList::AddGarbage(&cl_glist_, list, epoch, garbage);
  }

  /**
   * @brief Reuse a destructed page if exist.
   *
   * @retval A memory page if exist.
   * @retval nullptr otherwise (including before adding the first garbage).
   */
  auto
  GetPageIfPossible() noexcept  //
      -> void*
  {
    return ReuseList::GetPage(&cl_rlist_);
  }

  /*##########################################################################*
   * Public APIs for cleaners
   *##########################################################################*/

  /**
   * @brief Release registered garbage if possible.
   *
   * If no thread reserves the given thread ID, this function releases garbage
   * pages instead of retaining them for reuse.
   *
   * @param id The thread ID that corresponds to this list.
   * @param min_epoch An epoch to check whether garbage can be freed.
   * @param reuse_capacity The maximum number of reusable pages for each thread.
   * @param reuse_pages A temporary buffer for reusable pages.
   * @retval true if all the garbage pages are released.
   * @retval false otherwise.
   */
  auto
  ClearGarbage(  //
      const size_t id,
      const Serial64_t min_epoch,
      const size_t reuse_capacity,
      std::vector<void*>& reuse_pages)  //
      -> bool
  {
    // the client thread has not added any garbage yet
    if (!gc_glist_.load(kAcquire)) return true;

    if constexpr (!Target::kReusePages) {
      return GarbageList::Clear<Target>(&gc_glist_, min_epoch);
    } else {
      if (!IDManager::IsReserved(id)) {
        return GarbageList::Clear<Target>(&gc_glist_, min_epoch);
      }

      const auto no_garbage = GarbageList::Clear<Target>(&gc_glist_, min_epoch, &reuse_pages);
      if (!reuse_pages.empty()) {
        ReuseList::AddPages(&gc_rlist_, reuse_pages, reuse_capacity, Target::kZeroFillSize);
      }
      return no_garbage;
    }
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Allocate lists and publish them to cleaner threads.
   *
   * @return The allocated garbage list.
   * @note The garbage list for cleaner threads is published last, so cleaner
   * threads that read it can also read the other lists.
   */
  [[gnu::cold]] [[gnu::noinline]]
  auto
  InitializeLists()  //
      -> GarbageList*
  {
    auto glist = std::make_unique<GarbageList>();
    if constexpr (Target::kReusePages) {
      auto* const rlist = new ReuseList{};
      cl_rlist_.store(rlist, kRelaxed);
      gc_rlist_.store(reinterpret_cast<uintptr_t>(rlist), kRelaxed);
    }
    auto* const list = glist.release();
    cl_glist_.store(list, kRelaxed);
    gc_glist_.store(reinterpret_cast<uintptr_t>(list), kRelease);
    return list;
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(
      !Target::kReusePages || requires { size_t{Target::kZeroFillSize}; },
      "Targets reusing pages must define `kZeroFillSize` (zero for no filling).");

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A garbage list for a client thread.
  std::atomic<GarbageList*> cl_glist_{};

  /// @brief A reusable page list for a client thread (the shared empty list before allocation).
  std::atomic<ReuseList*> cl_rlist_{ReuseList::GetEmptyList()};

  /// @brief A garbage list for cleaner threads.
  alignas(kCacheLineSize) std::atomic_uintptr_t gc_glist_{};

  /// @brief A reusable page list for cleaner threads.
  std::atomic_uintptr_t gc_rlist_{};
};

}  // namespace dbgroup::memory::component

#endif  // MEMORY_MANAGER_DBGROUP_MEMORY_COMPONENT_LIST_HOLDER_HPP_
