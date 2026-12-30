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

#ifndef MEMORY_MANAGER_DBGROUP_MEMORY_EPOCH_BASED_GC_HPP_
#define MEMORY_MANAGER_DBGROUP_MEMORY_EPOCH_BASED_GC_HPP_

// C++ standard libraries
#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <random>
#include <thread>
#include <tuple>
#include <type_traits>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/thread/epoch_guard.hpp>
#include <dbgroup/thread/epoch_manager.hpp>
#include <dbgroup/thread/id_manager.hpp>
#include <dbgroup/types.hpp>

// local sources
#include "dbgroup/memory/component/list_holder.hpp"
#include "dbgroup/memory/utility.hpp"

// alias for garbage definitions
#define DBGROUP_MEMORY_EPOCH_BASED_GC_GARBAGE_TYPES \
  DefaultTarget, DBGROUP_MEMORY_PAGE_TYPES, GCTargets...

namespace dbgroup::memory
{
namespace component
{
/*############################################################################*
 * Internal utilities for error handling
 *############################################################################*/

/**
 * @brief Abort the process because of an illegal page size.
 *
 * @param page_size The given page size.
 * @note Callers manage pages with fixed sizes, so an illegal page size means a
 * bug in them, and no caller can recover from it. This function aborts the
 * process instead of throwing an exception to stop where it is detected.
 * @note This function is defined out of line to keep callers small for inlining.
 */
[[noreturn]] [[gnu::cold]]
void AbortWithIllegalPageSize(  //
    size_t page_size) noexcept;

/**
 * @brief Throw an exception for a thread ID exceeding the maximum number of
 * threads at construction.
 *
 * @exception `std::out_of_range` always.
 * @note This function is defined out of line to keep callers small for inlining.
 */
[[noreturn]]
void ThrowThreadIDOutOfRange();

/**
 * @brief Throw an exception for no cleaner threads at construction.
 *
 * @exception `std::invalid_argument` always.
 * @note This function is defined out of line to keep callers small for inlining.
 */
[[noreturn]]
void ThrowNoGCThreads();

/*############################################################################*
 * Internal utilities for type checks
 *############################################################################*/

/**
 * @tparam Target The first class in garbage targets.
 * @tparam Tails The remaining classes in garbage targets.
 * @retval true if given classes contain duplicates.
 * @retval false otherwise.
 */
template <class Target, class... Tails>
constexpr auto
HasDuplicateTargets() noexcept  //
    -> bool
{
  if constexpr (sizeof...(Tails) == 0) {
    return false;
  } else {
    return (std::is_same_v<Target, Tails> || ...) || HasDuplicateTargets<Tails...>();
  }
}

}  // namespace component

/**
 * @brief A class for managing garbage collection.
 *
 * @tparam GCTargets Classes for representing target garbage.
 */
template <class... GCTargets>
class EpochBasedGC
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using IDManager = ::dbgroup::thread::IDManager;
  using EpochGuard = ::dbgroup::thread::EpochGuard;
  using EpochManager = ::dbgroup::thread::EpochManager<Serial64_t>;
  using Clock_t = ::std::chrono::steady_clock;

  template <class Target>
  using GarbageList = component::ListHolder<Target>;

  template <class Target>
  using GarbageListsPtr = std::unique_ptr<GarbageList<Target>[]>;

  template <class... Targets>
  using GarbageListsTuple = std::tuple<GarbageListsPtr<Targets>...>;

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /**
   * @brief A class for constructing garbage collectors with given parameters.
   *
   */
  class Builder;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new instance.
   *
   * @param gc_interval_ms The interval of garbage collection in milli seconds.
   * @param gc_thread_num The number of cleaner threads.
   * @param reuse_capacity The maximum number of reusable pages for each thread.
   * @exception `std::invalid_argument` if `gc_thread_num` is zero.
   */
  explicit EpochBasedGC(  //
      const size_t gc_interval_ms = kDefaultGCTime,
      const size_t gc_thread_num = kDefaultGCThreadNum,
      const size_t reuse_capacity = kDefaultReusePageCapacity)
      : gc_interval_{gc_interval_ms}
      , gc_thread_num_{gc_thread_num}
      , reuse_capacity_{reuse_capacity}
      , epoch_manager_{gc_interval_ms}
  {
    if (gc_thread_num == 0) {
      component::ThrowNoGCThreads();
    }
    StartGC();
  }

  EpochBasedGC(const EpochBasedGC&) = delete;
  EpochBasedGC(EpochBasedGC&&) = delete;

  auto operator=(const EpochBasedGC&) -> EpochBasedGC& = delete;
  auto operator=(EpochBasedGC&&) -> EpochBasedGC& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the instance.
   *
   * If protected garbage remains, this destructor waits for them to be free.
   */
  ~EpochBasedGC() { StopGC(); }

  /*##########################################################################*
   * Public utility functions
   *##########################################################################*/

  /**
   * @tparam Target A class for representing target garbage.
   * @retval true if GC includes a given class as a target.
   * @retval false otherwise.
   */
  template <class Target>
  static constexpr auto
  HasTarget() noexcept  //
      -> bool
  {
    return (std::is_same_v<Target, GCTargets> || ...);
  }

  /**
   * @brief Create a guard instance to protect garbage based on the scoped
   * locking pattern.
   *
   * @return A guard instance.
   */
  auto
  CreateEpochGuard()  //
      -> EpochGuard
  {
    return epoch_manager_.CreateEpochGuard();
  }

  /**
   * @return The current epoch.
   */
  [[nodiscard]]
  auto
  GetCurrentEpoch() const noexcept  //
      -> Serial64_t
  {
    return epoch_manager_.GetCurrentEpoch();
  }

  /**
   * @return The current minimum (i.e., protected) epoch.
   */
  [[nodiscard]]
  auto
  GetMinEpoch() const noexcept  //
      -> Serial64_t
  {
    return epoch_manager_.GetMinEpoch();
  }

  /**
   * @brief Add a new garbage instance.
   *
   * @tparam Target A class for representing target garbage.
   * @param garbage_ptr A pointer to target garbage.
   * @exception `std::out_of_range` if the ID of the current thread is not less than
   * the maximum number of threads when this GC was constructed.
   */
  template <class Target = DefaultTarget>
  void
  AddGarbage(  //
      const void* const garbage_ptr)
  {
    auto* const ptr = const_cast<void*>(garbage_ptr);
    GetGarbageList<Target>(GetThreadID())->AddGarbage(epoch_manager_.GetCurrentEpoch(), ptr);
  }

  /**
   * @brief Add a new garbage page.
   *
   * @param garbage_ptr A pointer to target garbage.
   * @param page_size The size of a garbage page.
   * @note This function aborts the process if an illegal `page_size` is given.
   * @exception `std::out_of_range` if the ID of the current thread is not less than
   * the maximum number of threads when this GC was constructed.
   */
  void
  AddGarbage(  //
      const void* const garbage_ptr,
      const size_t page_size)
  {
    const auto epoch = epoch_manager_.GetCurrentEpoch();
    const auto id = GetThreadID();
    auto* const ptr = const_cast<void*>(garbage_ptr);
    DispatchPageSize(page_size, [this, epoch, id, ptr]<class Page>() {
      this->template GetGarbageList<Page>(id)->AddGarbage(epoch, ptr);
    });
  }

  /**
   * @brief Reuse a destructed page if exist.
   *
   * @tparam Target A class for representing target garbage.
   * @retval A memory page if exist, whose first `Target::kZeroFillSize` bytes are
   * filled with zeros.
   * @retval nullptr otherwise.
   * @exception `std::out_of_range` if the ID of the current thread is not less than
   * the maximum number of threads when this GC was constructed.
   */
  template <class Target = DefaultTarget>
  auto
  GetPageIfPossible()  //
      -> void*
  {
    static_assert(Target::kReusePages);
    return GetGarbageList<Target>(GetThreadID())->GetPageIfPossible();
  }

  /**
   * @brief Reuse a destructed page if exist.
   *
   * @param page_size The size of a garbage page.
   * @retval A memory page filled with zeros if exist.
   * @retval nullptr otherwise.
   * @note This function aborts the process if an illegal `page_size` is given.
   * @exception `std::out_of_range` if the ID of the current thread is not less than
   * the maximum number of threads when this GC was constructed.
   */
  auto
  GetPageIfPossible(           //
      const size_t page_size)  //
      -> void*
  {
    const auto id = GetThreadID();
    return DispatchPageSize(page_size, [this, id]<class Page>() {
      return this->template GetGarbageList<Page>(id)->GetPageIfPossible();
    });
  }

  /*##########################################################################*
   * Public GC control functions
   *##########################################################################*/

  /**
   * @brief Start garbage collection.
   *
   * @retval true if garbage collection has started.
   * @retval false if garbage collection is already running.
   * @note This function is not thread-safe because it allocates garbage lists.
   * Do not call it concurrently with `StopGC` or the other APIs of this GC.
   */
  auto
  StartGC()  //
      -> bool
  {
    if (running_.load(kRelaxed)) return false;

    InitializeGarbageLists<DBGROUP_MEMORY_EPOCH_BASED_GC_GARBAGE_TYPES>();

    // create cleaner threads
    running_.store(true, kRelaxed);
    for (size_t i = 0; i < gc_thread_num_; ++i) {
      cleaner_threads_.emplace_back([this]() {
        auto wake_time = Clock_t::now();
        auto min_epoch = epoch_manager_.GetMinEpoch();
        while (true) {
          wake_time += gc_interval_;
          // check the flag before clearing garbage; otherwise, this thread may
          // miss garbage added between the check of each list and that of the flag
          const auto running = running_.load(kAcquire);
          if (const auto new_min = epoch_manager_.GetMinEpoch(); new_min != min_epoch) {
            min_epoch = new_min;
            const auto no_garbage =
                ClearGarbage<DBGROUP_MEMORY_EPOCH_BASED_GC_GARBAGE_TYPES>(min_epoch);
            // check all the lists again before stopping because destructors may
            // have added garbage into the lists already checked in the first pass
            if (!running && no_garbage
                && ClearGarbage<DBGROUP_MEMORY_EPOCH_BASED_GC_GARBAGE_TYPES>(min_epoch)) {
              break;
            }
          }
          std::this_thread::sleep_until(wake_time);
        }
      });
    }
    return true;
  }

  /**
   * @brief Stop garbage collection.
   *
   * @retval true if garbage collection has stopped.
   * @retval false if garbage collection is not running.
   * @note This function is not thread-safe because it destroys garbage lists.
   * Do not call it concurrently with `StartGC` or the other APIs of this GC.
   */
  auto
  StopGC()  //
      -> bool
  {
    if (!running_.load(kRelaxed)) return false;

    // wait all the cleaner threads return
    running_.store(false, kRelease);
    for (auto& t : cleaner_threads_) {
      t.join();
    }
    cleaner_threads_.clear();

    garbage_lists_ = decltype(garbage_lists_){};
    return true;
  }

  /*##########################################################################*
   * Public type definitions
   *##########################################################################*/

  class Builder
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr Builder() = default;

    constexpr Builder(const Builder&) = default;
    constexpr Builder(Builder&&) noexcept = default;

    constexpr auto operator=(const Builder&) -> Builder& = default;
    constexpr auto operator=(Builder&&) noexcept -> Builder& = default;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~Builder() = default;

    /*########################################################################*
     * Public utilities
     *########################################################################*/

    /**
     * @brief Construct a garbage collector with the set parameters.
     *
     * @return A constructed garbage collector.
     * @exception `std::invalid_argument` if the number of cleaner threads is zero.
     */
    [[nodiscard]]
    auto
    Build() const  //
        -> std::unique_ptr<EpochBasedGC>
    {
      return std::make_unique<EpochBasedGC>(gc_interval_, gc_thread_num_, reuse_capacity_);
    }

    /*########################################################################*
     * Public setters
     *########################################################################*/

    /**
     * @param gc_interval_ms The interval of garbage collection in milli
     * seconds.
     * @return Oneself.
     */
    constexpr auto
    SetGCInterval(                             //
        const size_t gc_interval_ms) noexcept  //
        -> Builder&
    {
      gc_interval_ = gc_interval_ms;
      return *this;
    }

    /**
     * @param gc_thread_num The number of cleaner threads.
     * @return Oneself.
     */
    constexpr auto
    SetGCThreadNum(                           //
        const size_t gc_thread_num) noexcept  //
        -> Builder&
    {
      gc_thread_num_ = gc_thread_num;
      return *this;
    }

    /**
     * @param reuse_capacity The maximum number of reusable pages for each
     * thread.
     * @return Oneself.
     */
    constexpr auto
    SetReusablePageNum(                        //
        const size_t reuse_capacity) noexcept  //
        -> Builder&
    {
      reuse_capacity_ = reuse_capacity;
      return *this;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The interval of garbage collection in milli seconds.
    size_t gc_interval_{kDefaultGCTime};

    /// @brief The number of cleaner threads.
    size_t gc_thread_num_{kDefaultGCThreadNum};

    /// @brief The maximum number of reusable pages for each thread.
    size_t reuse_capacity_{kDefaultReusePageCapacity};
  };

 private:
  /*##########################################################################*
   * Internal utilities for initialization and finalization
   *##########################################################################*/

  /**
   * @brief Allocate the space of garbage lists for each target.
   *
   * @tparam Targets Classes for representing target garbage.
   */
  template <class... Targets>
  void
  InitializeGarbageLists()
  {
    ((std::get<GarbageListsPtr<Targets>>(garbage_lists_) =
          std::make_unique<GarbageList<Targets>[]>(thread_num_)),
     ...);
  }

  /*##########################################################################*
   * Internal utility functions
   *##########################################################################*/

  /**
   * @return The ID of the current thread.
   * @exception `std::out_of_range` if the ID of the current thread is not less than
   * the maximum number of threads when this GC was constructed.
   */
  [[nodiscard]]
  auto
  GetThreadID() const  //
      -> size_t
  {
    // the maximum number of threads may be increased after construction
    const auto id = IDManager::GetThreadID();
    if (id >= thread_num_) [[unlikely]] {
      component::ThrowThreadIDOutOfRange();
    }
    return id;
  }

  /**
   * @brief Call a given function with the page class of a given size.
   *
   * @tparam Func A class of functions with a template parameter for page classes.
   * @param page_size The size of a target page.
   * @param func A function to be called with a page class (e.g., `Page4Ki`).
   * @return The return value of `func`.
   * @note This function aborts the process if an illegal `page_size` is given.
   */
  template <class Func>
  [[gnu::always_inline]]
  static auto
  DispatchPageSize(  //
      const size_t page_size,
      const Func& func)  //
      -> decltype(auto)
  {
    switch (page_size) {
      case k512:
        return func.template operator()<Page512>();
      case k1Ki:
        return func.template operator()<Page1Ki>();
      case k2Ki:
        return func.template operator()<Page2Ki>();
      case k4Ki:
        return func.template operator()<Page4Ki>();
      case k8Ki:
        return func.template operator()<Page8Ki>();
      case k16Ki:
        return func.template operator()<Page16Ki>();
      case k32Ki:
        return func.template operator()<Page32Ki>();
      case k64Ki:
        return func.template operator()<Page64Ki>();
      [[unlikely]] default:
        component::AbortWithIllegalPageSize(page_size);
    }
  }

  /**
   * @tparam Target A class for representing target garbage.
   * @param id The ID of the current thread.
   * @return A garbage list for a given target class.
   */
  template <class Target>
  [[nodiscard]]
  auto
  GetGarbageList(  //
      const size_t id) noexcept
  {
    return &(std::get<GarbageListsPtr<Target>>(garbage_lists_)[id]);
  }

  /**
   * @brief Clear registered garbage if possible.
   *
   * @tparam Target The current class in garbage targets.
   * @tparam Tails The remaining classes in garbage targets.
   * @param min_epoch An epoch to check whether garbage can be freed.
   */
  template <class Target, class... Tails>
  auto
  ClearGarbage(                    //
      const Serial64_t min_epoch)  //
      -> bool
  {
    thread_local std::vector<void*> reuse_pages{};
    thread_local std::uniform_int_distribution<size_t> dist{0, thread_num_ - 1};
    thread_local std::mt19937_64 rand{std::random_device{}()};

    auto& lists = std::get<GarbageListsPtr<Target>>(garbage_lists_);
    auto no_garbage = true;
    for (size_t i = 0, pos = dist(rand); i < thread_num_; ++i) {
      if (++pos >= thread_num_) {
        pos = 0;
      }
      no_garbage &= lists[pos].ClearGarbage(pos, min_epoch, reuse_capacity_, reuse_pages);
    }
    for (auto* const page : reuse_pages) {
      Release<Target>(page);
    }
    reuse_pages.clear();

    if constexpr (sizeof...(Tails) > 0) {
      // clear the remaining targets even if this target still has garbage
      const auto no_rest_garbage = ClearGarbage<Tails...>(min_epoch);
      return no_garbage && no_rest_garbage;
    }
    return no_garbage;
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(
      !component::HasDuplicateTargets<DBGROUP_MEMORY_EPOCH_BASED_GC_GARBAGE_TYPES>(),
      "GC targets must not be duplicated, including `DefaultTarget` and `Page512`-`Page64Ki`.");

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The interval of garbage collection in milli seconds.
  std::chrono::milliseconds gc_interval_{kDefaultGCTime};

  /// @brief The maximum number of worker threads.
  size_t thread_num_{IDManager::GetMaxThreadNum()};

  /// @brief The number of cleaner threads.
  size_t gc_thread_num_{kDefaultGCThreadNum};

  /// @brief The maximum number of reusable pages for each thread.
  size_t reuse_capacity_{kDefaultReusePageCapacity};

  /// @brief An epoch manager.
  EpochManager epoch_manager_{kDefaultGCTime};

  /// @brief Worker threads for releasing garbage.
  std::vector<std::thread> cleaner_threads_{};

  /// @brief A flag for checking if garbage collection is running.
  std::atomic_bool running_{};

  /// @brief A tuple containing the garbage lists of each GC target.
  GarbageListsTuple<DBGROUP_MEMORY_EPOCH_BASED_GC_GARBAGE_TYPES> garbage_lists_{};
};

/**
 * @brief A class for constructing an object.
 *
 * @tparam GCTargets Classes for representing target garbage.
 * @deprecated Use `EpochBasedGC<GCTargets...>::Builder` instead.
 */
template <class... GCTargets>
class [[deprecated("Use EpochBasedGC<GCTargets...>::Builder instead.")]] Builder
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using GC_t = EpochBasedGC<GCTargets...>;

 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr Builder() = default;

  constexpr Builder(const Builder&) = default;
  constexpr Builder(Builder&&) noexcept = default;

  constexpr auto operator=(const Builder&) -> Builder& = default;
  constexpr auto operator=(Builder&&) noexcept -> Builder& = default;

  /*##########################################################################*
   * Public destructor
   *##########################################################################*/

  ~Builder() = default;

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Construct an object using the set parameters.
   *
   * @return The @c std::unique_ptr of an object.
   * @exception `std::invalid_argument` if the number of cleaner threads is zero.
   */
  [[nodiscard]]
  auto
  Build() const  //
      -> std::unique_ptr<GC_t>
  {
    return std::make_unique<GC_t>(gc_interval_, gc_thread_num_, reuse_capacity_);
  }

  /*##########################################################################*
   * Public setters
   *##########################################################################*/

  /**
   * @param gc_interval_ms The interval of garbage collection in milli seconds.
   * @return Oneself.
   */
  constexpr auto
  SetGCInterval(                             //
      const size_t gc_interval_ms) noexcept  //
      -> Builder&
  {
    gc_interval_ = gc_interval_ms;
    return *this;
  }

  /**
   * @param gc_thread_num The number of cleaner threads.
   * @return Oneself.
   */
  constexpr auto
  SetGCThreadNum(                           //
      const size_t gc_thread_num) noexcept  //
      -> Builder&
  {
    gc_thread_num_ = gc_thread_num;
    return *this;
  }

  /**
   * @param reuse_capacity The maximum number of reusable pages for each thread.
   * @return Oneself.
   */
  constexpr auto
  SetReusablePageNum(                        //
      const size_t reuse_capacity) noexcept  //
      -> Builder&
  {
    reuse_capacity_ = reuse_capacity;
    return *this;
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The interval of garbage collection in milli seconds.
  size_t gc_interval_{kDefaultGCTime};

  /// @brief The number of cleaner threads.
  size_t gc_thread_num_{kDefaultGCThreadNum};

  /// @brief The maximum number of reusable pages for each thread.
  size_t reuse_capacity_{kDefaultReusePageCapacity};
};

}  // namespace dbgroup::memory

#endif  // MEMORY_MANAGER_DBGROUP_MEMORY_EPOCH_BASED_GC_HPP_
