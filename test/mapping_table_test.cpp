/*
 * Copyright 2023 Database Group, Nagoya University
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
#include "dbgroup/memory/mapping_table.hpp"

// C++ standard libraries
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>
#if defined(__SANITIZE_ADDRESS__)
#define MEMORY_MANAGER_TEST_USE_LSAN
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define MEMORY_MANAGER_TEST_USE_LSAN
#endif
#endif
#ifdef MEMORY_MANAGER_TEST_USE_LSAN
#include <sanitizer/lsan_interface.h>
#endif

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/lock/utility.hpp>

// local sources
#include "dbgroup/memory/epoch_based_gc.hpp"
#include "dbgroup/memory/utility.hpp"

namespace dbgroup::memory::test
{
/*############################################################################*
 * Global type aliases
 *############################################################################*/

using GC = EpochBasedGC<PageIDTarget>;
using Table = MappingTable<GC>;

/*############################################################################*
 * Global classes
 *############################################################################*/

/// @brief A garbage target for other components sharing a garbage collector.
struct AnotherTarget : public DefaultTarget {
  using T = uint64_t;
};

/*############################################################################*
 * Global constants
 *############################################################################*/

constexpr size_t kOverSheetCapacity = static_cast<size_t>(Table::kColNum * Table::kRowNum * 1.1);
constexpr size_t kThreadNum = DBGROUP_TEST_THREAD_NUM;
constexpr size_t kPageSize = k4Ki;
constexpr size_t kGCInterval = 1;
constexpr std::chrono::seconds kTimeout{10};
constexpr bool kUseCASWeak = true;

/*############################################################################*
 * Fixture class definition
 *############################################################################*/

class MappingTableFixture : public testing::Test
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using PIDContainer = std::vector<uint64_t>;

 protected:
  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    table_ = std::make_unique<Table>(kPageSize, BuildGC());
  }

  void
  TearDown() override
  {
  }

  /*##########################################################################*
   * Utility functions
   *##########################################################################*/

  static auto
  BuildGC()  //
      -> std::shared_ptr<GC>
  {
    return Builder<PageIDTarget>{}.SetGCInterval(kGCInterval).Build();
  }

  auto
  GetPageIDs(               //
      const size_t id_num)  //
      -> PIDContainer
  {
    PIDContainer ids{};
    ids.reserve(id_num);

    for (size_t i = 0; i < id_num; ++i) {
      const auto pid = table_->ReservePageID();
      EXPECT_TRUE(Table::IsPageID(pid));
      EXPECT_EQ(table_->Load(pid), nullptr);
      table_->Store(pid, reinterpret_cast<void*>(pid));
      ids.emplace_back(pid);
    }

    return ids;
  }

  auto
  GetPageIDsWithMultiThreads(  //
      const size_t id_num)     //
      -> PIDContainer
  {
    // lambda function to run tests with multi threads
    auto f = [&](std::promise<PIDContainer> p, const size_t id_num) {
      auto&& lids = GetPageIDs(id_num);
      p.set_value(std::move(lids));
    };

    // run GetNewLogicalGetID with multi-threads
    std::vector<std::future<PIDContainer>> futures{};
    futures.reserve(kThreadNum);
    for (size_t i = 0; i < kThreadNum; ++i) {
      std::promise<PIDContainer> p;
      futures.emplace_back(p.get_future());
      std::thread{f, std::move(p), id_num}.detach();
    }

    // gather results
    PIDContainer ids{};
    ids.reserve(id_num * kThreadNum);
    for (auto&& future : futures) {
      auto&& ids_per_thread = future.get();
      ids.insert(ids.end(), ids_per_thread.begin(), ids_per_thread.end());
    }

    return ids;
  }

  /**
   * @brief Wait until the actual memory usage becomes a given value.
   *
   * @param expected An expected actual usage in bytes.
   * @retval true if the usage becomes the expected value.
   * @retval false if timeout occurs.
   */
  auto
  WaitForUsage(               //
      const size_t expected)  //
      -> bool
  {
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    while (std::chrono::steady_clock::now() < deadline) {
      if (table_->GetMemoryUsage().first == expected) return true;
      std::this_thread::sleep_for(std::chrono::milliseconds{kGCInterval});
    }
    return false;
  }

  /*##########################################################################*
   * Functions for verification
   *##########################################################################*/

  void
  VerifyPageIDs(  //
      PIDContainer& ids)
  {
    // reserved PIDs are unique
    std::sort(ids.begin(), ids.end());
    auto&& actual_end = std::unique(ids.begin(), ids.end());
    EXPECT_EQ(ids.end(), actual_end);

    // load the sorted values
    for (auto&& pid : ids) {
      auto* val = table_->Load<size_t>(pid);
      EXPECT_EQ(pid, reinterpret_cast<size_t>(val));
      table_->Store(pid, nullptr);
    }
  }

  void
  VerifyCAS(  //
      const bool use_cas_weak)
  {
    constexpr size_t kRepeatNum = 1E6;
    const auto pid = table_->ReservePageID();

    std::vector<std::thread> threads{};
    for (size_t i = 0; i < kThreadNum; ++i) {
      threads.emplace_back([&]() {
        for (size_t j = 0; j < kRepeatNum; ++j) {
          auto* expected = table_->Load(pid);
          while (true) {
            auto* desired = reinterpret_cast<void*>(reinterpret_cast<size_t>(expected) + 1);
            if ((use_cas_weak && table_->CAS(pid, expected, desired))
                || (!use_cas_weak && table_->CASStrong(pid, expected, desired))) {
              break;
            }
            CPP_UTILITY_SPINLOCK_HINT
          }
        }
      });
    }
    for (auto&& t : threads) {
      t.join();
    }

    auto sum = reinterpret_cast<size_t>(table_->Load(pid));
    EXPECT_EQ(sum, kThreadNum * kRepeatNum);
    table_->Store(pid, nullptr);
  }

  void
  VerifyCASWithTypedPages(  //
      const bool use_cas_weak)
  {
    const uint64_t old_page{};
    const uint64_t new_page{};
    const auto pid = table_->ReservePageID();
    table_->Store(pid, &old_page);

    auto cas = [&](const uint64_t*& expected, const uint64_t* desired) {
      return use_cas_weak ? table_->CAS(pid, expected, desired)
                          : table_->CASStrong(pid, expected, desired);
    };

    // a failed CAS writes back the current page
    const uint64_t* expected = &new_page;
    EXPECT_FALSE(cas(expected, &new_page));
    EXPECT_EQ(expected, &old_page);

    // a successful CAS installs a desired page (retry for spurious failures)
    while (!cas(expected, &new_page)) {
      EXPECT_EQ(expected, &old_page);
    }
    EXPECT_EQ(table_->Load<const uint64_t>(pid), &new_page);

    // the destructor must not release the local pages
    table_->Store(pid, nullptr);
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  std::unique_ptr<Table> table_{nullptr};
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST_F(MappingTableFixture, ReservePageIDsInRowReturnUniqueIDs)
{
  auto&& ids = GetPageIDs(Table::kColNum - 1);
  VerifyPageIDs(ids);
}

TEST_F(MappingTableFixture, ReservePageIDsOverSheetsReturnUniqueIDs)
{
  auto&& ids = GetPageIDs(kOverSheetCapacity);
  VerifyPageIDs(ids);
}

TEST_F(MappingTableFixture, ReservePageIDsInRowWithMultiThreadsReturnUniqueIDs)
{
  auto&& ids = GetPageIDsWithMultiThreads((Table::kColNum / kThreadNum) - 1);
  VerifyPageIDs(ids);
}

TEST_F(MappingTableFixture, ReservePageIDsOverSheetsWithMultiThreadsReturnUniqueIDs)
{
  auto&& ids = GetPageIDsWithMultiThreads(kOverSheetCapacity);
  VerifyPageIDs(ids);
}

TEST_F(MappingTableFixture, CASUpdateStoredPageAtomically)
{  //
  VerifyCAS(kUseCASWeak);
}

TEST_F(MappingTableFixture, CASStrongUpdateStoredPageAtomically)
{  //
  VerifyCAS(!kUseCASWeak);
}

TEST_F(MappingTableFixture, CASWithTypedPagesUpdateExpectedPageOnFailure)
{  //
  VerifyCASWithTypedPages(kUseCASWeak);
}

TEST_F(MappingTableFixture, CASStrongWithTypedPagesUpdateExpectedPageOnFailure)
{  //
  VerifyCASWithTypedPages(!kUseCASWeak);
}

TEST_F(MappingTableFixture, GetMemoryUsageReturnUsageOfReservedSpaces)
{
  constexpr size_t kColNum = Table::kColNum;
  constexpr size_t kRowNum = Table::kRowNum;
  constexpr size_t kIDsInSheet = kColNum * kRowNum;

  size_t reserved_num = 0;
  for (const size_t target_num : {0UL, 1UL, kColNum - 1, kColNum, kColNum + 1, kIDsInSheet - 1,
                                  kIDsInSheet, kOverSheetCapacity}) {
    for (; reserved_num < target_num; ++reserved_num) {
      static_cast<void>(table_->ReservePageID());
    }

    // the next row (and sheet) is allocated in advance after kPreallocColID
    auto row_num = reserved_num / kColNum + 1;
    auto sheet_num = (row_num - 1) / kRowNum + 1;
    if (reserved_num % kColNum > Table::kPreallocColID) {
      ++row_num;
      if ((row_num - 1) % kRowNum == 0) ++sheet_num;
    }

    // a table page has a header (a cache line) and pointers to sheets, rows, and pages
    const auto [used, reserved] = table_->GetMemoryUsage();
    EXPECT_EQ(reserved, (1 + sheet_num + row_num) * kVMPageSize);
    EXPECT_EQ(used, kCacheLineSize + kWordSize * (sheet_num + row_num + reserved_num));
  }
}

TEST_F(MappingTableFixture, ReservePageIDReturnSequentialIDsAcrossRowsAndSheets)
{
  for (size_t i = 0; i < kOverSheetCapacity; ++i) {
    const auto sheet_id = i / (Table::kColNum * Table::kRowNum);
    const auto row_id = (i / Table::kColNum) % Table::kRowNum;
    const auto col_id = i % Table::kColNum;
    const auto expected =
        Table::kLPIDFlag | (sheet_id << Table::kSheetShift) | (row_id << Table::kRowShift) | col_id;
    ASSERT_EQ(table_->ReservePageID(), expected);
  }
}

TEST_F(MappingTableFixture, DestructorReleaseStoredPagesWithTheirAlignment)
{
  constexpr size_t kOddPageSize = 3000;  // not a power of two
  constexpr size_t kPageNum = 8;
  for (const auto page_size : {k512, k1Ki, k2Ki, k4Ki, k8Ki, k16Ki, k32Ki, k64Ki, kOddPageSize}) {
    auto table = std::make_unique<Table>(page_size, BuildGC());
    for (size_t i = 0; i < kPageNum; ++i) {
      const auto pid = table->ReservePageID();
      table->Store(pid, ::operator new(page_size, GetAlignValOnVirtualPages(page_size)));
    }
    // sanitizers detect leaked pages or mismatched alignments
    table.reset();
  }
}

TEST_F(MappingTableFixture, DeletePageIDReuseIDsAfterGC)
{
  constexpr size_t kIDNum = 1000;

  std::unordered_set<uint64_t> deleted{};
  for (size_t i = 0; i < kIDNum; ++i) {
    const auto pid = table_->ReservePageID();
    table_->Store(pid, reinterpret_cast<void*>(pid));  // dummy pages
    deleted.emplace(pid);
  }
  const auto [used, reserved] = table_->GetMemoryUsage();
  for (const auto pid : deleted) {
    table_->DeletePageID(pid);
  }
  ASSERT_TRUE(WaitForUsage(used - kIDNum * kWordSize));

  // deleted page IDs are reused with empty slots
  for (size_t i = 0; i < kIDNum; ++i) {
    const auto pid = table_->ReservePageID();
    EXPECT_EQ(deleted.erase(pid), 1);
    EXPECT_EQ(table_->Load(pid), nullptr);
  }
  EXPECT_EQ(table_->GetMemoryUsage().first, used);
  EXPECT_EQ(deleted.count(table_->ReservePageID()), 0);
}

TEST_F(MappingTableFixture, DeletePageIDDeferReuseWhileGuarded)
{
  constexpr size_t kWaitIntervalNum = 10;
  const auto pid = table_->ReservePageID();
  auto* page = reinterpret_cast<void*>(pid);  // a dummy page
  table_->Store(pid, page);
  const auto [used, reserved] = table_->GetMemoryUsage();

  {
    // a thread holding the old epoch can still read the page
    const auto guard = table_->GetGC()->CreateEpochGuard();
    table_->DeletePageID(pid);
    std::this_thread::sleep_for(std::chrono::milliseconds{kGCInterval * kWaitIntervalNum});
    EXPECT_EQ(table_->Load(pid), page);
    EXPECT_EQ(table_->GetMemoryUsage().first, used);
  }

  ASSERT_TRUE(WaitForUsage(used - kWordSize));
  EXPECT_EQ(table_->Load(pid), nullptr);
  EXPECT_EQ(table_->ReservePageID(), pid);
}

TEST_F(MappingTableFixture, LoadWithInvalidIDAborts)
{
  GTEST_FLAG_SET(death_test_style, "threadsafe");                       // GC threads are running
  EXPECT_DEATH(static_cast<void>(table_->Load(0)), "invalid page ID");  // not a page ID
}

TEST_F(MappingTableFixture, DeletePageIDWithInvalidIDsAborts)
{
  GTEST_FLAG_SET(death_test_style, "threadsafe");  // GC threads are running
  const auto pid = table_->ReservePageID();
  EXPECT_DEATH(table_->DeletePageID(0), "invalid page ID");        // not a page ID
  EXPECT_DEATH(table_->DeletePageID(pid + 1), "invalid page ID");  // not reserved
}

TEST_F(MappingTableFixture, ReserveAndDeletePageIDsWithMultiThreadsKeepIDsUnique)
{
  constexpr size_t kRepeatNum = 1E4;
  constexpr size_t kMaxIDNum = kThreadNum * kRepeatNum;
  static_assert(kMaxIDNum < Table::kColNum * Table::kRowNum);

  // flags for checking that each living page ID is reserved by only one thread
  std::vector<std::atomic_bool> in_use(kMaxIDNum);
  constexpr uint64_t kIDMask = (1UL << Table::kRowShift) - 1;
  auto to_index = [](const uint64_t pid) {
    return ((pid >> Table::kRowShift) & kIDMask) * Table::kColNum + (pid & kIDMask);
  };

  std::vector<std::thread> threads{};
  for (size_t i = 0; i < kThreadNum; ++i) {
    threads.emplace_back([&]() {
      for (size_t j = 0; j < kRepeatNum; ++j) {
        const auto guard = table_->GetGC()->CreateEpochGuard();
        const auto pid = table_->ReservePageID();
        ASSERT_LT(to_index(pid), kMaxIDNum);
        EXPECT_FALSE(in_use[to_index(pid)].exchange(true, std::memory_order_relaxed));
        EXPECT_EQ(table_->Load(pid), nullptr);
        table_->Store(pid, reinterpret_cast<void*>(pid));  // a dummy page

        in_use[to_index(pid)].store(false, std::memory_order_relaxed);
        table_->DeletePageID(pid);
      }
    });
  }
  for (auto&& t : threads) {
    t.join();
  }
  table_.reset();  // the table owns the GC, so it reuses all the deleted page IDs
}

TEST_F(MappingTableFixture, AddPageIDTargetAppendTargetOnlyIfAbsent)
{
  static_assert(std::is_same_v<AddPageIDTarget_t<EpochBasedGC<>>, EpochBasedGC<PageIDTarget>>);
  static_assert(std::is_same_v<AddPageIDTarget_t<EpochBasedGC<AnotherTarget>>,
                               EpochBasedGC<AnotherTarget, PageIDTarget>>);
  static_assert(std::is_same_v<AddPageIDTarget_t<EpochBasedGC<PageIDTarget, AnotherTarget>>,
                               EpochBasedGC<PageIDTarget, AnotherTarget>>);
  static_assert(std::is_same_v<AddPageIDTarget_t<Builder<AnotherTarget>>,
                               Builder<AnotherTarget, PageIDTarget>>);
}

TEST_F(MappingTableFixture, DeletePageIDWithGCSharedByOtherTargetsReuseIDs)
{
  using SharedGC = AddPageIDTarget_t<EpochBasedGC<AnotherTarget>>;
  std::shared_ptr<SharedGC> gc =
      AddPageIDTarget_t<Builder<AnotherTarget>>{}.SetGCInterval(kGCInterval).Build();
  auto table = std::make_unique<MappingTable<SharedGC>>(kPageSize, gc);
  gc->AddGarbage<AnotherTarget>(new uint64_t{0});  // garbage of another component

  const auto pid = table->ReservePageID();
  table->DeletePageID(pid);
  gc.reset();     // the table becomes the last owner
  table.reset();  // the destructor recycles the page ID and releases the garbage
}

TEST_F(MappingTableFixture, ConstructorWithoutGCThrowInvalidArgument)
{
  EXPECT_THROW(Table(kPageSize, nullptr), std::invalid_argument);
}

TEST_F(MappingTableFixture, DestructorWithSharedGCLeakTableAndKeepIDsReusable)
{
#ifdef MEMORY_MANAGER_TEST_USE_LSAN
  // the table intentionally leaks its internal arrays
  const __lsan::ScopedDisabler disabler{};
#endif
  constexpr size_t kIDNum = 1000;
  std::shared_ptr<GC> gc = BuildGC();
  auto table = std::make_unique<Table>(kPageSize, gc);
  {
    // defer recycling the deleted page IDs until the table is destroyed
    const auto guard = gc->CreateEpochGuard();
    for (size_t i = 0; i < kIDNum; ++i) {
      const auto pid = table->ReservePageID();
      table->Store(pid, reinterpret_cast<void*>(pid));  // dummy pages
      table->DeletePageID(pid);
    }

    testing::internal::CaptureStderr();
    table.reset();
    EXPECT_NE(testing::internal::GetCapturedStderr().find("WARNING"), std::string::npos);
  }

  // address sanitizers detect accesses to the destroyed table
  gc.reset();
}

}  // namespace dbgroup::memory::test
