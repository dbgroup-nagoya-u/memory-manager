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

// the corresponding header
#include "dbgroup/memory/component/list_holder.hpp"

// C++ standard libraries
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <thread>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/lock/utility.hpp>
#include <dbgroup/thread/id_manager.hpp>
#include <dbgroup/types.hpp>

// local sources
#include "dbgroup/memory/utility.hpp"

namespace dbgroup::memory::component::test
{
/*############################################################################*
 * Global type aliases
 *############################################################################*/

using Target = uint64_t;

/*############################################################################*
 * Global constants
 *############################################################################*/

constexpr size_t kLargeNum = 1024;
constexpr Serial64_t kMaxLong{std::numeric_limits<uint64_t>::max() / 2 - 1};
constexpr size_t kReusablePageNum = 32;

/*############################################################################*
 * Fixture declaration
 *############################################################################*/

class GarbageListFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Internal classes
   *##########################################################################*/

  struct SharedPtrTarget : public DefaultTarget {
    using T = std::shared_ptr<Target>;
    static constexpr bool kReusePages = true;
    static constexpr size_t kZeroFillSize = sizeof(T);
  };

  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using GarbageList_t = ListHolder<SharedPtrTarget>;
  using IDManager = ::dbgroup::thread::IDManager;

  /*##########################################################################*
   * Test setup/teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    current_epoch_ = Serial64_t{1};
    id_ = IDManager::GetThreadID();  // the main thread owns the list
    list_ = std::make_unique<GarbageList_t>();
  }

  void
  TearDown() override
  {
    list_->ClearGarbage(id_, kMaxLong, kReusablePageNum, reuse_pages_);
    for (auto* page : reuse_pages_) {
      Release<SharedPtrTarget>(page);
    }
    reuse_pages_.clear();
    list_.reset();
  }

  /*##########################################################################*
   * Internal utility functions
   *##########################################################################*/

  static auto
  IsFilledWithZeros(  //
      const void* page,
      const size_t size)  //
      -> bool
  {
    const std::span bytes{static_cast<const std::byte*>(page), size};
    return std::ranges::all_of(bytes, [](const std::byte b) { return b == std::byte{0}; });
  }

  void
  AddGarbage(  //
      const size_t n)
  {
    for (size_t i = 0; i < n; ++i) {
      auto* target = new Target{0};

      auto* page = list_->GetPageIfPossible();
      if (!page) {
        page = Allocate<std::shared_ptr<Target>>();
      }
      auto* garbage = new (page) std::shared_ptr<Target>{target};

      list_->AddGarbage(current_epoch_.load(), garbage);
      references_.emplace_back(*garbage);
    }
  }

  void
  CheckGarbage(  //
      const size_t n)
  {
    for (size_t i = 0; i < n; ++i) {
      ASSERT_TRUE(references_[i].expired());
    }
    for (size_t i = n; i < references_.size(); ++i) {
      ASSERT_FALSE(references_[i].expired());
    }
  }

  /*##########################################################################*
   * Verification APIs
   *##########################################################################*/

  void
  VerifyGCWithMultiThreads(      //
      const size_t cleaner_num)  //
  {
    const size_t loop_num = static_cast<size_t>(1E5) * cleaner_num;
    std::atomic_bool has_prepared = false;
    std::atomic_bool is_running = true;

    AddGarbage(loop_num);
    current_epoch_.store(current_epoch_.load(kRelaxed) + 1);

    std::thread loader{[&]() {
      while (!has_prepared) {
        CPP_UTILITY_SPINLOCK_HINT
      }
      for (size_t i = 0; i < loop_num; ++i) {
        AddGarbage(1);
        current_epoch_.store(current_epoch_.load(kRelaxed) + 1);
      }
    }};

    std::vector<std::thread> cleaners{};
    for (size_t i = 0; i < cleaner_num; ++i) {
      cleaners.emplace_back([&]() {
        while (!has_prepared) {
          CPP_UTILITY_SPINLOCK_HINT
        }
        thread_local std::vector<void*> reuse_pages{};
        while (is_running) {
          list_->ClearGarbage(id_, current_epoch_.load(kRelaxed) - 1, kReusablePageNum,
                              reuse_pages);
          for (auto* page : reuse_pages) {
            Release<SharedPtrTarget>(page);
          }
          reuse_pages.clear();
        }
        list_->ClearGarbage(id_, kMaxLong, kReusablePageNum, reuse_pages);
        for (auto* page : reuse_pages) {
          Release<SharedPtrTarget>(page);
        }
      });
    }

    has_prepared.store(true);
    loader.join();
    is_running.store(false);
    for (auto& t : cleaners) {
      t.join();
    }

    CheckGarbage(2 * loop_num);
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  std::atomic<Serial64_t> current_epoch_{};

  std::vector<std::weak_ptr<Target>> references_{};

  std::vector<void*> reuse_pages_{};

  /// @brief The thread ID that owns a target list.
  size_t id_{};

  std::unique_ptr<GarbageList_t> list_{};
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST_F(  //
    GarbageListFixture,
    ClearGarbageWithoutProtectedEpochReleaseAllGarbage)
{
  AddGarbage(kLargeNum);
  list_->ClearGarbage(id_, kMaxLong, kReusablePageNum, reuse_pages_);

  CheckGarbage(kLargeNum);
}

TEST_F(  //
    GarbageListFixture,
    ClearGarbageWithProtectedEpochKeepProtectedGarbage)
{
  const Serial64_t protected_epoch = current_epoch_.load() + 1;

  AddGarbage(kLargeNum);
  current_epoch_ = protected_epoch;
  AddGarbage(kLargeNum);
  list_->ClearGarbage(id_, protected_epoch, kReusablePageNum, reuse_pages_);

  CheckGarbage(kLargeNum);
}

TEST_F(  //
    GarbageListFixture,
    ClearGarbageBeforeAddingGarbageReturnTrue)
{
  EXPECT_TRUE(list_->ClearGarbage(id_, kMaxLong, kReusablePageNum, reuse_pages_));
  EXPECT_TRUE(reuse_pages_.empty());
}

TEST_F(  //
    GarbageListFixture,
    GetPageIfPossibleWithoutPagesReturnNullptr)
{
  EXPECT_EQ(nullptr, list_->GetPageIfPossible());
}

TEST_F(  //
    GarbageListFixture,
    GetPageIfPossibleWithPagesReturnReusablePage)
{
  AddGarbage(kLargeNum);
  list_->ClearGarbage(id_, kMaxLong, kReusablePageNum, reuse_pages_);

  for (size_t i = 0; i < kReusablePageNum; ++i) {
    auto* page = list_->GetPageIfPossible();
    ASSERT_NE(nullptr, page);
    EXPECT_TRUE(IsFilledWithZeros(page, SharedPtrTarget::kZeroFillSize));
    Release<std::shared_ptr<Target>>(page);
  }
  EXPECT_EQ(nullptr, list_->GetPageIfPossible());
}

TEST_F(  //
    GarbageListFixture,
    ClearGarbageWithoutOwnerReleaseGarbageWithoutReuse)
{
  // reserve and release a thread ID by a temporary thread
  size_t id{};
  std::thread{[&id] { id = IDManager::GetThreadID(); }}.join();
  ASSERT_FALSE(IDManager::IsReserved(id));

  AddGarbage(kLargeNum);
  list_->ClearGarbage(id, kMaxLong, kReusablePageNum, reuse_pages_);

  CheckGarbage(kLargeNum);
  EXPECT_TRUE(reuse_pages_.empty());
  EXPECT_EQ(nullptr, list_->GetPageIfPossible());
}

TEST_F(  //
    GarbageListFixture,
    AddGarbageWithSingleCleaner)
{
  VerifyGCWithMultiThreads(1);
}

TEST_F(  //
    GarbageListFixture,
    AddGarbageWithManyCleaner)
{
  VerifyGCWithMultiThreads(kLogicalCoreNum);
}

}  // namespace dbgroup::memory::component::test
