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
#include "dbgroup/memory/epoch_based_gc.hpp"

// C++ standard libraries
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <latch>
#include <memory>
#include <mutex>
#include <new>
#include <random>
#include <span>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/thread/id_manager.hpp>

// local sources
#include "dbgroup/memory/utility.hpp"

namespace dbgroup::memory::test
{
/*############################################################################*
 * Global type aliases
 *############################################################################*/

using Target = uint64_t;

/*############################################################################*
 * Global classes
 *############################################################################*/

struct SharedPtrTarget : public DefaultTarget {
  using T = std::shared_ptr<Target>;
  static constexpr bool kReusePages = true;
  static constexpr size_t kZeroFillSize = sizeof(T);
};

class EpochBasedGCFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using EpochBasedGC_t = EpochBasedGC<SharedPtrTarget>;
  using GCBuilder = typename EpochBasedGC_t::Builder;
  using GarbageRef = std::vector<std::weak_ptr<Target>>;

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  static constexpr size_t kThreadNum = kLogicalCoreNum;
  static constexpr size_t kGCInterval = 1;
  static constexpr size_t kGarbageNumLarge = 1E6;

  /*##########################################################################*
   * Test setup/teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    static_assert(EpochBasedGC_t::HasTarget<SharedPtrTarget>());
    static_assert(!EpochBasedGC_t::HasTarget<void>());
    static_assert(!EpochBasedGC<>::HasTarget<SharedPtrTarget>());

    struct OtherTarget : public DefaultTarget {
    };
    static_assert(EpochBasedGC<OtherTarget, SharedPtrTarget>::HasTarget<SharedPtrTarget>());
    static_assert(!EpochBasedGC<OtherTarget, SharedPtrTarget>::HasTarget<void>());
  }

  void
  TearDown() override
  {
    gc_.reset();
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
      std::promise<GarbageRef> p)
  {
    GarbageRef target_weak_ptrs;
    for (size_t loop = 0; loop < kGarbageNumLarge; ++loop) {
      auto* target = new Target{loop};
      auto* page = gc_->GetPageIfPossible<SharedPtrTarget>();
      auto* target_shared =
          !page ? new std::shared_ptr<Target>{target} : new (page) std::shared_ptr<Target>{target};

      target_weak_ptrs.emplace_back(*target_shared);
      gc_->AddGarbage<SharedPtrTarget>(target_shared);
    }

    p.set_value(std::move(target_weak_ptrs));
  }

  auto
  TestGC(                       //
      const size_t thread_num)  //
      -> GarbageRef
  {
    std::vector<std::future<GarbageRef>> futures;
    for (size_t i = 0; i < thread_num; ++i) {
      std::promise<GarbageRef> p;
      futures.emplace_back(p.get_future());
      std::thread{&EpochBasedGCFixture::AddGarbage, this, std::move(p)}.detach();
    }

    GarbageRef target_weak_ptrs;
    for (auto& future : futures) {
      auto weak_ptrs = future.get();
      target_weak_ptrs.insert(target_weak_ptrs.end(), weak_ptrs.begin(), weak_ptrs.end());
    }

    return target_weak_ptrs;
  }

  auto
  TestReuse(                    //
      const size_t thread_num)  //
      -> GarbageRef
  {
    // an array for embedding reserved pages
    std::array<std::atomic<std::shared_ptr<Target>*>, kThreadNum> arr{};
    for (auto& page : arr) {
      page.store(nullptr, std::memory_order_release);
    }

    // a lambda function for embedding pages in each thread
    auto f = [&](std::promise<GarbageRef> p) {
      // prepare a random-value engine
      std::mt19937_64 rand_engine(std::random_device{}());
      std::uniform_int_distribution<size_t> id_dist{0, arr.size() - 1};

      GarbageRef target_weak_ptrs;
      for (size_t loop = 0; loop < kGarbageNumLarge; ++loop) {
        const auto guard = gc_->CreateEpochGuard();

        // prepare a page for embedding
        auto* target = new Target{loop};
        auto* page = gc_->GetPageIfPossible<SharedPtrTarget>();
        auto* target_shared =  //
            !page ? new std::shared_ptr<Target>{target}
                  : new (page) std::shared_ptr<Target>{target};

        // embed the page
        const auto pos = id_dist(rand_engine);
        auto* expected = arr.at(pos).load(std::memory_order_acquire);
        while (!arr.at(pos).compare_exchange_weak(expected, target_shared,  //
                                                  std::memory_order_acq_rel)) {
          // continue until embedding succeeds
        }

        target_weak_ptrs.emplace_back(*target_shared);
        if (expected) gc_->AddGarbage<SharedPtrTarget>(expected);
      }

      p.set_value(std::move(target_weak_ptrs));
    };

    // run a reuse test with multi-threads
    std::vector<std::future<GarbageRef>> futures;
    for (size_t i = 0; i < thread_num; ++i) {
      std::promise<GarbageRef> p;
      futures.emplace_back(p.get_future());
      std::thread{f, std::move(p)}.detach();
    }

    // gather weak pointers of GC targets
    GarbageRef target_weak_ptrs;
    for (auto& future : futures) {
      auto weak_ptrs = future.get();
      target_weak_ptrs.insert(target_weak_ptrs.end(), weak_ptrs.begin(), weak_ptrs.end());
    }

    // delete remaining instances
    for (auto& page : arr) {
      auto* shared_p = page.load(std::memory_order_acquire);
      delete shared_p;
    }

    return target_weak_ptrs;
  }

  /*##########################################################################*
   * Functions for verification
   *##########################################################################*/

  void
  VerifyDestructor(  //
      const size_t thread_num)
  {
    gc_ = GCBuilder{}.SetGCInterval(kGCInterval).SetGCThreadNum(thread_num).Build();

    // register garbage to GC
    auto target_weak_ptrs = TestGC(thread_num);

    // GC deletes all targets during its deconstruction
    gc_.reset(nullptr);

    // check there is no reference to target pointers
    for (const auto& target_weak : target_weak_ptrs) {
      EXPECT_TRUE(target_weak.expired());
    }
  }

  void
  VerifyCreateEpochGuard(  //
      const size_t thread_num)
  {
    gc_ = GCBuilder{}.SetGCInterval(kGCInterval).SetGCThreadNum(thread_num).Build();

    // a lambda function to keep an epoch guard
    auto create_guard = [&](std::promise<Target> p) {
      const auto guard = gc_->CreateEpochGuard();
      p.set_value(0);  // set promise to notice
      const auto lock = std::unique_lock<std::mutex>{mtx_};
    };

    // create an epoch guard on anther thread
    std::thread guarder;

    {
      // create a lock to keep an epoch guard
      const auto thread_lock = std::unique_lock<std::mutex>{mtx_};

      // create an epoch guard
      std::promise<Target> p;
      auto f = p.get_future();
      guarder = std::thread{create_guard, std::move(p)};
      f.get();

      // register garbage to GC
      auto target_weak_ptrs = TestGC(thread_num);

      // check target pointers remain
      for (const auto& target_weak : target_weak_ptrs) {
        EXPECT_FALSE(target_weak.expired());
      }
    }

    guarder.join();
  }

  void
  VerifyReusePageIfPossible(  //
      const size_t thread_num)
  {
    gc_ = GCBuilder{}.SetGCInterval(kGCInterval).SetGCThreadNum(thread_num).Build();

    // register garbage to GC
    auto target_weak_ptrs = TestReuse(thread_num);
    gc_->StopGC();

    // check there is no reference to target pointers
    for (const auto& target_weak : target_weak_ptrs) {
      EXPECT_TRUE(target_weak.expired());
    }
  }

  static void
  VerifyDefaultTarget()
  {
    const auto gc = GCBuilder{}.SetGCInterval(kGCInterval).SetGCThreadNum(kThreadNum).Build();

    for (size_t loop = 0; loop < kGarbageNumLarge; ++loop) {
      auto* target = new Target{loop};
      gc->AddGarbage(target);
    }
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  std::unique_ptr<EpochBasedGC_t> gc_{};

  std::mutex mtx_{};
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST_F(  //
    EpochBasedGCFixture,
    DestructorWithSingleThreadReleaseAllGarbage)
{
  VerifyDestructor(1);
}

TEST_F(  //
    EpochBasedGCFixture,
    DestructorWithManyThreadsReleaseAllGarbage)
{
  VerifyDestructor(kThreadNum);
}

TEST_F(  //
    EpochBasedGCFixture,
    StopGCReleaseGarbageAddedDuringCleaning)
{
  constexpr std::chrono::milliseconds kStopTime{20};
  gc_ = GCBuilder{}.SetGCInterval(kGCInterval).SetGCThreadNum(1).Build();

  // stall the cleaner thread while it is releasing the first garbage
  std::promise<void> stalled{};
  std::promise<void> resume{};
  auto stall = [&stalled, resumed = resume.get_future().share()](const Target* target) {
    stalled.set_value();
    resumed.wait();
    delete target;
  };
  gc_->AddGarbage<SharedPtrTarget>(new std::shared_ptr<Target>{new Target{0}, stall});
  stalled.get_future().wait();

  // the cleaner thread has already checked the end of the garbage list
  auto* target_shared = new std::shared_ptr<Target>{new Target{1}};
  const std::weak_ptr<Target> target_weak = *target_shared;
  gc_->AddGarbage<SharedPtrTarget>(target_shared);

  // resume the cleaner thread after `StopGC` is called
  std::thread resumer{[&] {
    std::this_thread::sleep_for(kStopTime);
    resume.set_value();
  }};
  gc_->StopGC();
  resumer.join();
  EXPECT_TRUE(target_weak.expired());
}

TEST_F(  //
    EpochBasedGCFixture,
    StopGCReleaseGarbageAddedByDestructors)
{
  constexpr size_t kGarbageNum = 10;
  gc_ = GCBuilder{}.SetGCInterval(kGCInterval).SetGCThreadNum(1).Build();

  // each garbage instance adds the next one when a cleaner thread destructs it
  size_t released_num = 0;
  std::function<void(const Target*)> add_next = [&](const Target* target) {
    delete target;
    if (++released_num >= kGarbageNum) return;
    gc_->AddGarbage<SharedPtrTarget>(new std::shared_ptr<Target>{new Target{0}, add_next});
  };
  gc_->AddGarbage<SharedPtrTarget>(new std::shared_ptr<Target>{new Target{0}, add_next});

  gc_->StopGC();
  EXPECT_EQ(released_num, kGarbageNum);
}

TEST_F(  //
    EpochBasedGCFixture,
    CreateEpochGuardWithSingleThreadProtectGarbage)
{
  VerifyCreateEpochGuard(1);
}

TEST_F(  //
    EpochBasedGCFixture,
    CreateEpochGuardWithManyThreadsProtectGarbage)
{
  VerifyCreateEpochGuard(kThreadNum);
}

TEST_F(  //
    EpochBasedGCFixture,
    ReusePageWithSingleThreadConsistentlyReusePages)
{
  VerifyReusePageIfPossible(1);
}

TEST_F(  //
    EpochBasedGCFixture,
    ReusePageWithManyThreadsConsistentlyReusePages)
{
  VerifyReusePageIfPossible(kThreadNum);
}

TEST_F(  //
    EpochBasedGCFixture,
    EmptyDeclarationActAsGCOnlyMode)
{
  VerifyDefaultTarget();
}

TEST_F(  //
    EpochBasedGCFixture,
    GCManageCommonPageSizes)
{
  const auto gc = GCBuilder{}.SetGCInterval(kGCInterval).Build();
  for (size_t page_size = k512; page_size <= k64Ki; page_size <<= 1UL) {
    auto* page = ::operator new(page_size, GetAlignValOnVirtualPages(page_size));
    gc->AddGarbage(page, page_size);
    do {
      page = gc->GetPageIfPossible(page_size);
    } while (!page);
    EXPECT_TRUE(IsFilledWithZeros(page, page_size));
    ::operator delete(page, GetAlignValOnVirtualPages(page_size));
  }
}

TEST_F(  //
    EpochBasedGCFixture,
    GCAbortWithIllegalPageSizes)
{
  GTEST_FLAG_SET(death_test_style, "threadsafe");  // GC threads are running
  const auto gc = GCBuilder{}.SetGCInterval(kGCInterval).Build();
  EXPECT_DEATH(static_cast<void>(gc->GetPageIfPossible(0)), "illegal page size 0");
  EXPECT_DEATH(gc->AddGarbage(nullptr, 0), "illegal page size 0");
}

TEST_F(  //
    EpochBasedGCFixture,
    GCReturnNoPagesToThreadsWithoutGarbage)
{
  const auto gc = GCBuilder{}.SetGCInterval(kGCInterval).Build();
  std::thread{[&gc] {
    EXPECT_EQ(nullptr, gc->GetPageIfPossible<SharedPtrTarget>());
    EXPECT_EQ(nullptr, gc->GetPageIfPossible(k4Ki));
  }}.join();
}

TEST_F(  //
    EpochBasedGCFixture,
    GCWithoutCleanerThreadsThrowInvalidArgument)
{
  EXPECT_THROW(static_cast<void>(GCBuilder{}.SetGCThreadNum(0).Build()), std::invalid_argument);
}

TEST_F(  //
    EpochBasedGCFixture,
    GCReleaseGarbageOfAllTargetsEvenIfDefaultTargetRemains)
{
  const auto gc = GCBuilder{}.SetGCInterval(kGCInterval).Build();
  auto* target_shared = new std::shared_ptr<Target>{new Target{0}};
  const std::weak_ptr<Target> target_weak = *target_shared;
  gc->AddGarbage<SharedPtrTarget>(target_shared);

  // keep adding garbage of the default target, which always remains in GC
  constexpr std::chrono::seconds kTimeout{10};
  constexpr std::chrono::microseconds kAddInterval{100};
  const auto deadline = std::chrono::steady_clock::now() + kTimeout;
  while (!target_weak.expired() && std::chrono::steady_clock::now() < deadline) {
    gc->AddGarbage(new Target{0});
    std::this_thread::sleep_for(kAddInterval);
  }
  EXPECT_TRUE(target_weak.expired());
}

TEST_F(  //
    EpochBasedGCFixture,
    GCWithTooLargeThreadIDsThrowOutOfRange)
{
  using IDManager = ::dbgroup::thread::IDManager;

  // construct GC for only one thread, and then increase the capacity
  const auto max_thread_num = IDManager::GetMaxThreadNum();
  IDManager::SetMaxThreadNum(1);
  const auto gc = GCBuilder{}.SetGCInterval(kGCInterval).Build();
  IDManager::SetMaxThreadNum(max_thread_num);

  // run threads simultaneously so that some of them have thread IDs over the capacity
  constexpr size_t kWorkerNum = 2;
  std::latch ready{kWorkerNum};
  std::atomic_size_t thrown_num{0};
  auto f = [&] {
    const auto id = IDManager::GetThreadID();
    ready.arrive_and_wait();
    if (id == 0) return;

    auto* garbage = new Target{0};
    EXPECT_THROW(gc->AddGarbage(garbage), std::out_of_range);
    EXPECT_THROW(gc->AddGarbage(garbage, k4Ki), std::out_of_range);
    EXPECT_THROW(static_cast<void>(gc->GetPageIfPossible<SharedPtrTarget>()), std::out_of_range);
    EXPECT_THROW(static_cast<void>(gc->GetPageIfPossible(k4Ki)), std::out_of_range);
    delete garbage;
    thrown_num.fetch_add(1, std::memory_order_relaxed);
  };

  std::vector<std::thread> threads{};
  for (size_t i = 0; i < kWorkerNum; ++i) {
    threads.emplace_back(f);
  }
  for (auto& t : threads) {
    t.join();
  }
  EXPECT_GE(thrown_num.load(std::memory_order_relaxed), 1);
}

}  // namespace dbgroup::memory::test
