#include "test_harness.h"
#include <future>
#include "common/config.h"
#include "common/thread_pool.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>

TEST(SubmitAndExecute) {
    std::atomic<int> counter{0};
    {
        ThreadPool pool(2);
        pool.Submit([&]() { counter++; });
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_EQ(counter.load(), 1);
}

TEST(MultipleSubmits) {
    std::atomic<int> counter{0};
    {
        ThreadPool pool(4);
        for (int i = 0; i < 100; i++) {
            pool.Submit([&]() { counter++; });
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    ASSERT_EQ(counter.load(), 100);
}

TEST(StopWaitsForInFlightTask) {
    std::atomic<bool> executed{false};
    std::promise<void> pickedUp;
    auto inFlight = pickedUp.get_future();
    {
        ThreadPool pool(1);
        pool.Submit([&]() {
            // 任务被 worker 取到、即将长跑：从 set_value 起它就是 in-flight
            pickedUp.set_value();
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            executed = true;
        });
        // Stop 的契约（见 thread_pool.h 头注释）：join 等待 in-flight 任务完成，
        // 丢弃队列中未启动的任务。用 promise 等任务真正被 worker 取走
        //（in-flight）再 Stop，替代原来的 10ms sleep——慢机上 sleep 期间
        // 任务可能还没被取走，Stop 反而先置 stopped_ 把它丢弃（原竞态）。
        ASSERT_TRUE(inFlight.wait_for(std::chrono::seconds(2))
                    == std::future_status::ready);
        pool.Stop();
    }
    ASSERT_TRUE(executed.load());
}

TEST(StopDiscardsQueuedNotStartedTasks) {
    std::atomic<int> executed{0};
    std::promise<void> pickedUp;
    auto task1InFlight = pickedUp.get_future();
    {
        ThreadPool pool(1);
        // 任务1：长跑占住唯一的 worker（in-flight）
        pool.Submit([&]() {
            pickedUp.set_value();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        });
        // 任务2：排队等待（未启动）
        pool.Submit([&]() { executed.fetch_add(1); });
        // 等任务1真正被 worker 取走，任务2此时必然还在队列里（未启动）
        ASSERT_TRUE(task1InFlight.wait_for(std::chrono::seconds(2))
                    == std::future_status::ready);
        // Stop 先置 stopped_ 再 join：worker 完成任务1后看到 stopped_，
        // 丢弃任务2并退出
        pool.Stop();
    }
    ASSERT_EQ(executed.load(), 0);
}

TEST(SubmitAfterStop) {
    std::atomic<int> counter{0};
    auto pool = std::make_unique<ThreadPool>(1);
    pool->Stop();
    pool->Submit([&]() { counter++; });
    ASSERT_EQ(counter.load(), 0);
}

TEST(QueueSize) {
    ThreadPool pool(1);
    std::atomic<bool> block{true};
    // Submit a blocking task to occupy the worker
    pool.Submit([&]() {
        while (block.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    // Submit more tasks - they should queue up
    for (int i = 0; i < 5; i++) pool.Submit([&]() {});
    ASSERT_TRUE(pool.QueueSize() > 0);
    block = false;
}

TEST(ConfiguredReadConcurrencyIsApplied) {
    constexpr int kWriteThreads = 2;
    constexpr int kTotalThreads = 5;
    constexpr int kExpectedReadThreads = 3;
    constexpr int kTaskCount = 6;
    constexpr auto kWaitTimeout = std::chrono::seconds(2);

    Config cfg;
    cfg.numThreads = kWriteThreads;
    cfg.numTotalThreads = kTotalThreads;

    ThreadPool pool(cfg.NumReadThreads());
    std::mutex mutex;
    std::condition_variable cv;
    int started = 0;
    int active = 0;
    int maxActive = 0;
    int completed = 0;
    bool release = false;

    for (int i = 0; i < kTaskCount; ++i) {
        pool.Submit([&]() {
            std::unique_lock<std::mutex> lock(mutex);
            ++started;
            ++active;
            maxActive = std::max(maxActive, active);
            cv.notify_all();
            cv.wait(lock, [&]() { return release; });
            --active;
            ++completed;
            cv.notify_all();
        });
    }

    bool saturated = false;
    int startedAtLimit = 0;
    int maxActiveAtLimit = 0;
    size_t queuedAtLimit = 0;
    {
        std::unique_lock<std::mutex> lock(mutex);
        saturated = cv.wait_for(lock, kWaitTimeout, [&]() {
            return started == kExpectedReadThreads;
        });
        startedAtLimit = started;
        maxActiveAtLimit = maxActive;
        queuedAtLimit = pool.QueueSize();
        release = true;
    }
    cv.notify_all();

    bool drained = false;
    int finalMaxActive = 0;
    {
        std::unique_lock<std::mutex> lock(mutex);
        drained = cv.wait_for(lock, kWaitTimeout, [&]() {
            return completed == kTaskCount;
        });
        finalMaxActive = maxActive;
    }

    ASSERT_TRUE(saturated);
    ASSERT_TRUE(drained);
    ASSERT_EQ(startedAtLimit, kExpectedReadThreads);
    ASSERT_EQ(maxActiveAtLimit, kExpectedReadThreads);
    ASSERT_EQ(queuedAtLimit, static_cast<size_t>(kTaskCount - kExpectedReadThreads));
    ASSERT_EQ(finalMaxActive, kExpectedReadThreads);
}

// A bound on the pending queue turns an outrunning producer into a counted
// drop instead of unbounded memory growth.
TEST(QueueBoundDropsExcessAndCounts) {
    constexpr size_t kBound = 4;
    constexpr int kExtra = 16;
    ThreadPool pool(1, kBound);
    std::atomic<bool> block{true};
    pool.Submit([&]() {
        while (block.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    std::atomic<int> executed{0};
    for (int i = 0; i < kExtra; i++) pool.Submit([&]() { executed++; });

    ASSERT_EQ(pool.QueueSize(), kBound);
    ASSERT_EQ(pool.DroppedCount(), static_cast<uint64_t>(kExtra - kBound));

    block = false;
    for (int i = 0; i < 200 && pool.QueueSize() > 0; i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_EQ(pool.QueueSize(), static_cast<size_t>(0));
    ASSERT_EQ(executed.load(), static_cast<int>(kBound));
}

// Default construction stays unbounded: existing callers see no behavior change.
TEST(QueueBoundDefaultsToUnbounded) {
    ThreadPool pool(1);
    std::atomic<bool> block{true};
    pool.Submit([&]() {
        while (block.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    for (int i = 0; i < 200; i++) pool.Submit([&]() {});
    ASSERT_EQ(pool.QueueSize(), static_cast<size_t>(200));
    ASSERT_EQ(pool.DroppedCount(), static_cast<uint64_t>(0));
    block = false;
}

TEST(QueueBoundZeroIsUnbounded) {
    ThreadPool pool(1, 0);
    std::atomic<bool> block{true};
    pool.Submit([&]() {
        while (block.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    for (int i = 0; i < 50; i++) pool.Submit([&]() {});
    ASSERT_EQ(pool.QueueSize(), static_cast<size_t>(50));
    ASSERT_EQ(pool.DroppedCount(), static_cast<uint64_t>(0));
    block = false;
}

// A bound above the offered load must be invisible: nothing dropped, all run.
TEST(NoDropsBelowQueueBound) {
    constexpr int kTasks = 100;
    ThreadPool pool(2, 1024);
    std::atomic<int> executed{0};
    for (int i = 0; i < kTasks; i++) pool.Submit([&]() { executed++; });
    for (int i = 0; i < 200 && executed.load() < kTasks; i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_EQ(executed.load(), kTasks);
    ASSERT_EQ(pool.DroppedCount(), static_cast<uint64_t>(0));
    ASSERT_EQ(pool.QueueSize(), static_cast<size_t>(0));
}
TEST(StopAfterStopNowJoinsInflightTask) {
    ThreadPool pool(1);
    std::promise<void> started, release;
    auto released = release.get_future();
    std::atomic<bool> completed{false};
    pool.Submit([&started, &released, &completed]() {
        started.set_value();
        released.wait();
        completed = true;
    });
    started.get_future().wait();
    pool.StopNow();
    release.set_value();
    pool.Stop();
    ASSERT_TRUE(completed.load());
}
