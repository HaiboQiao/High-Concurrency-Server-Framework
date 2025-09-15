// include/Scheduler.h
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "timer.h"

class Fiber;
class Thread;

// \brief 协作式调度器，将 Fiber 和普通回调多路复用到少量内核线程上，支持工作窃取和定时任务。
class Scheduler {
public:
    using Task = std::function<void()>;

    explicit Scheduler(std::size_t thread_count = 1,
        const std::string& name = "Scheduler");
    ~Scheduler();
    Scheduler(const Scheduler&) = delete;
    Scheduler& operator=(const Scheduler&) = delete;

    /// 返回当前线程绑定的 Scheduler 实例
    static Scheduler* GetThis() noexcept;

    /// 启动所有工作线程
    void start();
    /// 停止调度器，唤醒并 join 所有线程
    void stop();
    /// 唤醒所有空闲线程
    void tickle();

    /// 投递一个 Fiber
    void schedule(const std::shared_ptr<Fiber>& fiber, int threadId = -1);
    /// 投递一个普通回调
    void schedule(Task cb, int threadId = -1);

    /// 当前空闲线程数
    std::size_t getIdleCount() const noexcept { return idle_count_.load(); }
    /// 当前活跃线程数
    std::size_t getActiveCount() const noexcept { return active_count_.load(); }
    /// 待执行任务总数
    std::size_t getPendingTaskCount() const;

    /// 调度器名称
    const std::string& getName() const noexcept { return name_; }
    /// 获取定时器管理器
    TimerManager* getTimerManager() const noexcept { return timer_mgr_.get(); }

    int getThreadIndex() const noexcept { return t_thread_index; }

private:
    void run();
    void idle();

    bool stopping() const noexcept { return stopping_.load(); }
    void setThis() noexcept { t_scheduler = this; }

    bool hasLocalTasks() const noexcept;
    bool hasAnyLocalTasks() const noexcept;

    struct TaskItem {
        std::shared_ptr<Fiber> fiber;
        Task                  callback;
        int                   threadId{ -1 };
        TaskItem() = default;
        TaskItem(std::shared_ptr<Fiber> f, int tid) noexcept
            : fiber(std::move(f)), threadId(tid) {
        }
        TaskItem(Task cbk, int tid) noexcept
            : callback(std::move(cbk)), threadId(tid) {
        }
    };

private:
    std::string                         name_;
    std::size_t                         thread_count_;
    std::atomic<bool>                   stopping_{ true };

    std::vector<std::shared_ptr<Thread>> threads_;
    std::vector<std::thread::id>        thread_ids_;
    std::atomic<std::size_t>            active_count_{ 0 };
    std::atomic<std::size_t>            idle_count_{ 0 };

    mutable std::mutex                  mutex_;    // 用于 cond_ 等待。并不保护
    std::condition_variable             cond_;

    // —— 工作窃取核心 —— 
    std::vector<std::deque<TaskItem>>                 local_queues_;    ///< 每线程本地队列
    mutable std::vector<std::unique_ptr<std::mutex>>  local_mutexes_;   ///< 本地队列对应锁

    std::unique_ptr<TimerManager>       timer_mgr_;

    static thread_local Scheduler* t_scheduler;      ///< 线程本地调度器指针
    static thread_local int t_thread_index;   ///< 线程在 local_queues_ 的索引
};
