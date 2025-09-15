#include <algorithm>  // std::max
#include <cassert>

#include "scheduler.h"
#include "thread.h"
#include "fiber.h"
#include "timer.h"

thread_local Scheduler* Scheduler::t_scheduler = nullptr;
thread_local int        Scheduler::t_thread_index = 0;
/*
* thread_local 解释：每个线程都有自己独立的 thread_local 变量
*/

Scheduler::Scheduler(std::size_t thread_count, const std::string& name)
    : name_(name)
    , thread_count_(std::max<std::size_t>(1, thread_count))
    , timer_mgr_(std::make_unique<TimerManager>(this))
{
    local_queues_.resize(thread_count_);
    // 初始化每个本地 mutex
    local_mutexes_.reserve(thread_count_);
    for (std::size_t i = 0; i < thread_count_; ++i) {
        local_mutexes_.emplace_back(std::make_unique<std::mutex>());
    }
}

Scheduler::~Scheduler() {
    if (!stopping_) {
        stop();
    }
}

Scheduler* Scheduler::GetThis() noexcept {
    return t_scheduler;
}

void Scheduler::start() {
    bool exp = true;
    if (!stopping_.compare_exchange_strong(exp, false,
        std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return;
    }
    threads_.reserve(thread_count_);
    thread_ids_.reserve(thread_count_);
    for (std::size_t i = 0; i < thread_count_; ++i) {
        auto thr = std::make_shared<Thread>(
            [this, i]() {
                // 1) 每条线程启动后首先设置它自己的索引
				// 在该线程范围内可以初始化 thread_local 变量
                t_thread_index = static_cast<int>(i);
                // 2) 将当前 Thread 对象存入线程局部，这样 Scheduler::run() 可以通过 getThis() 拿到 Scheduler
                setThis();
                // 3) 调用 Scheduler 的主循环，开始执行任务调度
                this->run();
            },
            name_ + "-" + std::to_string(i)
        );
        threads_.push_back(thr);
        thread_ids_.push_back(thr->getId());
    }
}

void Scheduler::stop() {
    stopping_.store(true, std::memory_order_release);
    cond_.notify_all();
    for (auto& thr : threads_) {
        thr->join();
    }
    threads_.clear();
    thread_ids_.clear();
}

void Scheduler::tickle() {
    cond_.notify_all();
}

void Scheduler::schedule(const std::shared_ptr<Fiber>& fiber, int threadId) {
    int idx = (threadId >= 0 && threadId < (int)thread_count_)
        ? threadId : t_thread_index;
    bool need = false;
    {
        std::lock_guard<std::mutex> lk(*local_mutexes_[idx]);
        need = local_queues_[idx].empty();
        local_queues_[idx].emplace_back(fiber, idx);
    }
    if (need) tickle();
}

void Scheduler::schedule(Task cb, int threadId) {
    int idx = (threadId >= 0 && threadId < (int)thread_count_)
        ? threadId : t_thread_index;
    bool need = false;
    {
        std::lock_guard<std::mutex> lk(*local_mutexes_[idx]);
        need = local_queues_[idx].empty();
        local_queues_[idx].emplace_back(std::move(cb), idx);
    }
    if (need) tickle();
}

std::size_t Scheduler::getPendingTaskCount() const {
    std::size_t cnt = 0;
    for (std::size_t i = 0; i < thread_count_; ++i) {
        std::lock_guard<std::mutex> lk(*local_mutexes_[i]);
        cnt += local_queues_[i].size();
    }
    return cnt;
}

bool Scheduler::hasLocalTasks() const noexcept {
    std::lock_guard<std::mutex> lk(*local_mutexes_[t_thread_index]);
    return !local_queues_[t_thread_index].empty();
}

bool Scheduler::hasAnyLocalTasks() const noexcept {
    for (std::size_t i = 0; i < thread_count_; ++i) {
        std::lock_guard<std::mutex> lk(*local_mutexes_[i]);
        if (!local_queues_[i].empty()) return true;
    }
    return false;
}

void Scheduler::run() {
    while (true) {
        TaskItem task;

        // 1) 本地队列头
        {
            std::lock_guard<std::mutex> lk(*local_mutexes_[t_thread_index]);
            auto& dq = local_queues_[t_thread_index];
            if (!dq.empty()) {
                task = std::move(dq.front());
                dq.pop_front();
            }
        }

        // 2) 窃取他人队尾
        if (!task.fiber && !task.callback) {
            for (std::size_t i = 1; i < thread_count_; ++i) {
                int vic = (t_thread_index + i) % thread_count_;
                std::lock_guard<std::mutex> lk(*local_mutexes_[vic]);
                auto& dq = local_queues_[vic];
                if (!dq.empty()) {
                    task = std::move(dq.back());
                    dq.pop_back();
                    break;
                }
            }
        }

        // 3) 定时 & 阻塞
        if (!task.fiber && !task.callback) {
            std::vector<TimerManager::TimerCallback> expired;
            {
                std::unique_lock<std::mutex> ul(mutex_);
                idle_count_.fetch_add(1, std::memory_order_relaxed);    // 标记自己成为空闲线程

                // 1. 询问下一个定时器还要等多久
                auto tout = timer_mgr_->getNextTimeout();
                // 没有任何定时器，且也没发现本地任务，直接无限期等待
                if (tout == TimerManager::Duration::max()) {
                    cond_.wait(ul, [this] { return stopping() || hasAnyLocalTasks(); });
                }
                else if (tout == TimerManager::Duration::zero()) {
                    // 定时器已经到期，不阻塞，马上进入后面处理 expired
                }
                else {
                    // 等待 tout 时长，或者被唤醒（新任务到来/停止信号），二者先到者唤醒
                    cond_.wait_for(ul, tout, [this] { return stopping() || hasAnyLocalTasks(); });
                }

                // 释放空闲标记
                idle_count_.fetch_sub(1, std::memory_order_relaxed);
                // 收集所有已到期的定时器回调
                timer_mgr_->collectExpiredCallbacks(expired);
            }
            // 执行（或重新调度）所有这些到期回调
            for (auto& cb : expired) {
                schedule(std::move(cb), -1);
            }
            // 否则继续 loop 从头再试图取任务／窃取／再阻塞
            if (stopping() && !hasAnyLocalTasks()) break;
            continue;
        }

        // 4) 执行任务
        active_count_.fetch_add(1, std::memory_order_relaxed);
        if (task.fiber)        task.fiber->resume();
        else if (task.callback) task.callback();
        active_count_.fetch_sub(1, std::memory_order_relaxed);

        // 5) 停止检测
        if (stopping() && !hasAnyLocalTasks()) break;
    }
}

void Scheduler::idle() {
    std::this_thread::yield();
}