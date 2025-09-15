#include "timer.h"
#include "scheduler.h"

#include <cassert>

TimerManager::TimerManager(Scheduler* scheduler)
    : scheduler_(scheduler) {
    assert(scheduler_);
}

TimerManager::~TimerManager() {
    // 清理所有定时器
    std::lock_guard<std::mutex> lock(mutex_);
    timers_.clear();
}

TimerManager::TimerId TimerManager::addTimer(const TimePoint& when, TimerCallback cb) {
    TimerId id = nextId_.fetch_add(1, std::memory_order_relaxed);
    Timer timer;
    timer.expire = when;
    timer.interval = Duration::zero();
    timer.cb = std::move(cb);
    timer.id = id;
    timer.recurring = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        timers_.insert(timer);
    }
    return id;
}

TimerManager::TimerId TimerManager::addRecurringTimer(const Duration& interval, TimerCallback cb) {
    assert(interval > Duration::zero());
    auto now = Clock::now();
    TimerId id = nextId_.fetch_add(1, std::memory_order_relaxed);

    Timer timer;
    timer.expire = now + interval;
    timer.interval = interval;
    timer.cb = std::move(cb);
    timer.id = id;
    timer.recurring = true;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        timers_.insert(timer);
    }
    return id;
}

bool TimerManager::cancelTimer(TimerId id) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = timers_.begin(); it != timers_.end(); ++it) {
        if (it->id == id) {
            timers_.erase(it);
            return true;
        }
    }
    return false;
}

TimerManager::Duration TimerManager::getNextTimeout() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (timers_.empty()) {
        return Duration::max();
    }
    auto nextExpire = timers_.begin()->expire;
    auto now = Clock::now();
    if (nextExpire <= now) {
        return Duration::zero();
    }
    return nextExpire - now;
}

void TimerManager::collectExpiredCallbacks(std::vector<TimerCallback>& out) {
    auto now = Clock::now();
    std::vector<Timer> readd;  // 用于存放周期性定时器的下一次触发

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = timers_.begin();
        while (it != timers_.end() && it->expire <= now) {
            // 到期：收集回调
            out.emplace_back(it->cb);
            if (it->recurring) {
                // 重新安排下一次到期
                Timer t = *it;
                t.expire = now + t.interval;
                readd.emplace_back(std::move(t));
            }
            // 从集合中移除当前定时器
            it = timers_.erase(it);
        }
        // 将周期性定时器重新插入
        for (auto& t : readd) {
            timers_.insert(std::move(t));
        }
    }
}