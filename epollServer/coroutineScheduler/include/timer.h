#pragma once

#include <chrono>
#include <functional>
#include <set>
#include <mutex>
#include <vector>
#include <cstdint>
#include <atomic>

class Scheduler;

/// \brief 定时器管理器，将到期的回调分派到指定 Scheduler 执行。
/// \details
///  - 支持一次性定时器与周期性定时器；\n
///  - 按到期时间有序存储，提供获取下一个超时间隔和收集所有已到期回调的接口；\n
///  - 线程安全，可在多线程环境下添加/取消定时器；\n
///  - 由 Scheduler 驱动：在其事件循环或空闲回调中调用 getNextTimeout()/collectExpiredCallbacks()。
class TimerManager {
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;
    using TimerCallback = std::function<void()>;
    using TimerId = uint64_t;

    /// \brief 构造一个 TimerManager，并绑定到某个 Scheduler。
    /// \param scheduler 负责执行定时回调的调度器
    explicit TimerManager(Scheduler* scheduler);

    ~TimerManager();

    TimerManager(const TimerManager&) = delete;
    TimerManager& operator=(const TimerManager&) = delete;

    /// \brief 添加一次性定时器
    /// \param when  回调触发的时刻点
    /// \param cb    到期时执行的回调
    /// \return      定时器 ID，可用于取消
    TimerId addTimer(const TimePoint& when, TimerCallback cb);

    /// \brief 添加周期性定时器
    /// \param interval  周期时长（每隔 interval 触发一次）
    /// \param cb        到期时执行的回调
    /// \return          定时器 ID，可用于取消
    TimerId addRecurringTimer(const Duration& interval, TimerCallback cb);

    /// \brief 取消一个定时器
    /// \param id  定时器 ID
    /// \return    成功取消返回 true；否则返回 false
    bool cancelTimer(TimerId id);

    /// \brief 获取距离下一个定时器到期的时长
    /// \return 下次到期的时间间隔；若已过期则返回 Duration::zero()；若无定时器则返回 Duration::max()
    Duration getNextTimeout() const;

    /// \brief 收集所有已到期的回调，并自动为周期性定时器重新安排下一次到期
    /// \param out  输出参数：待执行的所有到期回调
    void collectExpiredCallbacks(std::vector<TimerCallback>& out);

private:
    struct Timer {
        TimePoint     expire;    ///< 下次到期时刻
        Duration      interval;  ///< 周期间隔（一次性定时器为 zero()）
        TimerCallback cb;        ///< 到期时执行的回调
        TimerId       id;        ///< 唯一标识
        bool          recurring; ///< 是否为周期性

        bool operator<(Timer const& o) const noexcept {
            return expire < o.expire
                || (expire == o.expire && id < o.id);
        }
    };

    Scheduler* scheduler_;  ///< 所属调度器，用于在需要时直接调度回调
    mutable std::mutex          mutex_;      ///< 保护 timers_ 和 nextId_
    std::set<Timer>             timers_;     ///< 按到期时间排序的定时器集合
    std::atomic<TimerId>        nextId_{ 1 };  ///< 下一个定时器 ID
};