#pragma once
#include <boost/optional.hpp>
#include <boost/none.hpp>
#include <type_traits>
#include <memory>
#include <chrono>
#include <atomic>
#include <mutex>

#include "fiber.h"
#include "scheduler.h"
#include "timer.h"
#include "db_pool.h"

// ---- 结果状态 ----
enum class CoDbStatus { Ok, Timeout, Rejected };

// ---- 通用结果：非 void 版本 ----
template <class T>
struct CoDbResult {
    CoDbStatus status;
    boost::optional<T> value; // Ok 时有值
    CoDbResult() : status(CoDbStatus::Ok) {}
};

// ---- 结果：void 特化 ----
template <>
struct CoDbResult<void> {
    CoDbStatus status;
    CoDbResult() : status(CoDbStatus::Ok) {}
};

// ---- 共享状态：非 void 版本 ----
template <class R>
struct CoDbShared {
    boost::optional<R> value;
    std::atomic<bool> done{ false };
    std::atomic<bool> timedout{ false };
};

// ---- 共享状态：void 特化 ----
template <>
struct CoDbShared<void> {
    std::atomic<bool> done{ false };
    std::atomic<bool> timedout{ false };
};

// ---- 操作辅助：非 void 版本 ----
template <class R>
struct CoDbOps {
    template <class Fn>
    static void call_and_store(Fn& fn, const std::shared_ptr<CoDbShared<R> >& st) {
        st->value = fn();
    }
    static void move_value(CoDbResult<R>& out, const std::shared_ptr<CoDbShared<R> >& st) {
        out.value = st->value;
    }
};

// ---- 操作辅助：void 特化 ----
template <>
struct CoDbOps<void> {
    template <class Fn>
    static void call_and_store(Fn& fn, const std::shared_ptr<CoDbShared<void> >& /*st*/) {
        fn();
    }
    static void move_value(CoDbResult<void>& /*out*/, const std::shared_ptr<CoDbShared<void> >& /*st*/) {}
};

// ！！！注意：这里我们要求调用时显式指定模板返回类型 <R>
// 例如： co_db_call<bool>(dbPool, sched, task, std::chrono::milliseconds(300));
template <class R, class F>
CoDbResult<R> co_db_call(DbThreadPool& db,
    Scheduler* sched,
    F fn,
    std::chrono::milliseconds timeout = std::chrono::milliseconds(300)) {
    // 如果不在 Fiber 中，直接同步执行（兼容路径）
    Fiber::ptr self = Fiber::GetThis();
    if (!self || self->getState() != Fiber::RUNNING) {
        CoDbResult<R> ret;
        try {
            CoDbOps<R>::call_and_store(fn, std::shared_ptr<CoDbShared<R> >()); // st 可为 null
        }
        catch (...) {
            ret.status = CoDbStatus::Rejected;
            return ret;
        }
        // 非 void 时把值再取出来一次（这一步对 void 会是空操作）
        CoDbOps<R>::move_value(ret, std::shared_ptr<CoDbShared<R> >());
        return ret;
    }

    // 创建共享状态
    std::shared_ptr<CoDbShared<R> > st(new CoDbShared<R>());

    // 记录当前业务线程索引（回投保持亲和）
    const int workerIdx = sched ? sched->getThreadIndex() : 0;

    // DB 完成后恢复本 Fiber 的动作
    auto resume_me = [sched, self, workerIdx, st]() {
        if (!sched) return;
        if (st->timedout.load(std::memory_order_relaxed)) return;
        sched->schedule(self, workerIdx);
        };

    // 提交到 DB 线程池（有界）
    bool accepted = db.submit([st, fn, resume_me]() mutable {
        try {
            CoDbOps<R>::call_and_store(fn, st);
        }
        catch (...) {
            // 失败保持 value 为空
        }
        st->done.store(true, std::memory_order_release);
        resume_me();
        });

    if (!accepted) {
        CoDbResult<R> ret;
        ret.status = CoDbStatus::Rejected;
        return ret;
    }

    // 超时器：到时也回投本 Fiber
    TimerManager* tm = sched ? sched->getTimerManager() : NULL; // scheduler.h 里已提供接口
    TimerManager::TimerId tid = 0;
    if (tm && timeout.count() > 0) {
        tid = tm->addTimer(TimerManager::Clock::now() + timeout, [sched, self, workerIdx, st]() {
            if (st->done.load(std::memory_order_acquire)) return;
            st->timedout.store(true, std::memory_order_release);
            if (sched) sched->schedule(self, workerIdx);
            });
    }

    // 挂起当前 Fiber：等待 DB 或超时器唤醒
    self->yield();

    // 恢复后清理超时器
    if (tm && tid) tm->cancelTimer(tid);

    // 组合返回值
    CoDbResult<R> ret;
    if (st->timedout.load(std::memory_order_relaxed) && !st->done.load(std::memory_order_relaxed)) {
        ret.status = CoDbStatus::Timeout;
        return ret;
    }
    ret.status = CoDbStatus::Ok;
    CoDbOps<R>::move_value(ret, st);
    return ret;
}
