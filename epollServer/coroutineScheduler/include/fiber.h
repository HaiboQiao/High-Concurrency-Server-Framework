#pragma once

#include <functional>
#include <memory>
#include <atomic>
#include <boost/context/continuation.hpp>
#include <mutex>


/*
* 基于 Boost.Context 的用户空间协程 (Fiber) 实现。
*   支持创建、恢复、返回和重置协程上下文。
*/
class Fiber : public std::enable_shared_from_this<Fiber> {
public:
    using ptr = std::shared_ptr<Fiber>;
    using Func = std::function<void()>;

    /// Fiber 状态
    enum State {
        INIT,    // 已创建,尚未规划
        READY,   // 已准备
        RUNNING, // 运行中
        TERM,    // 正常结束
        EXCEPT   // 异常终止
    };

    // 创建具有给定回调和可选堆栈大小的子 Fiber
    explicit Fiber(Func cb, std::size_t stackSize = 128 * 1024);

    // 析构函数
    ~Fiber();

    // 重置已终止的 Fiber 以运行新的回调
    void reset(Func cb);

    // 恢复执行此 Fiber
    void resume();

    // 将执行权交还给调用方/主 Fiber
    void yield();

    // 获取此线程当前运行的Fiber(主Fiber自动创建)
    static ptr GetThis();

    // 返回当前正在运行的 Fiber 的 id,如果没有返回则返回 (uint64_t)-1
    static uint64_t GetFiberId();

	/// 获得 Fiber 的状态和id
    State      getState() const noexcept { return m_state; }
    uint64_t   getId()    const noexcept { return m_id; }

private:
    // 执行回调函数
    static void MainFunc();

	// 设置当前运行的 Fiber
    static void SetThis(Fiber* fiber);

private:
    uint64_t                      m_id;        // Unique Fiber id
    State                         m_state;     // 当前状态
	Func                          m_cb;        // 用户回调函数
    boost::context::continuation  m_ctx;       // Boost.Context continuation 上下文

    static thread_local Fiber* t_current;      // 当前 Fiber 指针
    static thread_local ptr   t_mainFiber;     // 主协程的共享指针

    static std::atomic<uint64_t> s_fiberCount; // 总协程数量
	static std::atomic<uint64_t> s_fiberIdGen; // 全局 id 生成器，自增

public:
    // Mutex 可用于 Fiber 内的用户同步
    std::mutex mutex;
};