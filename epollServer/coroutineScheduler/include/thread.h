#pragma once

#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <string>

/// Simple counting semaphore for thread startup synchronization
class Semaphore {
public:
    explicit Semaphore(int count = 0) : count_(count) {}
    void wait() {
        std::unique_lock<std::mutex> lock(mtx_);
        cv_.wait(lock, [&]() { return count_ > 0; });
        --count_;
    }
    void signal() {
        std::lock_guard<std::mutex> lock(mtx_);
        ++count_;
        cv_.notify_one();
    }
private:
    std::mutex              mtx_;
    std::condition_variable cv_;
    int                     count_;
};

// 命名线程并允许检索当前 Thread 实例的线程包装器
class Thread {
public:
    using ThreadFunc = std::function<void()>;  // 封装了一个入口函数类型

    // 构造并启动线程，等待 entry 开始
    explicit Thread(ThreadFunc cb, const std::string& name = "UNKNOWN");
    ~Thread();

    Thread(const Thread&) = delete;
    Thread& operator=(const Thread&) = delete;

    /// Join 底层的 std::thread
    void join();
    bool joinable() const noexcept;

	/// 获得当前线程的 ID 和名称
    std::thread::id getId() const noexcept { return m_id; }
    const std::string& getName() const noexcept { return m_name; }

    /// 访问此线程中的当前线程（如果有）
    static Thread* GetThis();
    static const std::string& GetName();
    static int GetThreadId();
    static void SetName(const std::string& name);

private:
    void run();

    ThreadFunc          m_cb;
    std::thread         m_thread;   // 当前线程的实体
    std::thread::id     m_id;
    std::string         m_name;
    Semaphore           m_semaphore;

    static thread_local Thread* t_thread;
    static thread_local std::string    t_name;
};