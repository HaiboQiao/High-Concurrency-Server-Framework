// db_pool.h
#pragma once
#include <functional>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <atomic>

class DbThreadPool {
public:
    using Job = std::function<void()>;

    explicit DbThreadPool(size_t threads = 16, size_t maxQueue = 2048)
        : maxQueue_(maxQueue), stopping_(false) {
        threads_ = threads ? threads : 1;
    }

    ~DbThreadPool() { stop(); }

    // 启动线程池：创建并启动指定数量的工作线程
    void start();
    // 停止线程池：阻塞等待所有工作线程退出
    void stop();

    // 有界提交：满则返回 false（调用方可降级/报错）
    bool submit(Job j);

private:
    // 工作线程主循环：等待任务 → 取出执行 → 继续等待
    void run();

private:
    // 配置参数
    size_t threads_{};               // 工作线程数量
    size_t maxQueue_{};              // 任务队列最大容量（有界）

    // 线程与任务队列
    std::vector<std::thread> workers_; // 工作线程集合
    std::queue<Job> queue_;            // 任务队列（FIFO）

    // 同步原语
    std::mutex mtx_;                   // 保护队列与状态
    std::condition_variable cv_;       // 用于任务可用/停止的通知

    // 状态标志
    std::atomic<bool> stopping_;       // 是否处于停止流程
};
