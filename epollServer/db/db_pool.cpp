#include "db_pool.h"

void DbThreadPool::start() 
{
    stopping_ = false;
    for (size_t i = 0; i < threads_; ++i) {
        workers_.emplace_back([this] {
            run();
            });
    }
}

void DbThreadPool::stop() 
{
    {
        std::lock_guard<std::mutex> lk(mtx_);
        stopping_ = true;
    }
    cv_.notify_all();
    for (auto& t : workers_) if (t.joinable()) t.join();
    workers_.clear();
}

bool DbThreadPool::submit(Job j) 
{
    {
        std::unique_lock<std::mutex> lk(mtx_);
        if (stopping_) return false;
        if (queue_.size() >= maxQueue_) return false;
        queue_.push(std::move(j));
    }
    cv_.notify_one();
    return true;
}

void DbThreadPool::run() 
{
    while (true) {
        Job job;
        {
            std::unique_lock<std::mutex> lk(mtx_);
            cv_.wait(lk, [&] { return stopping_ || !queue_.empty(); });
            if (stopping_ && queue_.empty()) break;
            job = std::move(queue_.front());
            queue_.pop();
        }
        try { job(); }
        catch (...) { /* ¼ÇÂ¼ÈÕÖ¾ */ }
    }
}