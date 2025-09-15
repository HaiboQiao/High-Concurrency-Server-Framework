#include "thread.h"
#include <iostream>

// 线程局部 主要是用于保存当前线程的实例指针和名称
// 因为线程类不能保存自己的指针。通过线程局部变量与类绑定而不是具体某个对象
thread_local Thread* Thread::t_thread = nullptr;
thread_local std::string  Thread::t_name = "UNKNOWN";

Thread::Thread(ThreadFunc cb, const std::string& name)
    : m_cb(std::move(cb))
    , m_name(name.empty() ? "UNKNOWN" : name)
    , m_semaphore(0) {
    m_thread = std::thread(&Thread::run, this);
    // 等待线程初始化
    m_semaphore.wait();
}

Thread::~Thread() {
    if (m_thread.joinable()) {
        m_thread.detach();
    }
}

void Thread::join() {
    if (m_thread.joinable()) {
        m_thread.join();
    }
}

bool Thread::joinable() const noexcept {
    return m_thread.joinable();
}

// 静态成员函数
Thread* Thread::GetThis() {
    return t_thread;
}

const std::string& Thread::GetName() {
    return t_name;
}

int Thread::GetThreadId() {
    auto id = t_thread ? t_thread->getId() : std::this_thread::get_id();
    return static_cast<int>(std::hash<std::thread::id>()(id));
}

void Thread::SetName(const std::string& name) {
    if (!name.empty()) {
        t_name = name;
        if (t_thread) t_thread->m_name = name;
    }
}
///////////////////////////////////////////////

void Thread::run() {
    // 将此 Thread 实例绑定到 thread-local
    t_thread = this;
    t_name = m_name;
    m_id = std::this_thread::get_id();

    // 通知构造函数线程设置已完成
    m_semaphore.signal();

    try {
        if (m_cb) m_cb();
    }
    catch (const std::exception& ex) {
        std::cerr << "[Thread] Exception in thread '" << m_name
            << "': " << ex.what() << std::endl;
    }
    catch (...) {
        std::cerr << "[Thread] Unknown exception in thread '"
            << m_name << "'." << std::endl;
    }
}
