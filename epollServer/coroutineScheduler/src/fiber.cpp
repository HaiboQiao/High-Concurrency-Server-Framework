#include "fiber.h"
#include <cassert>
#include <iostream>

thread_local Fiber* Fiber::t_current = nullptr;
thread_local Fiber::ptr  Fiber::t_mainFiber = nullptr;
std::atomic<uint64_t>    Fiber::s_fiberCount{ 0 };
std::atomic<uint64_t>    Fiber::s_fiberIdGen{ 1 }; // IDs 开始于 1

Fiber::Fiber(Func cb, std::size_t stackSize)
    : m_id(s_fiberIdGen.fetch_add(1, std::memory_order_relaxed))
    , m_state(READY)
    , m_cb(std::move(cb))
{
    ++s_fiberCount;
}

Fiber::~Fiber() {
    --s_fiberCount;
}

// 通过 Fiber::GetThis() 创建主协程
Fiber::ptr Fiber::GetThis() {
    if (t_current) {
        return t_current->shared_from_this();
    }
    if (!t_mainFiber) {
        // 如果主协程指针为空，创建代表线程上下文的主 Fiber
        struct Enabler : public Fiber {
            Enabler() : Fiber([]() {}) { m_state = RUNNING; }
        };
        t_mainFiber = std::make_shared<Enabler>();
        t_current = t_mainFiber.get();
    }
    return t_mainFiber;
}

uint64_t Fiber::GetFiberId() {
    return t_current ? t_current->getId() : static_cast<uint64_t>(-1);
}

void Fiber::SetThis(Fiber* fiber) {
    t_current = fiber;
}

void Fiber::resume() {
    assert(m_state == READY || m_state == INIT);
    SetThis(this);
	if (!m_ctx) {   // 判断是否第一次调用 resume
		auto self = shared_from_this(); // 保证 this 在协程运行时不会被销毁
        m_ctx = boost::context::callcc(
            [this, self](boost::context::continuation&& caller) {
				// caller 是主协程的上下文，将其保存到 m_ctx 中，以便切回
                this->m_ctx = std::move(caller);
                this->m_state = RUNNING;
                try {
                    MainFunc();
                    this->m_state = TERM;
                }
                catch (...) {
                    this->m_state = EXCEPT;
                    std::cerr << "[Fiber] Exception in fiber " << m_id << std::endl;
                }
                // 返回这个主协程的上下文，用于存储当前协程运行到哪里
                return std::move(this->m_ctx);
            }
			// 子协程上下文 = return（主协程上下文），只有执行完才到return
            // 没有执行完，则在 yield 中用=赋值
        );
    }
    else {
        m_state = RUNNING;
		m_ctx = m_ctx.resume(); // 当前协程的上下文其实就是在主协程中的上下文的某个位置
    }
}

void Fiber::yield() {
    assert(m_state == RUNNING);
    m_state = READY;
	m_ctx = m_ctx.resume(); 
    // 因为没有执行完，则直接将主协程上下文更新到子协程上下文
    // 然后 resum 时，代码运行到 else 中继续执行 lamda 中的工作
	// 如果 lamda 中的工作执行完毕后，通过 return 将主协程上下文给到子协程上下文
}

void Fiber::reset(Func cb) {
    assert(m_state == TERM || m_state == EXCEPT);
    m_cb = std::move(cb);
    m_state = READY;
    m_ctx = boost::context::continuation();
}

void Fiber::MainFunc() {
    // 调用用户回调
    Fiber* cur = t_current;
    assert(cur && "当前没有 Fiber");
    cur->m_cb();
}
