#ifndef THREADPOOL_H
#define THREADPOOL_H

#include <list>
#include <vector>
#include <pthread.h>
#include <atomic>   //c++11里的原子操作
#include <functional> 
#include "cMemory.h"

class epollServer;

class ThreadPool {
public:
	using ExecFn = std::function<void(char*)>;   // 任务处理

	explicit ThreadPool(int threadCount);	// 显式构造函数
	~ThreadPool();							// 析构函数

	// 禁用拷贝和移动
	ThreadPool(const ThreadPool&) = delete;
	ThreadPool& operator=(const ThreadPool&) = delete;

	// 关闭线程池
	void shutdown();

	// 提交任务
	void submitMsgRecvQueue(char* buf);

	// 注入执行业务/清理函数（必须在创建后调用一次）
	void setExecutor(ExecFn exec);

	// 唤醒线程执行任务
	void call();

	// 获取任务队列大小
	int getRecvMsgQueueCount() { return m_recvMsgQueueCount; }

private:
	static void* ThreadFunc(void* arg);
	// 为什么声明为静态成员函数？因为pthread_create 的入口函数需要的是一个void *(*)(void *)
	// 而类中的成员函数隐含有一个this指针属于哪个对象。而pthread_create无法自动传递this指针
	// 故声明为静态成员函数后，没有this指针，且跟普通函数一样
	void clearMsgRecvQueue();


private:
	// 线程控制单元，代表一个线程
	struct ThreadItem {
		pthread_t _Handle;        // 线程句柄，代表这个线程对象在操作系统中的唯一标识
		ThreadPool* _pThis;       // 指向所属的线程池对象，方便线程回调时访问或操作线程池的成员和资源
		bool ifrunning;           // 线程当前是否在运行任务，线程池管理和调度时，可以统计活跃线程数、检测是否有线程卡死、负载均衡等；线程池销毁时判断是否安全关闭。

		// 构造函数
		ThreadItem(ThreadPool* pthis) : _pThis(pthis), ifrunning(false) {}
		// 析构函数
		~ThreadItem() {};
	};

private:
	epollServer* m_server;						// 使用这个服务器对象中的 threadRecvProcFunc 来用线程处理真实业务工作

	pthread_mutex_t m_pthreadMutex;				// 互斥锁
	pthread_cond_t m_pthreadCond;				// 条件变量

	int m_threadNum;							// 线程池中的线程数量
	std::atomic<int> m_runningThreadNum;		// 正在运行的线程数（原子操作保证多线程下安全统计）
	std::vector<ThreadItem*> m_threadVector;	// 线程池中所有线程的指针数组

	std::list<char*> m_msgRecvQueue;			// 任务队列，任务队列中都是指向任务的指针，所以需要手动释放
	int m_recvMsgQueueCount;					// 接收队列中消息数

	time_t m_lastEmgTime;						// 唤醒线程的等待时间，用于判断线程是否都处于工作状态导致任务无法得到处理

	bool m_shutdown;							// 线程池关闭标记

	ExecFn    m_execFn;
};

#endif