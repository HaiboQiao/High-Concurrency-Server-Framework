#include "threadpool.h"
//#include <stdarg.h>
#include <stdio.h>
#include <unistd.h>
#include "threadpool.h"
#include "epollServer.h"


ThreadPool::ThreadPool(int threadCount) : m_threadNum(threadCount), m_shutdown(false)
{
	pthread_mutex_init(&m_pthreadMutex, nullptr);
	pthread_cond_init(&m_pthreadCond, nullptr);

	m_threadVector.reserve(threadCount);	// 预留空间，避免多次内存分配

	// 开始创建线程
	ThreadItem* threadPtr;
	for (int i = 0; i < m_threadNum; ++i)
	{
		// 创建一个线程结构体，并将该线程池标记给这个线程（这个过程只是创建一个能够管理线程的线程对象，并不是真的线程）
		m_threadVector.push_back(threadPtr = new ThreadItem(this));
		
		// 下面才是真正创建一个线程，然后将这个线程句柄返回给这个线程指针中的线程句柄
		if (pthread_create(&threadPtr->_Handle, NULL, ThreadFunc, threadPtr))
		{
			printf("线程%d创建失败。\n", i);
			// 创建失败，可根据需求抛出异常或记录日志
			delete threadPtr;  // 释放内存
			continue;
		}
	}

	// 检查是否所有线程都启动了，如果还没启动，则睡眠100毫秒让出cpu后再次循环检查
	std::vector<ThreadItem*>::iterator iter;
	while (true) {
		bool all_running = true;
		for (iter = m_threadVector.begin(); iter != m_threadVector.end(); iter++) {
			if ((*iter)->ifrunning == false) {
				all_running = false;
				break;
			}
		}
		if (all_running) break;
		usleep(100 * 1000);
	}
}


ThreadPool::~ThreadPool()
{
	shutdown();  // 调用shutdown函数，确保线程池中线程全部销毁并回收资源
	// 摧毁锁和条件变量
	pthread_mutex_destroy(&m_pthreadMutex);
	pthread_cond_destroy(&m_pthreadCond);
	clearMsgRecvQueue();
}

void ThreadPool::shutdown()
{
	// 先判断是否已经调用过
	if (m_shutdown) return;
	m_shutdown = true;

	// 唤醒所有等待中的线程
	if (pthread_cond_broadcast(&m_pthreadCond)) {
		printf("CThreadPool::StopAll()中pthread_cond_broadcast()失败！");
	}

	// 阻塞主线程，等待指定线程结束并回收资源
	std::vector<ThreadItem*>::iterator iter;
	for (iter = m_threadVector.begin(); iter != m_threadVector.end(); ++iter) {
		printf("线程 %d 回收成功！\n", (*iter)->_Handle);
		pthread_join((*iter)->_Handle, NULL);
	}

	// 释放线程控制单元
	for (iter = m_threadVector.begin(); iter != m_threadVector.end(); ++iter) {
		if (*iter) {
			delete* iter;
		}
	}
	m_threadVector.clear();

	printf("CThreadPool::StopAll()成功返回，线程池中线程全部正常结束!\n");
	return;
}

void ThreadPool::submitMsgRecvQueue(char* buf)
{
	if (pthread_mutex_lock(&m_pthreadMutex)) {
		printf("CThreadPool::inMsgRecvQueueAndSignal()pthread_mutex_lock()失败!");
	}

	m_msgRecvQueue.push_back(buf);		// 存入信息任务
	++m_recvMsgQueueCount;

	if (pthread_mutex_unlock(&m_pthreadMutex)) {
		printf("CThreadPool::inMsgRecvQueueAndSignal()pthread_mutex_unlock()失败!");
	}

	// 任务提交完成，唤醒线程
	call();
	return;
}

void ThreadPool::setExecutor(ExecFn exec)
{
	m_execFn = std::move(exec);
}

// 唤醒至少一个线程
void ThreadPool::call()
{
	if (pthread_cond_signal(&m_pthreadCond)) {
		printf("CThreadPool::call()中pthread_cond_signal()失败！");
	}
	if (m_threadNum == m_runningThreadNum) {
		time_t currentTime = time(NULL);
		if (currentTime - m_lastEmgTime > 10) {
			m_lastEmgTime = currentTime;
			printf("CThreadPool::Call()中发现线程池中当前空闲线程数量为0，要考虑扩容线程池了!\n");
		}
	}
	return;
}

// 这个函数，用于让线程能够重复到队列中取任务
void* ThreadPool::ThreadFunc(void* arg)
{
	// 这个静态成员函数访问类内数据，可通过void* threadData访问，并将其转为ThreadItem*
	ThreadItem* threadPtr = static_cast<ThreadItem*>(arg);
	ThreadPool* ThreadPoolPtr = threadPtr->_pThis;

	// 创建一个内存管理器
	cMemory* p_memory = cMemory::getInstance();

	while (true) {
		if (pthread_mutex_lock(&ThreadPoolPtr->m_pthreadMutex)) {
			printf("ThreadPool::ThreadFunc()中pthread_mutex_lock()失败！\n");
		}

		// 整个线程池程序刚初始化的时候，所有线程必然是阻塞在这里的。因为任务队列中是空的
		while (ThreadPoolPtr->m_msgRecvQueue.size() == 0 && ThreadPoolPtr->m_shutdown == false) {
			if (threadPtr->ifrunning == false) {
				threadPtr->ifrunning = true;
			}
			pthread_cond_wait(&ThreadPoolPtr->m_pthreadCond, &ThreadPoolPtr->m_pthreadMutex);
		}
		printf("线程 %d 开始工作！\n", threadPtr->_Handle);

		// 线程开始工作后，一种是处理工作，另一种是因为线程池关闭而进行退出工作
		if (ThreadPoolPtr->m_shutdown) {
			pthread_mutex_unlock(&ThreadPoolPtr->m_pthreadMutex);
			break;
		}

		// 从任务队列取任务
		char* jobbuf = ThreadPoolPtr->m_msgRecvQueue.front();	// 取出第一个元素，但不检查元素存在与否
		ThreadPoolPtr->m_msgRecvQueue.pop_front();				// 移除第一个元素
		--ThreadPoolPtr->m_recvMsgQueueCount;					// 队列中数量-1
		++ThreadPoolPtr->m_runningThreadNum;					// 正在工作线程+1

		if (pthread_mutex_unlock(&ThreadPoolPtr->m_pthreadMutex)) {
			printf("CThreadPool::ThreadFunc()中pthread_mutex_unlock()失败！\n");
		}
		
		// 线程具体执行的业务工作
		if (ThreadPoolPtr->m_execFn) ThreadPoolPtr->m_execFn(jobbuf);

		// 释放这个任务内存
		p_memory->freeMemory(jobbuf);
		printf("任务已取出，释放该任务所占内存空间\n");

		// 工作结束，正在工作线程数-1
		if (pthread_mutex_lock(&ThreadPoolPtr->m_pthreadMutex)) {
			printf("ThreadPool::ThreadFunc()中pthread_mutex_lock()失败！\n");
		}
		--ThreadPoolPtr->m_runningThreadNum;
		if (pthread_mutex_unlock(&ThreadPoolPtr->m_pthreadMutex)) {
			printf("CThreadPool::ThreadFunc()中pthread_mutex_unlock()失败！\n");
		}
	}

	// 如果返回值，则证明线程都结束了
	return (void*)0;
}

// 当程序结束后，清空任务队列
void ThreadPool::clearMsgRecvQueue()
{
	char* tmpMemPtr;
	cMemory* p_memory = cMemory::getInstance();

	while (!m_msgRecvQueue.empty()) {
		tmpMemPtr = m_msgRecvQueue.front();
		m_msgRecvQueue.pop_front();
		p_memory->freeMemory(tmpMemPtr);
	}
}
