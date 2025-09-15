#ifndef CONNECTPOOL_H
#define CONNECTPOOL_H

#include <list>
#include <atomic>
#include <pthread.h>
#include "connectPtr.h"

class connectPool
{
public:
	friend class epollServer;
	connectPool() {};
	connectPool(int mInitialSize) : mWorkerConnections(mInitialSize) {};
	~connectPool();
	// 初始化连接池，预先分配固定数量的连接对象
	void initConnectionPool();
	// 关闭指定连接，并将其归还到空闲队列。所以要知道哪个连接，参数为连接结构体指针
	void closeConnection(connectStruct* pConn);
	// 回收连接池，销毁所有连接并释放内存
	void clearconnection();
	// 释放连接到空闲队列。同理，归还连接也要知道哪个连接，因此参数为连接指针
	void freeConnection(connectStruct* pConn);
	// 将连接放入延迟回收队列，等待由后台线程处理真正释放。直接操作对象也是连接，因此参数为连接指针
	void inRecyConnectQueue(connectStruct* pConn);
	// 批量回收，清理所有到期（inRecyTime+wait<=now）的连接
	void collectExpiredConnections();
	// 根据 socket 描述符获取一个可用连接
	connectStruct* getConnection(int sockFd);
private:
	int mWorkerConnections{ 0 };					// 初始连接池中连接数量
	int mRecyConnectionWaitTime;					// 回收时间，等待 这些秒 的时间后开始回收连接

	std::list<connectStruct*> mConnectionList;		// 包含所有连接的连接池，不需要锁，仅方便最后的全部释放
	std::list<connectStruct*> mFreeconnectionList;	// 包含空闲连接的列表
	std::list<connectStruct*> mRecyconnectionList;	// 延迟回收连接队列

	/*队列加锁保护：线程A准备弹出空闲列表中最后一个元素时，正好被操作系统抢占。
	线程B这时进入空闲列表将最后一个元素取走；线程A恢复执行后，就会对空列表进行操作而
	造成越界、崩溃或损坏内存*/

	std::atomic<int> mTotalConnectionN{ 0 };		// 总连接池中连接数的原子计数
	std::atomic<int> mFreeConnectionN{ 0 };			// 空闲连接池中连接数的原子计数
	std::atomic<int> mTotolRecyConnectionN{ 0 };	// 待回收队列中连接数的原子计数

	std::atomic<int> mOnlineUserCount{ 0 };			// 当前被使用的连接数的原子计数
	
	pthread_mutex_t mConnectionMutex;				// 保护空闲队列的互斥锁
	pthread_mutex_t mRecyconnqueueMutex;			// 保护回收队列的互斥锁
};

#endif