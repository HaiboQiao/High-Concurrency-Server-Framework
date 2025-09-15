#include "connectPool.h"
#include <unistd.h>			// 引入 POSIX close 函数
#include <iostream>			// 引入 IO 输出，如cerr

#include "connectPool.h"
#include "cMemory.h"
#include "cLock.h"

connectPool::~connectPool()
{
	clearconnection();
	pthread_mutex_destroy(&mConnectionMutex);
	pthread_mutex_destroy(&mRecyconnqueueMutex);
}

// 初始化连接池，预先分配固定数量的连接对象
void connectPool::initConnectionPool()
{
	// 初始化两个互斥锁
	pthread_mutex_init(&mConnectionMutex, nullptr);
	pthread_mutex_init(&mRecyconnqueueMutex, nullptr);

	// 创建一个内存管理实例
	cMemory* pMem = cMemory::getInstance();
	// 计算需要分配的连接对象内存大小
	int blockSize = sizeof(connectStruct);

	for (int i = 0; i < mWorkerConnections; ++i) {
		// 分配内存并清零：一块尚未构造任何对象的“原始内存”指针
		void* raw = pMem->allocMemory(blockSize, true);
		// 在已经分配好的内存地址 raw 上 调用 connectStruct 的构造函数
		// 也即是让这个指针conn指向这块内存
		connectStruct* conn = new (raw) connectStruct();
		// 初始化连接结构体内部状态
		conn->getOneToUse();
		// 将连接对象添加到大连接池中
		mConnectionList.push_back(conn);
		// 初始化时的连接全部放入空闲连接池
		mFreeconnectionList.push_back(conn);
	}

	// 更新连接池中连接的数量。将size后的类型强制转换为int型
	mTotalConnectionN = mFreeConnectionN = static_cast<int>(mConnectionList.size());
}

// 关闭连接并归还到空闲队列
void connectPool::closeConnection(connectStruct* pConn)
{
	// 先关闭底层socket_fd
	if (::close(pConn->fd) == -1) {
		// 如果等于 -1 则表示关闭失败。并给出错误提示
		std::cerr << "closeConnection: close(" << pConn->fd << ") failed\n";
	}
	// 关闭成功后，重置fd小于0
	pConn->fd = -1;
	// 归还到空闲连接池
	freeConnection(pConn);
	std::cout << "成功关闭连接并归还给空闲连接池。" << std::endl;
}

// 清理并释放所有连接
void connectPool::clearconnection()
{
	connectStruct* pConn;
	// 只要涉及内存的管理，都要调用cMemory
	cMemory* pMem = cMemory::getInstance();

	// 遍历总连接池中所有连接，释放所有连接的内存
	while (!mConnectionList.empty()) {
		pConn = mConnectionList.front();	// 获得头节点
		mConnectionList.pop_front();	// 弹出头节点
		pConn->~connectStruct();			// 手动调用析构函数
		pMem->freeMemory(pConn);			// conn 是通过cMemory从堆中创建的内存
	}
	
	mTotalConnectionN = mFreeConnectionN = mTotolRecyConnectionN = 0;
	std::cout << "连接池释放成功。" << std::endl;
}

// 归还连接到空闲队列
void connectPool::freeConnection(connectStruct* pConn)
{
	// 先清理
	collectExpiredConnections();

	// 这里采用 {} 来构建局部作用域，因为调用mFreeCount时不需要加锁
	{
		// 加锁保护共享资源操作
		Clock lock(&mConnectionMutex);
		// 重置连接状态
		pConn->putOneToFree();
		// 归还到空闲列表
		mFreeconnectionList.push_back(pConn);
		++mFreeConnectionN;
	}
	std::cout << "成功归还连接到空闲连接池。" << std::endl;
}

// 将连接放到延迟回收队列
void connectPool::inRecyConnectQueue(connectStruct* pConn)
{
	// 先清理队列里已经到期的
	collectExpiredConnections();

	// 加锁。这里整个函数都是锁的范围内
	Clock lock(&mRecyconnqueueMutex);

	// 检查当前连接是否已存在队列中
	for (auto& existing : mRecyconnectionList) {
		if (existing == pConn) return;
	}

	// 表示当前连接并不在回收队列中
	pConn->inRecyTime = time(nullptr);		// 记录当前时间为回收时间
	++pConn->iCurrsequence;					// 更新连接序列号
	mRecyconnectionList.push_back(pConn);	// 将当前连接放入回收队列
	++mTotolRecyConnectionN;
	--mOnlineUserCount;
	std::cout << "回收成功。" << std::endl;
}

void connectPool::collectExpiredConnections()
{
	time_t now = time(nullptr);

	// 快速判断，无需锁时跳过
	if (mTotolRecyConnectionN.load() == 0) return;

	// 保护回收队列
	pthread_mutex_lock(&mRecyconnqueueMutex);
	auto it = mRecyconnectionList.begin();
	while (it != mRecyconnectionList.end()) {
		connectStruct* c = *it;
		// 到期或程序退出标志（可选）下强制回收
		if (c->inRecyTime + mRecyConnectionWaitTime <= now) {
			it = mRecyconnectionList.erase(it);
			--mTotolRecyConnectionN;

			// 归还到空闲队列
			pthread_mutex_unlock(&mRecyconnqueueMutex);
			freeConnection(c);
			pthread_mutex_lock(&mRecyconnqueueMutex);

			// 重新从头开始，保证删除 safe
			it = mRecyconnectionList.begin();
		}
		else {
			++it;
		}
	}
	pthread_mutex_unlock(&mRecyconnqueueMutex);
}

connectStruct* connectPool::getConnection(int sockFd)
{
	// 先清理过期的连接
	collectExpiredConnections();

	// 加锁保护
	Clock lock(&mConnectionMutex);

	// 若空闲队列中存在连接
	if (!mFreeconnectionList.empty()) {
		connectStruct* conn = mFreeconnectionList.front();	 // 获取第一个
		mFreeconnectionList.pop_front();					 // 从空闲列表移除
		--mFreeConnectionN;									 // 原子减少计数
		conn->getOneToUse();								 // 初始化连接状态
		conn->fd = sockFd;									 // 设置 socket 描述符
		return conn;										 // 返回连接
	}

	// 无空闲连接，动态分配新连接
	cMemory* pMem = cMemory::getInstance();
	void* raw = pMem->allocMemory(sizeof(connectStruct), true);
	connectStruct* conn = new (raw) connectStruct();
	conn->getOneToUse();
	conn->fd = sockFd;

	// 注意：新创建的连接，需要加入连接池。但不加入空闲连接池
	mConnectionList.push_back(conn);
	++mTotalConnectionN;

	std::cout << "从连接池中取出一个连接 成功！" << std::endl;

	// 返回新建连接
	return conn;
}


