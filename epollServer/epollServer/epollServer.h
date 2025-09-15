#ifndef EPOLLSERVER_H
#define EPOLLSERVER_H

#include <sys/epoll.h>
#include <semaphore.h>		//信号量 
#include "connectPtr.h"
#include "connectPool.h"
#include "comm.h"			// 宏定义在这里
#include "threadpool.h"
#include "scheduler.h"
#include "db_pool.h"

struct STRUC_MSG_HEADER
{
	connectStruct* pConn;	// 记录对应的连接
	uint64_t iCurrsequence;	// 收到数据包时记录对应连接的序号，将来能用于比较是否连接已经作废用
	//......其他以后扩展
};

class epollServer
{
public:
	epollServer(int connectCount, int schedulerThreadCount, int dbThreadCount);
	~epollServer();

	// 初始化 epoll
	int initEpoll();
	// 主事件循环，反复等待并处理事件
	void eventsLoop();

	// ================================================== //
	// 线程池中线程处理具体工作的执行函数
	virtual void threadRecvProcFunc(char* pMsgBuf);
	// 注册/修改 epoll 事件：其中bcaction表示控制行为——添加、移除、覆盖（0、1、2）
	int epollOperEvent(int fd, uint32_t eventtype, uint32_t flag, int bcaction, connectStruct* pConn);

private:
	// 只与监听套接字的连接pConn_listen绑定
	void acceptClient(connectStruct* pConn);
	void handleReadEdgeTriggered(connectStruct* pConn);		// 用于客户端fd的读事件处理
	void handleWriteEdgeTriggered(connectStruct* pConn);	// 用于客户端fd的写事件处理
	// 用于 eventsLoop 循环，epoll_wait 事件处理逻辑。
	// 其中有监听fd的连接和客户端数据读写，调用其中的 readHandler 和 writeHandler 会执行不同的绑定函数
	int ProcessEvents(int timer);

	// 更新包头→包体接收
	void ngx_wait_request_handler_proc_p1(connectStruct* pConn);
	// 将完整包投递到线程池中的消息队列，并由线程（绑定threadRecvProcFunc）执行
	void ngx_wait_request_handler_proc_plast(connectStruct* pConn);

	// 由 threadRecvProcFunc ，即线程池中线程来执行的函数。调用下面具体的业务逻辑
	// 处理客户端发送的“登录请求”，并从数据库中验证账号密码是否匹配，然后发送包含账号密码和匹配结果的回应包
	bool _HandleLogIn(connectStruct* pConn, STRUC_MSG_HEADER* pMsgHeader, char* pPkgBody, unsigned short iBodyLength);
	// 处理客户端的“注册请求”，将新用户名和密码插入到数据库中，然后发送包含账号密码和注册结果给客户端
	bool _HandleRegister(connectStruct* pConn, STRUC_MSG_HEADER* pMsgHeader, char* pPkgBody, unsigned short iBodyLength);
	// 将消息数据加入到发送队列
	void msgSend(char* psendbuf);

	// 	用于 sendOneMessageTask 中线程发送数据到客户端。封装系统的 send() 调用并处理异常
	ssize_t sendproc(connectStruct* pConn, char* buff, ssize_t size);

	// ================================================== //
	// 关闭 socket，并将连接对象归还连接池。即主动关闭一个连接时的要做些善后的处理函数
	// 使用场景：连接挤压太多未发送消息时、接收客户端数据出现错误时、
	void zdClosesocketProc(connectStruct* p_Conn);

private:
	// 封装每一个后台工作线程的基本信息。主要用来与主服务器类相关联。
	struct ThreadItem
	{
		pthread_t _Handle;		// 线程句柄
		epollServer* _pThis;	// 指向 epollServer 实例的指针
		bool ifrunning;			// 当前线程是否正在运行

		// 构造函数
		ThreadItem(epollServer* pthis) :_pThis(pthis), ifrunning(false), _Handle(0) {};
		// 析构函数
		~ThreadItem() {};
	};

	// epoll 服务器基础成员变量
	int mEpollFd;						// epoll 文件描述符 => 用于管理事件监听，管理其他 fd 上的事件
	int mListenFd;						// 监听 socket 描述符 => 用于接收客户端连接请求
	/*两个主要功能区别：一个是接受新的，一个用于管理这些接受的*/
	epoll_event mEvents[MAX_EVENTS];	// 事件数组，用来保存事件

	connectPool* mConnectPool;			// 连接池指针
	netListener* mNetListener;			// 网络监听器对象，构造出一个监听器列表
	std::vector<listeningStruct*> mListenSocketList;	// 监听 socket 列表

	std::unique_ptr<Scheduler> mBizSched;		// 业务协程调度器
	std::unique_ptr<DbThreadPool> mDbPool;		// DB 线程池
};

#endif