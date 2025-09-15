#ifndef CONNECTPTR_H
#define CONNECTPTR_H

#include <stdint.h>     // uint64_t
#include <pthread.h>    // pthread_mutex_t
#include <atomic>		// std::atomic
#include <time.h>		// time_t
#include <functional>   // std::function for callbacks
#include <sys/socket.h>	// sockaddr
#include <deque>
#include <sys/uio.h>

#include "comm.h"
#include "netListener.h"

struct listeningStruct;

/*
	客户端在服务器端的在宴席中占座。
	即有一个客户端，就用到一个连接结构体。
*/
// 使用结构体，是为了强调数据结构，而不是行为
struct connectStruct 
{
	// 构造函数：初始化序列号
	connectStruct() : iCurrsequence(0) {};
	// 虚析构函数：保证通过基类指针删除派生类对象时能正确调用析构
	virtual ~connectStruct() = default;

	// 初始化：取连接池中一个对象，将其内部字段重置，使其如新建对象一样
	void getOneToUse();

	// 归还连接池对象：归还使用，释放动态缓冲
	void putOneToFree();

	uint64_t iCurrsequence;  // 当前连接的序列号，用于失效检测。取出/归还时都会递增

	// 网络相关字段
	int fd;
	listeningStruct* listening;  // 监听器，里面有port和fd，以及指向的连接对象
	sockaddr sSockaddr{};		 // 保存客户端地址信息

	// 与 epoll 事件有关的 ptr callback events
	using readCallBack = std::function<void(connectStruct*)>; // 定义了一个函数对象类型别名，名字叫 readCallback
	readCallBack readHandler;	// 实例化上面那个函数对象，现在就类似 void readHandler(connectionPtr)。但需要绑定一个具体的实例函数
	// 这个 readHandler 在 epoll 中的 epollInit 绑定使用，绑定了 epoll 中 eventAccept，用于监听
	using writeCallBack = std::function<void(connectStruct*)>;
	writeCallBack writeHandler;
	/*这里主要用于 epoll 的回调处理函数绑定*/

	// 与 epoll 事件有关
	uint32_t events{};					// 类似 ev.events 的功能，用于存储当前事件状态

	// 接收客户端包的字段
	unsigned char curStat;				// 当前接收状态：收 包头 还是 包体？
	char dataHeadInfo[PKG_HEADER_SIZE];	// 固定长度包头缓冲区
	unsigned int irecvlen;				// 本次recv需要接收的字节数
	char* precvbuf;						// 指向接收缓冲区位置（包头或包体），可以用于每次接收数据的起始位置标记
	char* precvMemPointer;				// 指向整包缓冲，收包完毕并 submitMsgRecvQueue 后，释放这个包内存
	
	// 发送缓冲及计数控制
	pthread_mutex_t logicPorcMutex{};	// 保护 psendbuf 等发送字段。但是单线程，所以此处可删除
	std::atomic<int> iThrowsendCount;	// 用于判断当前连接的数据是否发送完。累计发送次数或引用计数
	unsigned int isendlen{};			// 本次待发送字节数
	char* psendbuf{};					// 发送数据起始地址
	char* psendMemPointer{};			// 指向整包缓冲，发送完毕后，释放这个包内存

	// 超时
	time_t inRecyTime{};				// 加入回收列表的时间戳

	// 该连接累计未发送的“消息数量”，主要防止客户端背压
	std::atomic<int> pConnMsgCount{};

	struct SendItem {
		char* base;   // 整块内存起点（含 STRUC_MSG_HEADER + commPkgHeader + body）
		size_t off;    // 已发送偏移（从整块起算）
		size_t len;    // 剩余待发长度（= ntohs(pkgLen)，从 commPkgHeader 起）
	};

public:
	std::deque<SendItem> sendq;     // 待发队列
	size_t               sendq_bytes = 0;  // 队列内字节数（背压控制）
	bool                 sending = false;  // 是否有发送机在工作（驱动 EPOLLOUT 的唯一开关）
	pthread_mutex_t      sendq_mutex = PTHREAD_MUTEX_INITIALIZER;
	std::atomic<bool> flushing{ false };
};
/*
	注意：在 C++11 及之后的标准里，可以在类（或 struct）成员声明处直接用 {}
		  来给它们提供一个 默认初始化。
*/

#endif
