#include <iostream>			// cout, endl
#include <unistd.h>			// close
#include <sys/socket.h>		// 定义了 struct sockaddr 等
#include <string.h>			// memcpy
#include <arpa/inet.h>		// ntohs

#include "epollServer.h"
#include "cLock.h"
#include "Crc32.h"
#include "DbConnection.h"
#include "co_db.h"

extern int g_stopEvent;				// 标志程序退出，0不退，1退出

epollServer::epollServer(int connectCount, int schedulerThreadCount, int dbThreadCount) :
	mConnectPool(new connectPool(connectCount)),	// 创建连接池对象
	mNetListener(new netListener()),	// 创建网络监听器对象
	mEpollFd(-1),
	mListenFd(-1)
{
	// 设置连接池中的回收时间为 20 秒
	mConnectPool->mRecyConnectionWaitTime = 20;

	// 初始化连接池（创建连接结构体）
	mConnectPool->initConnectionPool();

	// 从监听器中获取监听 socket 列表，并转移所有权（避免复制）
	mListenSocketList = std::move(mNetListener->getListenSocketList());

	mBizSched = std::make_unique<Scheduler>(schedulerThreadCount, "biz");
	mBizSched->start();

	mDbPool = std::make_unique<DbThreadPool>(/*DB线程数*/ std::min(32, dbThreadCount), /*队列*/ 4096);
	mDbPool->start();

	// 打印调试信息
	std::cout << "epollServer 初始化完成，监听 socket 数量："
		<< mListenSocketList.size() << std::endl;
}

epollServer::~epollServer()
{
	if (mDbPool) mDbPool->stop();
	if (mBizSched) mBizSched->stop();

	if (mListenFd != -1) close(mListenFd);
	if (mEpollFd != -1) close(mEpollFd);
}

int epollServer::initEpoll()
{
	// 创建 epoll 实例（现代内核忽略传入值，1 或 1024即可）
	mEpollFd = epoll_create(1);
	if (mEpollFd == -1) {
		std::cout << "epollServer::epollInit() error: 创建epoll失败" << std::endl;
		exit(2);	// 立即退出当前程序，并向操作系统返回一个退出状态码（2）
	}

	// 遍历监听 socket 列表，将它们注册进 epoll
	auto pos = mListenSocketList.begin();
	for (; pos != mListenSocketList.end(); ++pos) {
		// 从连接池获取与监听 fd 绑定的连接对象。这里是从连接池中取出一个空连接绑定这个 fd
		connectStruct* pConn_listen = mConnectPool->getConnection((*pos)->fd);
		pConn_listen->listening = (*pos);		// 将该连接结构体中的监听进行绑定
		(*pos)->connection = pConn_listen;		// 反向绑定，将监听中连接与对应连接结构体进行绑定

		// 绑定回调处理函数：监听 socket 只负责接收连接
		pConn_listen->readHandler = std::bind(&epollServer::acceptClient, this, std::placeholders::_1);
		// 这行代码的解释：将 epollServer 类的成员函数 acceptConnection 与当前对象（this）绑定在一起，并保留一个参数等待调用时传入
		// 当使用 readHandler(conn) => 等价于 this->acceptConnection(conn)
		// 注意：未绑定写，是因为监听套接字的连接只负责监听连接

		// 注册到 epoll: EPOLLIN 表示可读事件，EPOLLRDHUP 表示对端关闭连接通知
		if (epollOperEvent((*pos)->fd, EPOLL_CTL_ADD, EPOLLIN | EPOLLRDHUP, 0, pConn_listen) == -1) {
			std::cout << "epollServer::epollInit() 注册监听 socket 失败" << std::endl;
			exit(2);
		}
	}
	return 1;
}

void epollServer::eventsLoop()
{
	while (1) {
		// 无限循环
		ProcessEvents(-1);	// -1 表示阻塞直到有事件发生
	}
}

int epollServer::epollOperEvent(int fd, uint32_t eventtype, uint32_t flag, int bcaction, connectStruct* pConn)
{
	epoll_event ev{};
	uint32_t base = (EPOLLRDHUP | EPOLLET);		// 基本盘：ET + 半关闭通知

	// 添加事件
	if (eventtype == EPOLL_CTL_ADD) {
		ev.events = (flag | base);				// 初始事件集
		pConn->events = ev.events;				// 保留事件类型
	}
	// 修改事件
	else if (eventtype == EPOLL_CTL_MOD) {
		ev.events = pConn->events;				// 先读取已有事件

		if (bcaction == 0) {
			ev.events |= flag;					// 只添加指定 flag 事件
			ev.events |= base;					// 确保基旗标永远在
		}
		else if (bcaction == 1) {
			ev.events &= ~flag;					// 移除某事件。未与& 和 取反~ 操作能够移除事件。
			ev.events |= base;					// 兜底，保证基旗标还在
		}
		else {
			ev.events = (flag | base);			// 覆盖：给定的新 flag 上强行带上基旗标
		}
		pConn->events = ev.events;				// 更新记录
	}
	// 其他功能不支持，暂时只支持 ADD/MOD
	else {
		return 1;
	}

	// 存储自定义数据（连接对象），转为 void* 是为了存储，使用时要转为原类型
	ev.data.ptr = (void*)pConn;

	// 将事件注册/修改 到 mEpollFd 中
	if (epoll_ctl(mEpollFd, eventtype, fd, &ev) == -1) {
		std::cout << "epollOperEvent() epoll_ctl(" << fd << ", "
			<< eventtype << ", " << flag << ", " << bcaction
			<< ") 失败" << std::endl;
		return -1;
	}
	return 1;	// 成功
}

// 只有监听套接字的连接绑定了这个函数。接收客户端的套接字，并从连接池中取一个连接，绑定客户端
void epollServer::acceptClient(connectStruct* pConn_listen)
{
	while (true) {
		sockaddr_storage ss;
		socklen_t slen = sizeof(ss);

		int fd_client = accept4(pConn_listen->fd, (sockaddr*)&ss, &slen, SOCK_NONBLOCK);
		if (fd_client == -1) {
			if (errno == EAGAIN || errno == EWOULDBLOCK) return;		// 没新连接了
			if (errno == EINTR) continue;								// 重试
			std::cout << "accept error: " << strerror(errno) << "\n";	// 其他错误：记录并返回
			return;
		}

		// 连接数量保护，防止恶意连接
		if (mConnectPool->mConnectionList.size() > 1024 * 5 && mConnectPool->mFreeconnectionList.size() < 1024) {
			close(fd_client);
			continue;
		}

		connectStruct* pConn_client = mConnectPool->getConnection(fd_client);
		memcpy(&pConn_client->sSockaddr, &ss, slen);
		pConn_client->listening = pConn_listen->listening;

		// 绑定“新的 ET 读/写回调” 
		pConn_client->readHandler = std::bind(&epollServer::handleReadEdgeTriggered, this, std::placeholders::_1);
		pConn_client->writeHandler = std::bind(&epollServer::handleWriteEdgeTriggered, this, std::placeholders::_1);

		// 关键：注册为 ET 输入
		if (epollOperEvent(fd_client, EPOLL_CTL_ADD, EPOLLIN, 0, pConn_client) == -1) {
			mConnectPool->closeConnection(pConn_client);
			continue;
		}
		++mConnectPool->mOnlineUserCount;	// 连接池中在线用户数加1
	}
}

// 只用于客户端fd的读事件处理
void epollServer::handleReadEdgeTriggered(connectStruct* pConn)
{
	while (true) {
		// 决定这次要读到哪
		char* buf = pConn->precvbuf;
		ssize_t  need = pConn->irecvlen;
		if (need <= 0) break; // 防御

		ssize_t n = recv(pConn->fd, buf, need, 0);
		if (n > 0) {
			pConn->precvbuf += n;
			pConn->irecvlen -= n;

			// 包头收满 -> 解析长度并切换到包体 or 直接 plast
			if (pConn->curStat == PKG_HD_INIT && pConn->irecvlen == 0) {
				ngx_wait_request_handler_proc_p1(pConn);
				// p1 中可能把状态切到 PKG_BD_INIT 并设置新的 precvbuf/irecvlen
			}

			// 包体收满 -> 入队并重置为收下一个包头
			if (pConn->curStat == PKG_BD_INIT && pConn->irecvlen == 0) {
				ngx_wait_request_handler_proc_plast(pConn);
				// plast 中已把 c->curStat/irecvlen 指向下一轮包头
			}
			// 继续 while(true) 把内核缓冲区的数据都吃光
			continue;
		}

		if (n == 0) {
			// 对端关闭
			zdClosesocketProc(pConn);
			return;
		}

		// n < 0
		if (errno == EAGAIN || errno == EWOULDBLOCK) {
			// 本次边沿的数据读完了
			return;
		}
		if (errno == EINTR) {
			// 被信号中断，重试
			continue;
		}
		// 其他错误
		zdClosesocketProc(pConn);
		return;
	}
}

// 小助手：只在需要时才改 EPOLLOUT，避免重复 MOD
inline void epollToggleOut(epollServer* s, connectStruct* c, bool enable) {
	bool has = (c->events & EPOLLOUT);
	if (enable && !has) {
		s->epollOperEvent(c->fd, EPOLL_CTL_MOD, EPOLLOUT, /*bcaction=*/0, c); // add
	}
	else if (!enable && has) {
		s->epollOperEvent(c->fd, EPOLL_CTL_MOD, EPOLLOUT, /*bcaction=*/1, c); // remove
	}
}

void epollServer::handleWriteEdgeTriggered(connectStruct* pConn)
{
	bool expected = false;
	if (!pConn->flushing.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) return;
	struct Reset { std::atomic<bool>& f; ~Reset() { f.store(false, std::memory_order_release); } } reset{ pConn->flushing };

	// 限制单批发送数据
	const int IOV_MAX_BATCH = 16;			// 最多一次 writev 发送 16 个 iovec
	const size_t BATCH_BYTES = 64 * 1024; // 单批最大字节数 64KB

	while (true) {
		iovec iov[IOV_MAX_BATCH];
		int iovcnt = 0;
		size_t bytes = 0;

		pthread_mutex_lock(&pConn->sendq_mutex);
		if (pConn->sendq.empty()) {
			pConn->sending = false;
			pthread_mutex_unlock(&pConn->sendq_mutex);
			// 队列空：关 EPOLLOUT（即使不是从 EPOLLOUT 进来也安全）
			epollToggleOut(this, pConn, /*enable=*/false);
			return;
		}
		// 从队列里取出多个包，组织成 iovec 数组
		for (auto it = pConn->sendq.begin(); it != pConn->sendq.end() && iovcnt < IOV_MAX_BATCH; ++it) {
			char* data = it->base + it->off;
			size_t len = it->len;
			if (len == 0) continue;
			iov[iovcnt++] = { data, len };
			bytes += len;
			if (bytes >= BATCH_BYTES) break;
		}
		pthread_mutex_unlock(&pConn->sendq_mutex);

		// writev 是批量写系统调用，可以一次把多个缓冲区的数据发出去
		ssize_t n = ::writev(pConn->fd, iov, iovcnt);
		if (n < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				// 写缓冲区满 → 开 EPOLLOUT 等下一次可写
				epollToggleOut(this, pConn, /*enable=*/true);
				return;
			}
			// 其他错误：关闭
			zdClosesocketProc(pConn);
			return;
		}
		if (n == 0) continue; // 罕见

		// 消费已发送 n 字节
		ssize_t left = n;
		pthread_mutex_lock(&pConn->sendq_mutex);
		while (left > 0 && !pConn->sendq.empty()) {
			auto& front = pConn->sendq.front();
			size_t can = front.len;
			if ((size_t)left >= can) {
				pConn->sendq_bytes -= can;
				left -= can;
				cMemory::getInstance()->freeMemory(front.base);
				pConn->sendq.pop_front();
			}
			else {
				front.off += left;
				front.len -= left;
				pConn->sendq_bytes -= left;
				left = 0;
			}
		}
		pthread_mutex_unlock(&pConn->sendq_mutex);
		// 循环继续直到队空或 EAGAIN
	}
}

int epollServer::ProcessEvents(int timer)
{
	// 等待 epoll 事件
	int events = epoll_wait(mEpollFd, mEvents, MAX_EVENTS, timer);

	// 判断 epoll_wait() 是否出错，出错会返回 -1
	if (events <= 0)
	{
		if (events == 0) return 1;		// 可能设置了超时，返回 1 表示正常无事件
		if (errno == EINTR) return 1;	// 被某个信号中断，返回 1 表示继续等待
		std::cout << "epollProcessEvents() 中 epoll_wait() 失败!\n";
		return 0;
	}

	// 遍历本次 epoll_wait 返回的所有事件
	for (int i = 0; i < events; ++i) {
		// 如果是监听套接字，则是 pConn_listen；如果是客户端连接，则是对应的 pConn_client
		connectStruct* pConn = (connectStruct*)(mEvents[i].data.ptr);
		// 事件类型
		uint32_t revents = mEvents[i].events;

		if (revents & (EPOLLERR | EPOLLHUP)) {
			if (pConn->listening) {
				// 监听fd：记录日志/可重建，但不要直接关闭回收
				continue;
			}
			zdClosesocketProc(pConn);
			continue;
		}

		if ((revents & EPOLLRDHUP) && pConn->listening == nullptr) { // 普通连接检测半关闭
			zdClosesocketProc(pConn);
			continue;
		}

		if (revents & EPOLLIN) {
			pConn->readHandler(pConn);
			if (pConn->fd == -1) continue; // 防止在读里关闭后又写
		}
		if (revents & EPOLLOUT) {
			pConn->writeHandler(pConn);
		}
	}
	return 1;
}

void epollServer::ngx_wait_request_handler_proc_p1(connectStruct* pConn)
{
	cMemory* p_memory = cMemory::getInstance();

	commPkgHeader* pPkgHeader;
	// 把 dataHeadInfo 这块存有包头的内存的起始地址(char*)，当作是 commPkgHeader* 来使用
	// 即用dataHeadInfo来临时存放包头
	pPkgHeader = (commPkgHeader*)pConn->dataHeadInfo;

	unsigned short pkgLen = ntohs(pPkgHeader->pkgLen);
	//恶意包或者错误包的判断
	if (pkgLen < sizeof(commPkgHeader))
	{
		pConn->curStat = PKG_HD_INIT;
		pConn->precvbuf = pConn->dataHeadInfo;
		pConn->irecvlen = sizeof(commPkgHeader);
	}
	else if (pkgLen > (PKG_MAX_LENGTH - 1000))   //客户端发来包居然说包长度 > 29000?肯定是恶意包
	{
		pConn->curStat = PKG_HD_INIT;
		pConn->precvbuf = pConn->dataHeadInfo;
		pConn->irecvlen = sizeof(commPkgHeader);
	}
	else
	{
		char* pTmpBuffer = (char*)p_memory->allocMemory(sizeof(STRUC_MSG_HEADER) + pkgLen, false); //分配内存【长度是 消息头长度  + 包头长度 + 包体长度】，最后参数先给false，表示内存不需要memset;        
		pConn->precvMemPointer = pTmpBuffer;  //内存开始指针

		//a)先填写消息头内容
		STRUC_MSG_HEADER* ptmpMsgHeader = (STRUC_MSG_HEADER*)pTmpBuffer;
		ptmpMsgHeader->pConn = pConn;
		ptmpMsgHeader->iCurrsequence = pConn->iCurrsequence;
		//b)再填写包头内容
		pTmpBuffer += sizeof(STRUC_MSG_HEADER);                 //
		memcpy(pTmpBuffer, pPkgHeader, sizeof(commPkgHeader));
		if (pkgLen == sizeof(commPkgHeader))
		{
			// 总长度只=包头长度，说明没有包体
			ngx_wait_request_handler_proc_plast(pConn);
		}
		else
		{
			// 说明有包体，设置包体接收参数
			pConn->curStat = PKG_BD_INIT;
			pConn->precvbuf = pTmpBuffer + sizeof(commPkgHeader);
			pConn->irecvlen = pkgLen - sizeof(commPkgHeader);
		}
	}
	return;
}

void epollServer::ngx_wait_request_handler_proc_plast(connectStruct* pConn)
{
	char* msg = pConn->precvMemPointer; // 这块内存会在业务处理里最终释放

	pConn->precvMemPointer = nullptr;
	pConn->curStat = PKG_HD_INIT;
	pConn->precvbuf = pConn->dataHeadInfo;
	pConn->irecvlen = sizeof(commPkgHeader);

	// 用 Fiber 承载你的业务处理函数
	auto fiber = std::make_shared<Fiber>([this, msg] {
		this->threadRecvProcFunc(msg); // 在 Fiber 中运行
		// 注意 threadRecvProcFunc 内不要调用阻塞 DB，改为 co_db_call
		});

	// 投递到业务调度器（会自动绑定当前工作线程索引）
	mBizSched->schedule(fiber, -1);
}

void epollServer::msgSend(char* psendbuf)
{
	auto* pMsgHeader = reinterpret_cast<STRUC_MSG_HEADER*>(psendbuf);
	connectStruct* pConn = pMsgHeader->pConn;
	if (pConn->iCurrsequence != pMsgHeader->iCurrsequence) {
		cMemory::getInstance()->freeMemory(psendbuf);
		return;
	}

	auto* pPkgHeader = reinterpret_cast<commPkgHeader*>(psendbuf + sizeof(STRUC_MSG_HEADER));
	uint16_t pkgLen = ntohs(pPkgHeader->pkgLen);

	// 背压：每连接最大排队字节，超过就丢或断开（建议做成常量/配置）
	pthread_mutex_lock(&pConn->sendq_mutex);
	if (pConn->sendq_bytes > (size_t)(1 << 20)) { // 1MB
		pthread_mutex_unlock(&pConn->sendq_mutex);
		cMemory::getInstance()->freeMemory(psendbuf);
		// 可选：统计/告警；或直接 zdClosesocketProc(c);
		zdClosesocketProc(pConn);
		return;
	}

	// 从 commPkgHeader 开始发：off 跳过消息头
	size_t start = sizeof(STRUC_MSG_HEADER);
	pConn->sendq.push_back({ psendbuf, start, (size_t)pkgLen });
	pConn->sendq_bytes += pkgLen;

	bool need_start = !pConn->sending;
	pConn->sending = true;
	pthread_mutex_unlock(&pConn->sendq_mutex);

	if (need_start) {
		handleWriteEdgeTriggered(pConn);   // 立即尝试 writev，不用等 EPOLLOUT
	}
}

// 处理登录请求
bool epollServer::_HandleLogIn(connectStruct* pConn, STRUC_MSG_HEADER* pMsgHeader, char* pPkgBody, unsigned short iBodyLength)
{
	int iRecvLen = sizeof(STRUCT_LOGIN);
	if (iRecvLen != iBodyLength) return false;

	STRUCT_LOGIN* p_RecvInfo = (STRUCT_LOGIN*)pPkgBody;
	p_RecvInfo->username[sizeof(p_RecvInfo->username) - 1] = 0;
	p_RecvInfo->password[sizeof(p_RecvInfo->password) - 1] = 0;

	// === DB 查询封装成 lambda ===
	auto dbTask = [u = std::string(p_RecvInfo->username),
		p = std::string(p_RecvInfo->password)]() -> bool {
		DbConnection conn;
		if (!conn.connect("192.168.150.130", "testuser", "Test@123", "testdb", 3306)) {
			return false;
		}
		MYSQL_RES* res = conn.query("select useraccount,userpassword from LibUser");
		bool ok = false;
		if (res) {
			MYSQL_ROW row;
			while ((row = mysql_fetch_row(res)) != nullptr) {
				if (row[0] && row[1] && u == row[0] && p == row[1]) { ok = true; break; }
			}
			mysql_free_result(res);
		}
		return ok;
		};

	// === 关键：在 Fiber 中调用 co_db_call，协程挂起等待 DB 完成/超时 ===
	auto r = co_db_call<bool>(*mDbPool, mBizSched.get(), dbTask, std::chrono::milliseconds(300));
	// 结果有三种状态：ok查到了或没查到，Timeout 超时，Rejected 拒绝（如 DB 池满）
	bool isfinduser = (r.status == CoDbStatus::Ok && r.value && r.value.get());
	if (r.status == CoDbStatus::Ok && r.value.has_value()) {
		isfinduser = r.value.value();
	}
	else if (r.status == CoDbStatus::Timeout || r.status == CoDbStatus::Rejected) {
		// 超时策略：直接返回失败/临时错误
		// DB 池满/拒绝，按失败或重试
		isfinduser = false;
	}

	// === 打包并发送 ===
	cMemory* p_memory = cMemory::getInstance();
	CRC32* p_crc32 = CRC32::getIntance();

	int iSendLen = sizeof(STRUCT_LOGIN);
	char* p_sendbuf = (char*)p_memory->allocMemory(sizeof(STRUC_MSG_HEADER) + sizeof(commPkgHeader) + iSendLen, false);

	memcpy(p_sendbuf, pMsgHeader, sizeof(STRUC_MSG_HEADER));
	commPkgHeader* pPkgHeader = (commPkgHeader*)(p_sendbuf + sizeof(STRUC_MSG_HEADER));

	pPkgHeader->msgCode = htons(6);
	pPkgHeader->pkgLen = htons(sizeof(commPkgHeader) + iSendLen);

	STRUCT_LOGIN* p_sendInfo = (STRUCT_LOGIN*)(p_sendbuf + sizeof(STRUC_MSG_HEADER) + sizeof(commPkgHeader));
	strcpy(p_sendInfo->username, p_RecvInfo->username);
	strcpy(p_sendInfo->password, p_RecvInfo->password);
	p_sendInfo->ret = isfinduser ? 0 : -1;

	pPkgHeader->crc32 = htonl(p_crc32->getRCR((unsigned char*)p_sendInfo, iSendLen));
	msgSend(p_sendbuf);
	return true;
}

bool epollServer::_HandleRegister(connectStruct* pConn, STRUC_MSG_HEADER* pMsgHeader, char* pPkgBody, unsigned short iBodyLength)
{
	if (iBodyLength != sizeof(STRUCT_REGIST)) return false;

	auto* rcv = (STRUCT_REGIST*)pPkgBody;
	rcv->username[sizeof(rcv->username) - 1] = 0;
	rcv->password[sizeof(rcv->password) - 1] = 0;

	auto task = [u = std::string(rcv->username), p = std::string(rcv->password)]()->bool {
		DbConnection c; if (!c.connect("192.168.150.130", "testuser", "Test@123", "testdb", 3306)) return false;
		char sql[512]; snprintf(sql, sizeof(sql),
			"insert into LibUser (useraccount,userpassword) values('%s','%s')", u.c_str(), p.c_str());
		return c.update(sql);
		};
	auto r = co_db_call<bool>(*mDbPool, mBizSched.get(), task, std::chrono::milliseconds(300));
	bool ok = (r.status == CoDbStatus::Ok && r.value && r.value.get());

	cMemory* mem = cMemory::getInstance(); CRC32* crc = CRC32::getIntance();
	int bodyLen = sizeof(STRUCT_REGIST);
	char* sendbuf = (char*)mem->allocMemory(sizeof(STRUC_MSG_HEADER) + sizeof(commPkgHeader) + bodyLen, false);
	memcpy(sendbuf, pMsgHeader, sizeof(STRUC_MSG_HEADER));
	auto* hdr = (commPkgHeader*)(sendbuf + sizeof(STRUC_MSG_HEADER));
	hdr->msgCode = htons(5);
	hdr->pkgLen = htons(sizeof(commPkgHeader) + bodyLen);

	auto* out = (STRUCT_REGIST*)(sendbuf + sizeof(STRUC_MSG_HEADER) + sizeof(commPkgHeader));
	strcpy(out->username, rcv->username);
	strcpy(out->password, rcv->password);
	out->ret = ok ? 0 : -1;

	hdr->crc32 = htonl(crc->getRCR((unsigned char*)out, bodyLen));
	msgSend(sendbuf);
	return true;
}


ssize_t epollServer::sendproc(connectStruct* pConn, char* buff, ssize_t size)
{
	ssize_t n;
	for (;;)
	{
		n = send(pConn->fd, buff, size, MSG_NOSIGNAL);
		if (n > 0) return n;	// 返回本次发送的字节数
		if (n == 0) return 0;
		if (errno == EAGAIN) return -1;   // 需要等 EPOLLOUT
		if (errno == EINTR)  continue;    // 立刻重试
		return -2;                        // 其它错误
	}
}

void epollServer::zdClosesocketProc(connectStruct* p_Conn)
{
	if (p_Conn->fd != -1) 
	{ 
		close(p_Conn->fd); 
		p_Conn->fd = -1; 
	}

	pthread_mutex_lock(&p_Conn->sendq_mutex);
	while (!p_Conn->sendq.empty()) { // 清空连接中发送消息队列中内容
		cMemory::getInstance()->freeMemory(p_Conn->sendq.front().base);
		p_Conn->sendq.pop_front();
	}
	p_Conn->sendq_bytes = 0;
	p_Conn->sending = false;
	pthread_mutex_unlock(&p_Conn->sendq_mutex);

	mConnectPool->inRecyConnectQueue(p_Conn);	// 将连接放置回收队列
}

// 用于释放内存的工具
struct MsgBufGuard {
	char* p;
	~MsgBufGuard() {
		if (p) cMemory::getInstance()->freeMemory(p);
	}
};

void epollServer::threadRecvProcFunc(char* pMsgbuf)
{
	MsgBufGuard g{ pMsgbuf };  // 作用域结束必释放

	// 第一层：消息头
	auto* pMsgHeader = reinterpret_cast<STRUC_MSG_HEADER*>(pMsgbuf);
	// 第二层：协议包头
	auto* pPkgHeader = reinterpret_cast<commPkgHeader*>(pMsgbuf + sizeof(STRUC_MSG_HEADER));
	// 包体指针初始化为 nullptr（可能没有包体）
	char* pPkgBody = nullptr;

	// 读取网络序的“包头+包体”总长度
	uint16_t pkgLen = ntohs(pPkgHeader->pkgLen);

	// 如果有包体，进行 CRC 校验
	if (pkgLen > sizeof(commPkgHeader)) {
		// 转成主机序
		uint32_t netcrc = pPkgHeader->crc32;
		pPkgHeader->crc32 = ntohl(netcrc);

		// 包体起始位置
		pPkgBody = pMsgbuf + sizeof(STRUC_MSG_HEADER) + sizeof(commPkgHeader);

		// 计算纯包体的 CRC32
		int calcCrc = CRC32::getIntance()->getRCR(reinterpret_cast<unsigned char*>(pPkgBody), pkgLen - sizeof(commPkgHeader));
		if (calcCrc != pPkgHeader->crc32) { // CRC 错误，丢弃
			printf("CRC 错误 [服务器:%d 客户端:%d]，丢弃数据\n", calcCrc, pPkgHeader->crc32);
			return;
		}
	}
	else {
		// pkgLen == sizeof(commPkgHeader)，说明没有包体
		printf("收到仅包头，无包体\n");
	}

	// 找到对应的连接对象
	connectStruct* p_Conn = pMsgHeader->pConn;
	// 序号失效检测，连接已断或已回收，丢弃
	if (p_Conn->iCurrsequence != pMsgHeader->iCurrsequence) {
		return;
	}

	// 拿消息码，并恢复主机序
	uint16_t msgCode = ntohs(pPkgHeader->msgCode);
	// 根据消息码分发到具体业务函数
	switch (msgCode) {
	case 5:
		_HandleRegister(
			p_Conn,
			pMsgHeader,
			pPkgBody,
			static_cast<unsigned short>(pkgLen - sizeof(commPkgHeader))
		);
		break;
	case 6:
		_HandleLogIn(
			p_Conn,
			pMsgHeader,
			pPkgBody,
			static_cast<unsigned short>(pkgLen - sizeof(commPkgHeader))
		);
		break;
	default:
		// 未知消息码，直接丢弃
		printf("未知消息码 %d，丢弃\n", msgCode);
		break;
	}
}