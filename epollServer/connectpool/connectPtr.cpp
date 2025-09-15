#include "connectPtr.h"
#include "cMemory.h"

void connectStruct::getOneToUse() {
	++iCurrsequence;

	// 重置网络相关字段
	fd = -1;
	listening = nullptr;

	// 初始化接收状态机
	curStat = PKG_HD_INIT;				// 开始先接包头
	precvbuf = dataHeadInfo;            // 把包头缓冲区指针指向固定头缓冲
	irecvlen = sizeof(commPkgHeader);   // 下一步要接这么多字节（包头长度）
	precvMemPointer = nullptr;          // 如果包体要动态分配，先清空

	// 清空发送相关计数和缓冲
	iThrowsendCount = 0;
	psendMemPointer = nullptr;
	psendbuf = nullptr;
	isendlen = 0;

	// 回收时间
	inRecyTime = 0;					// 还没加入回收队列

	pConnMsgCount = 0;

	// 发送队列状态
	pthread_mutex_lock(&sendq_mutex);
	sendq.clear();
	sendq_bytes = 0;
	sending = false;
	pthread_mutex_unlock(&sendq_mutex);
}

void connectStruct::putOneToFree()
{
	++iCurrsequence;
	// 改在线程业务调度函数中释放了
	if (precvMemPointer) {
		cMemory::getInstance()->freeMemory(precvMemPointer);
		precvMemPointer = nullptr;
	}

	if (psendMemPointer) {
		cMemory::getInstance()->freeMemory(psendMemPointer);
		psendMemPointer = nullptr;
	}

	iThrowsendCount = 0;

	// 保险：清空未发完的数据，避免泄漏
	pthread_mutex_lock(&sendq_mutex);
	while (!sendq.empty()) {
		cMemory::getInstance()->freeMemory(sendq.front().base);
		sendq.pop_front();
	}
	sendq_bytes = 0;
	sending = false;
	pthread_mutex_unlock(&sendq_mutex);
}
