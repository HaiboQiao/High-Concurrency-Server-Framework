#include <sys/socket.h>   // socket(), AF_INET, SOCK_STREAM
#include <netinet/in.h>   // struct sockaddr_in, INADDR_ANY
#include <arpa/inet.h>    // htonl(), htons(), inet_ntoa()
#include <fcntl.h>        // fcntl()（非阻塞）
#include <unistd.h>       // close()
#include <sys/ioctl.h>	  // ioctl(), FIONBIO

#include "netListener.h"
#include "comm.h"

netListener::netListener(int port, int listenPortCount) : mPort(port), mListenPortCount(listenPortCount)
{
	penListeningSockets();
}

bool netListener::penListeningSockets()
{
	int isock;		// socket file descriptor
	sockaddr_in servAddr;
	servAddr.sin_family = AF_INET;	// IPv4
	servAddr.sin_addr.s_addr = htonl(INADDR_ANY);	// 接受连接任意IP地址

	// 多路监听端口，创建多个监听套接字，一个监听套接字类似一个服务器
	for (int i = 0; i < mListenPortCount; ++i) {
		// 创建套接字
		isock = socket(AF_INET, SOCK_STREAM, 0);
		if (isock == -1) {
			return false;
		}

		// 设置套接字选项，允许地址重用
		int reuseaddr = 1;
		if (setsockopt(isock, SOL_SOCKET, SO_REUSEADDR, &reuseaddr, sizeof(reuseaddr)) < 0) {
			close(isock);
			return false;
		}

		// 设置该socket为非阻塞模式。避免因 socket 阻塞而导致accept()一直等待
		if (!setNonBlocking(isock)) {
			close(isock);
			return false;
		}

		auto thisPort = mPort + i;  // 监听的端口号
		servAddr.sin_port = htons(thisPort);  // 放这里便于维护，如 mPort + i

		// 绑定服务器地址到套接字
		if (bind(isock, (struct sockaddr *)&servAddr, sizeof(servAddr)) < 0) {
			close(isock);
			return false;
		}

		// 开始监听套接字
		if (listen(isock, LISTEN_BACKLOG) == -1) {  // LISTEN_BACKLOG：最大监听连接数，也就是同步处理数量
			close(isock);
			return false;
		}

		// 将监听套接字状态添加到监听结构体中，并将其加入到监听列表
		listeningStruct* pListensocketitem = new listeningStruct();
		pListensocketitem->port = thisPort;				// 该监听项对应的端口号
		pListensocketitem->fd = isock;					// socket 描述符（listen socket）
		mListenSocketList.push_back(pListensocketitem); // 该端口接收到新连接后，绑定的 connectStruct 对象
	}
	if (mListenSocketList.empty()) {
		return false;  // 如果没有成功创建任何监听套接字，则返回失败
	}
	return true;
}

bool netListener::setNonBlocking(int sockfd)
{
	int nb = 1;	// 0：清除，1：设置
	if (ioctl(sockfd, FIONBIO, &nb) < 0) {
		// FIONBIO：设置/清除非阻塞I/O标记：0：清除，1：设置
		return false;
	}
	return true;
}
