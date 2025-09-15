#ifndef NETLISTENER_H
#define NETLISTENER_H

#include<vector>

struct connectStruct;

// 和监听端口有关的结构
struct listeningStruct
{
	int port;
	int fd;
	connectStruct* connection;
};

class netListener
{
public:
	netListener(int port = 8888, int listenPortCount = 1);
	// 获得监听列表
	std::vector<listeningStruct*>& getListenSocketList() { return mListenSocketList; }
	// 设置套接字为非阻塞模式
	bool setNonBlocking(int sockfd);

private:
	bool penListeningSockets();			// 设置监听

private:
	int mPort;
	int mListenPortCount;
	std::vector<listeningStruct*> mListenSocketList;
};


#endif