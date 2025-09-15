#include <iostream>
#include <cstring>
#include <unistd.h>
#include "threadpool.h"
#include "cMemory.h"
#include "db/DbConnection.h"
#include "netListener.h"
#include "connectpool/connectPool.h"
#include "epollServer/epollServer.h"

#include <sys/socket.h>   // socket(), AF_INET, SOCK_STREAM
#include <netinet/in.h>   // struct sockaddr_in, INADDR_ANY

int g_stopEvent;          //标志程序退出,0不退出1，退出

int main() {

    epollServer server(100, 5, 5);
    server.initEpoll();
    server.eventsLoop();

    return 0;
}
