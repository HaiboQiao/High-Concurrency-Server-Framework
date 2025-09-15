#ifndef COMM_H
#define COMM_H

#include <cstdint>		// 提供固定宽度整型（uint8_t, int16_t, uint32_t）

#define PKG_MAX_LENGTH 30000		// 允许接收或发送的最大报文字节数
// 实际使用时，通常留出 1000 字节给包头或其它开销，用户可根据需要取值 29000
// 在接收/发送时分配缓冲，char buf[PKG_MAX_LENGTH];
/*
	报文 是网络通信中传输的最小数据单元
*/


//通信 收包状态定义
#define PKG_HD_INIT 0			// 开始接收包头（header）的初始状态
#define PKG_HD_RECVING 1			// 正在接收包头的中间状态
#define PKG_BD_INIT 2			// 包头接收完成，开始接收包体（body）的初始状态
#define PKG_BD_RECVING 3			// 正在接收包体的中间状态

#define SERVER_FILE_PATH "./"	// 默认的服务器根目录（当前目录），可用于静态文件路径或日志存放
#define LISTEN_BACKLOG 511		// listen(fd, LISTEN_BACKLOG) 中的第二个参数，表示内核为尚未 accept 的连接排队的最大数量

#define MAX_EVENTS 512			// 在调用 epoll_wait() 时，一次性能返回的最大事件数

#pragma pack(1)					//对齐方式,1字节对齐【结构体内成员不做任何字节对齐：紧密的排列在一起】
// 定义包头结构体
typedef struct commPkgHeader
{
	unsigned short pkgLen;		// 2 字节，整个包（包头+包体）总长度
	unsigned short msgCode;		// 2 字节，消息类型代码（例如 1001 表示登录请求，2001 表示心跳包），用于区别每个不同的命令【不同的消息】
	int crc32;					// 4 字节，对包体（或整个包）计算的 CRC32 校验值，用来检验数据完整性
};		// typedef ... commPkgHeader 别名。* lpcommPkgHeader 指向xx的指针 => lpcommPkgHeader pHdr; 类似commPkgHeader *pHdr;

// 登录包体：用于在应用层封装登录信息
typedef struct _STRUCT_LOGIN
{
	char username[56];   // 用户名
	char password[40];   // 密码
	int  ret;            // 返回码
}STRUCT_LOGIN, * LPSTRUCT_LOGIN;

// 注册包体
typedef struct _STRUCT_REGIST
{
	char username[56];   // 用户名
	char password[40];   // 密码
	int  ret;            // 返回码
}STRUCT_REGIST, * LPSTRUCT_REGIST;

#pragma pack()	//  恢复编译器的默认对齐方式，避免后续其他结构体受到影响

#define PKG_HEADER_SIZE sizeof(commPkgHeader)	// 宏化 sizeof(commPkgHeader) 大小，方便在代码里申请缓冲区或解析时统一使用
#endif
