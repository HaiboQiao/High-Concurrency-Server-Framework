#ifndef DBCONNECTION_H
#define DBCONNECTION_H

#include <mysql/mysql.h>
#include <string>
#include <ctime> // for clock_t, clock()

/*
	实现MySQL数据库操作的封装类
*/
class DbConnection {
public:
	// 构造函数
	DbConnection();
	// 析构函数
	~DbConnection();

	// 连接数据库
	bool connect(const std::string& ip, const std::string& user, const std::string& password, const std::string& dbname, unsigned short port = 3306);
	// 更新操作，insert、update、delete等操作
	bool update(const std::string& sql);
	// 查询操作 select操作
	MYSQL_RES* query(const std::string& sql);

	// 刷新一下连接的起始的空闲时间点
	void refreshAliveTime() {
		_aliveTime = clock();		// CPU 所用的时钟滴答数
	}
	// 返回存活的时间
	clock_t getAliveTime() const {
		return clock() - _aliveTime;		// clock() 主要用来记录时间间隔，而不是绝对时间
	}

private:
	MYSQL* _conn;				// MySQL连接句柄，表示和MySQL Server的一条连接
	clock_t _aliveTime;		// 记录空闲状态下的起始存活时间
};


#endif