#include "DbConnection.h"

DbConnection::DbConnection() 
{
	// 初始化数据库连接
	_conn = mysql_init(nullptr);
	if (!_conn) {
		// mysql_init 失败，可能是内存不足
		printf("mysql_init failed");
	}
}

DbConnection::~DbConnection()
{
	// 释放数据库连接
	if (_conn) {
		mysql_close(_conn);
	}
}

bool DbConnection::connect(const std::string& ip, const std::string& user, const std::string& password, const std::string& dbname, unsigned short port)
{
	// 连接数据库
	if (mysql_real_connect(_conn, ip.c_str(), user.c_str(), password.c_str(), dbname.c_str(), port, nullptr, 0)) {
		return true;
	}
	return false;
}

bool DbConnection::update(const std::string& sql)
{
	// 更新操作
	if (mysql_query(_conn, sql.c_str())) {
		// 如果返回为1，表示执行失败
		return false;
	}
	return true;
}

MYSQL_RES* DbConnection::query(const std::string& sql)
{
	if (mysql_query(_conn, sql.c_str())) {
		// 如果返回为1，表示执行失败
		return nullptr;
	}
	return mysql_use_result(_conn);
}
