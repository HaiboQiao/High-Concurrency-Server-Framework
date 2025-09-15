#ifndef LIBRARY_MANAGEMENT_SYSTEM_BASE_CLOCK_CLOCK_H
#define LIBRARY_MANAGEMENT_SYSTEM_BASE_CLOCK_CLOCK_H
// 这个头文件保护宏能够防止该头文件被多次#include导入多次，而导致编译错误

#include <pthread.h>
class Clock {
public:
	// 构造函数，初始化互斥锁
	Clock(pthread_mutex_t* pMutex);
	// 析构函数，释放互斥锁
	~Clock();
private:
	pthread_mutex_t* m_pMutex; // 互斥锁。要共享一个锁，因此传入的是指针，如果不是指针，则每个Clock对象都会有一个独立的锁，无法实现共享锁的功能
};



#endif // LIBRARY_MANAGEMENT_SYSTEM_BASE_CLOCK_CLOCK_H