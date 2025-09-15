#ifndef __NGX_CMEMORY_H__
#define __NGX_CMEMORY_H__

// 全局唯一内存管理器
class cMemory {
public:
	// 创建一个新的实例，并返回该实例的指针
	static cMemory* getInstance() {
		if (!m_Instance) {
			// 创建一个贯穿整个工作周期的唯一内存管理器，只有整个进程结束后才会关闭
			m_Instance = new cMemory();
			// 但关闭时，需要释放内存。为了避免其他工作，通过同理创建唯一的静态对象，当程序退出时可以自动回收内存管理器对象
			static GarbageCollector gc;
			// 这样就可以保证，整个程序创建唯一内存管理器，当程序结束后，使用唯一垃圾回收器释放这个内存管理器
		}
		return m_Instance;
	};

	// 通过这个实例指针调用下面两个工作函数
	// 分配内存，memCount表示分配的内存大小，即count*sizeof(类型)，ifmemset表示是否内存用0初始化
	void* allocMemory(int memCount, bool ifmemset);
	void freeMemory(void* ptr);


private:
	// 做单例类
	cMemory() = default;
	~cMemory() = default;
	static cMemory* m_Instance;

	// 整个系统退出时，释放内存
	class GarbageCollector {
	public:
		~GarbageCollector() {
			if (cMemory::m_Instance) {
				delete cMemory::m_Instance;
				cMemory::m_Instance = nullptr;
			}
		}
	};
};


#endif
