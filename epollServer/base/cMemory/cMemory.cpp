#include <cstring>
#include "cMemory.h"

cMemory* cMemory::m_Instance = nullptr;

void* cMemory::allocMemory(int memCount, bool ifmemset)
{
	// 因为这里要为任意类型分配内存，则使用new char，因为char是一个字节，通过memCount可以分配连续原始字节空间
	void* tmpData = (void*)new char[memCount];		// 与 C 的 malloc 行为一致
	if (ifmemset) {
		// 表示用0初始化
		memset(tmpData, 0, memCount);
	}
	return tmpData;    // 返回的指针是指向这个内存空间的地址
}

void cMemory::freeMemory(void* ptr)
{
	// 释放内存
	delete[]((char*)ptr);    // new的时候是char *，这里弄回char *，以免出警告
}
