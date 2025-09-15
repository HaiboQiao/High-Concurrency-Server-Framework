#ifndef LIBRARY_MANAGEMENT_SYSTEM_BASE_CRC32_CRC32_H
#define LIBRARY_MANAGEMENT_SYSTEM_BASE_CRC32_CRC32_H

// 数据完整性校验，就是判断一段数据在传输、保存、复制过程中有没有发生错误、损坏或篡改。

class CRC32 {
public:
	static CRC32* getIntance() {
		if (!m_Instance) {
			m_Instance = new CRC32();
			static GarbageCollector gc;
		}
		return m_Instance;
	}
	
	// 对输入的整数的低ch位做“位反转”操作。
	unsigned int Reflect(unsigned int ref, char ch);

	// 真正执行CRC32校验计算的主函数
	int getRCR(unsigned char* buffer, unsigned int dwSize);

	// 每次算 CRC32 校验码都要用到的核心数据结构
	unsigned int crc32_table[256];


private:
	CRC32() {
		initCrc32Table();
	};
	~CRC32() = default;
	static CRC32* m_Instance;

	// 整个系统退出时，释放内存
	class GarbageCollector {
	public:
		~GarbageCollector() {
			if (CRC32::m_Instance) {
				delete CRC32::m_Instance;
				CRC32::m_Instance = nullptr;
			}
		}
	};

	// 初始化CRC32查找表
	void initCrc32Table();
};

#endif