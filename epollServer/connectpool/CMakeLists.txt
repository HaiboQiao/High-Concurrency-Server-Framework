aux_source_directory(. CP_SRCS)
add_library(connectpool STATIC ${CP_SRCS})

# 如果 connectPool.cpp 里用到了 cMemory 和 cLock
target_link_libraries(connectpool PUBLIC cMemory cLock Crc32)
