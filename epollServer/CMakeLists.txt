cmake_minimum_required(VERSION 3.10)
project("library-management-system")

# 设置C++标准
set(CMAKE_CXX_STANDARD 14)
add_definitions("-std=c++14 -I/usr/include/mysql/ -Wall -g")

# 包含头文件
include_directories(${PROJECT_SOURCE_DIR}/base/cMemory)
include_directories(${PROJECT_SOURCE_DIR}/base/cLock)
include_directories(${PROJECT_SOURCE_DIR}/base/Crc32)

include_directories(${PROJECT_SOURCE_DIR}/db)
include_directories(${PROJECT_SOURCE_DIR}/threadpool)
include_directories(${PROJECT_SOURCE_DIR}/connectpool)
include_directories(${PROJECT_SOURCE_DIR}/listenNet)
include_directories(${PROJECT_SOURCE_DIR}/epollServer)
include_directories(${PROJECT_SOURCE_DIR}/coroutineScheduler/include)

# 添加子目录
add_subdirectory(${PROJECT_SOURCE_DIR}/base)
add_subdirectory(${PROJECT_SOURCE_DIR}/threadpool)
add_subdirectory(${PROJECT_SOURCE_DIR}/db)
add_subdirectory(${PROJECT_SOURCE_DIR}/connectpool)
add_subdirectory(${PROJECT_SOURCE_DIR}/listenNet)
add_subdirectory(${PROJECT_SOURCE_DIR}/epollServer)
add_subdirectory(${PROJECT_SOURCE_DIR}/coroutineScheduler)

# 设置执行文件
add_executable(server main.cpp)

# 链接静态库
target_link_libraries(server cLock cMemory Crc32 mycoroutine db netListener connectpool epollServer pthread mysqlclient)

