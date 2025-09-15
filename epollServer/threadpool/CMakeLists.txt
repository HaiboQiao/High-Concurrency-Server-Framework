aux_source_directory(. DIR_HELLO_SRCS)
include_directories(${PROJECT_SOURCE_DIR}/base/cMemory)
include_directories(${PROJECT_SOURCE_DIR}/base/cLock)
include_directories(${PROJECT_SOURCE_DIR}/epollServer)

add_library(threadpool ${DIR_HELLO_SRCS})
target_link_libraries(threadpool PUBLIC epollServer)
