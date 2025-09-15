# 导入 boost 库
find_package(Boost REQUIRED COMPONENTS context coroutine)
# 导入线程库
find_package(Threads REQUIRED)

include_directories(
    ${Boost_INCLUDE_DIRS}
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

include_directories(${CMAKE_SOURCE_DIR}/include)

file(GLOB SRC_FILES
    ${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp
)

add_library(mycoroutine STATIC ${SRC_FILES})

target_link_libraries(mycoroutine
    PUBLIC
        Boost::context
        Boost::coroutine
        Threads::Threads
)

