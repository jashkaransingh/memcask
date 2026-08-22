cmake_minimum_required(VERSION 3.16)
project(memcask CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()

find_package(Threads REQUIRED)

# Everything except main() lives here so the tests and the benchmark client
# can link against the same objects the server runs.
add_library(memcask_core STATIC
  src/net.cpp
  src/poller.cpp
  src/protocol.cpp
  src/commands.cpp
  src/replication.cpp
  src/server.cpp
)
target_include_directories(memcask_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_options(memcask_core PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(memcask_core PUBLIC Threads::Threads)

add_executable(memcask src/main.cpp)
target_link_libraries(memcask PRIVATE memcask_core)
target_compile_options(memcask PRIVATE -Wall -Wextra -Wpedantic)

add_executable(loadgen bench/loadgen.cpp)
target_link_libraries(loadgen PRIVATE memcask_core)
target_compile_options(loadgen PRIVATE -Wall -Wextra -Wpedantic)

enable_testing()

file(GLOB MEMCASK_TESTS ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_*.cpp)
foreach(test_src ${MEMCASK_TESTS})
  get_filename_component(test_name ${test_src} NAME_WE)
  add_executable(${test_name} ${test_src})
  target_include_directories(${test_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests)
  target_link_libraries(${test_name} PRIVATE memcask_core)
  target_compile_options(${test_name} PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME ${test_name} COMMAND ${test_name})
endforeach()
