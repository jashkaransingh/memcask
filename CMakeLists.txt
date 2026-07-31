cmake_minimum_required(VERSION 3.16)
project(memcask CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(memcask src/main.cpp)

# Headers under include/ are design stubs today; they carry no definitions yet,
# but the include path is wired up so they can be filled in without churn.
target_include_directories(memcask PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)

target_compile_options(memcask PRIVATE -Wall -Wextra)
