cmake_minimum_required(VERSION 3.12)

project(fasttick VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_executable(fasttick
    src/main.cpp
)

target_include_directories(fasttick PRIVATE include)
target_compile_options(fasttick PRIVATE -O2 -Wall -Wextra -Wpedantic)
target_link_libraries(fasttick PRIVATE Threads::Threads)
