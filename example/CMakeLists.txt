# Standalone consumer project built against an INSTALLED tributary package.
#
# Usage:
#   cmake -S . -B build-install -DTRIBUTARY_BUILD_TESTS=OFF -DTRIBUTARY_BUILD_BENCH=OFF
#   cmake --install build-install --prefix /tmp/tributary-prefix
#   cmake -S example -B build-example -DCMAKE_PREFIX_PATH=/tmp/tributary-prefix
#   cmake --build build-example
#   ./build-example/tributary_example

cmake_minimum_required(VERSION 3.20)
project(tributary_example LANGUAGES CXX)

find_package(tributary CONFIG REQUIRED)

add_executable(tributary_example main.cpp)
target_link_libraries(tributary_example PRIVATE tributary::tributary)
