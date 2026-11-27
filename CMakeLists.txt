cmake_minimum_required(VERSION 3.20...3.31)
project(
  vlink-viz-proxy
  VERSION 1.0.0
  LANGUAGES CXX
)

include(GNUInstallDirs)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/output/bin)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE "Release")
endif()

find_package(vlink CONFIG REQUIRED COMPONENTS ALL)
find_package(vlink-proxy_server CONFIG REQUIRED)

add_subdirectory(thirdparty/asio)
add_subdirectory(thirdparty/websocketpp)
add_subdirectory(thirdparty/json)
add_subdirectory(thirdparty/argparse)

option(ENABLE_LZ4 "Enable lossless LZ4 camera and point cloud transport" ON)
if(ENABLE_LZ4)
  add_subdirectory(thirdparty/lz4)
endif()

option(ENABLE_FFMPEG "Enable FFmpeg camera decoding on the proxy (nv12 video transport)" ON)
if(ENABLE_FFMPEG)
  list(APPEND CMAKE_MODULE_PATH ${PROJECT_SOURCE_DIR}/cmake/modules)
  find_package(FFmpeg REQUIRED COMPONENTS AVCODEC AVFILTER AVUTIL SWSCALE)
endif()

file(GLOB_RECURSE PROJECT_HDRS CONFIGURE_DEPENDS ${PROJECT_SOURCE_DIR}/src/*.h)
file(GLOB_RECURSE PROJECT_SRCS CONFIGURE_DEPENDS ${PROJECT_SOURCE_DIR}/src/*.cc)
add_executable(${PROJECT_NAME} ${PROJECT_HDRS} ${PROJECT_SRCS})
target_link_libraries(
  ${PROJECT_NAME}
  PRIVATE vlink::vlink
          vlink::all
          vlink::proxy_server
          Threads::Threads
          thirdparty::asio
          thirdparty::argparse
          thirdparty::websocketpp
          thirdparty::json
)
target_compile_definitions(${PROJECT_NAME} PRIVATE VVP_VERSION="${PROJECT_VERSION}")
target_compile_definitions(${PROJECT_NAME} PRIVATE VVP_ENABLE_LZ4=$<BOOL:${ENABLE_LZ4}>)
if(ENABLE_LZ4)
  target_link_libraries(${PROJECT_NAME} PRIVATE thirdparty::lz4)
  install(FILES thirdparty/lz4/LICENSE DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/licenses/${PROJECT_NAME}/lz4)
endif()
target_compile_definitions(${PROJECT_NAME} PRIVATE VVP_ENABLE_FFMPEG=$<BOOL:${ENABLE_FFMPEG}>)
if(ENABLE_FFMPEG)
  target_include_directories(${PROJECT_NAME} PRIVATE ${FFMPEG_INCLUDE_DIRS})
  target_link_libraries(${PROJECT_NAME} PRIVATE ${FFMPEG_LIBRARIES})
endif()

install(TARGETS ${PROJECT_NAME} RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
if(EXISTS ${PROJECT_SOURCE_DIR}/etc)
  install(DIRECTORY ${PROJECT_SOURCE_DIR}/etc/ DESTINATION ${CMAKE_INSTALL_SYSCONFDIR}/${PROJECT_NAME})
endif()
