project(lz4 VERSION 1.10.0 LANGUAGES C)

add_library(${PROJECT_NAME} OBJECT src/lz4.c)
add_library("thirdparty::${PROJECT_NAME}" ALIAS ${PROJECT_NAME})
target_include_directories(
  ${PROJECT_NAME}
  PUBLIC ${PROJECT_SOURCE_DIR}/include
  PRIVATE ${PROJECT_SOURCE_DIR}/include/lz4
)
