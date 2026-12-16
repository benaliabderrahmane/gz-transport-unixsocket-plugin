cmake_minimum_required(VERSION 3.22.1)
project(gz-transport-unixsocket CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_VISIBILITY_PRESET hidden)
if (NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()

# The only file that the plugin needs from gz-transport.
find_path(GZ_TRANSPORT_INCLUDE_DIR gz/transport/TransportPlugin.hh
  PATH_SUFFIXES gz/transport16 REQUIRED)
find_package(Threads REQUIRED)

# These sources compile unmodified. compat/ stands in for the few ROS headers
# that they include.
set(RMW_UDS_SRC
  ${PROJECT_SOURCE_DIR}/third_party/rmw_unix_socket_cpp/rmw_unix_socket_cpp/src)
if (NOT EXISTS ${RMW_UDS_SRC}/transport.cpp)
  message(FATAL_ERROR "Run 'git submodule update --init' first")
endif()

add_library(gz-transport-unixsocket SHARED
  src/plugin.cc
  src/UdsTransport.cc
  compat/private_shm_open.cc
  compat/serialization_stubs.cc
  ${RMW_UDS_SRC}/registry.cpp
  ${RMW_UDS_SRC}/shm_transport.cpp
  ${RMW_UDS_SRC}/transport.cpp)
target_include_directories(gz-transport-unixsocket PRIVATE
  ${GZ_TRANSPORT_INCLUDE_DIR} ${RMW_UDS_SRC} compat)
# rmw_uds: another name than in rmw_unix_socket_cpp, which can be in the same
# process. shm_open: see compat/private_shm_open.cc.
target_compile_definitions(gz-transport-unixsocket PRIVATE
  rmw_uds=gz_rmw_uds shm_open=gz_uds_shm_open)
target_link_libraries(gz-transport-unixsocket PRIVATE Threads::Threads rt)
install(TARGETS gz-transport-unixsocket LIBRARY DESTINATION lib)

enable_testing()
add_executable(plugin_test test/plugin_test.cc)
target_include_directories(plugin_test PRIVATE ${GZ_TRANSPORT_INCLUDE_DIR})
target_link_libraries(plugin_test PRIVATE gz-transport-unixsocket
  Threads::Threads)
add_test(NAME plugin_test COMMAND plugin_test)
