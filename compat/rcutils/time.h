// Stand-in for the ROS header of the same
// name, so rmw_unix_socket_cpp's transport sources (third_party/
// rmw_unix_socket_cpp) compile unmodified without ROS. Only what those
// sources use is declared.
#ifndef GZ_UDS_COMPAT_RCUTILS_TIME_H_
#define GZ_UDS_COMPAT_RCUTILS_TIME_H_
#define RCUTILS_STEADY_TIME 0
#endif
