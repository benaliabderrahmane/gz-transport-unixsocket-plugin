// Stand-in for the ROS header of the same
// name, so rmw_unix_socket_cpp's transport sources (third_party/
// rmw_unix_socket_cpp) compile unmodified without ROS. Only what those
// sources use is declared.
#ifndef GZ_UDS_COMPAT_ROSIDL_TYPESUPPORT_FASTRTPS_CPP_MESSAGE_TYPE_SUPPORT_H_
#define GZ_UDS_COMPAT_ROSIDL_TYPESUPPORT_FASTRTPS_CPP_MESSAGE_TYPE_SUPPORT_H_
// The real header brings in the rosidl message type support struct too.
#include "rosidl_runtime_c/message_type_support_struct.h"
typedef struct message_type_support_callbacks_t message_type_support_callbacks_t;
#endif
