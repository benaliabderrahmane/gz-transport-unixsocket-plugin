// Stand-in for the ROS header of the same
// name, so rmw_unix_socket_cpp's transport sources (third_party/
// rmw_unix_socket_cpp) compile unmodified without ROS. Only what those
// sources use is declared.
#ifndef GZ_UDS_COMPAT_ROSIDL_MESSAGE_TYPE_SUPPORT_STRUCT_H_
#define GZ_UDS_COMPAT_ROSIDL_MESSAGE_TYPE_SUPPORT_STRUCT_H_
typedef struct rosidl_message_type_support_t rosidl_message_type_support_t;
#endif
