// Stand-in for the ROS header of the same
// name, so rmw_unix_socket_cpp's transport sources (third_party/
// rmw_unix_socket_cpp) compile unmodified without ROS. Only what those
// sources use is declared.
#ifndef GZ_UDS_COMPAT_RMW_EVENT_CALLBACK_TYPE_H_
#define GZ_UDS_COMPAT_RMW_EVENT_CALLBACK_TYPE_H_
#include <cstddef>
typedef void (*rmw_event_callback_t)(const void * user_data, size_t number_of_events);
#endif
