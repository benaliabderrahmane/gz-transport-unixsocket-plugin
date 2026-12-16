// Stand-in for the ROS header of the same
// name, so rmw_unix_socket_cpp's transport sources (third_party/
// rmw_unix_socket_cpp) compile unmodified without ROS. Only what those
// sources use is declared.
#ifndef GZ_UDS_COMPAT_RMW_TYPES_H_
#define GZ_UDS_COMPAT_RMW_TYPES_H_

#include <cstddef>

#define RMW_GID_STORAGE_SIZE 16u

typedef int rmw_qos_reliability_policy_e;
typedef int rmw_qos_durability_policy_e;
typedef int rmw_qos_history_policy_e;

typedef struct rmw_qos_profile_s
{
  rmw_qos_history_policy_e history;
  size_t depth;
  rmw_qos_reliability_policy_e reliability;
  rmw_qos_durability_policy_e durability;
} rmw_qos_profile_t;

typedef struct rmw_context_s rmw_context_t;
typedef struct rmw_guard_condition_s rmw_guard_condition_t;
typedef struct rmw_subscription_options_s rmw_subscription_options_t;

#endif
