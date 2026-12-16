// Link-time stand-ins for the CDR functions of
// rmw_unix_socket_cpp's serialization.cpp. transport.cpp references them from
// shm_serialize_prepare_send(), which serializes ROS messages and is never
// called by gz-transport (it serializes protobuf into shm_stage_reserve()).
#include <cstddef>
#include <cstdint>

#include "serialization.hpp"

namespace rmw_uds
{
bool serialized_size(const void *, const message_type_support_callbacks_t *,
  size_t &)
{
  return false;
}

bool serialize_into(const void *, const message_type_support_callbacks_t *,
  uint8_t *, size_t, size_t &)
{
  return false;
}
}  // namespace rmw_uds
