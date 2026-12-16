// Copyright 2026 Abderahmane BENALI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The transport of rmw_unix_socket_cpp with the messages of gz-transport.
//
//  * Discovery: every publisher, subscription and service is a slot of a
//    registry in shared memory. A thread waits on a socket, the doorbell, that
//    the registry writes to after each change.
//  * Data: datagram sockets. A process has one per subscribed topic and type,
//    one per advertised service, and one for the responses that it gets.
//    Topic messages from 64 KiB go through a ring in shared memory, and only
//    their place in it goes through the socket. Requests and responses of that
//    size go in a memfd of their own, sent with the datagram.

#ifndef UDSTRANSPORT_HH_
#define UDSTRANSPORT_HH_

#include <sys/types.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "gz/transport/TransportPlugin.hh"

// rmw_unix_socket_cpp
#include "registry.hpp"
#include "types.hpp"

namespace gz_unixsocket
{
/// \brief A file descriptor, closed with its last user.
struct UdsFd
{
  explicit UdsFd(int _fd) : fd(_fd) {}
  UdsFd(const UdsFd &) = delete;
  UdsFd &operator=(const UdsFd &) = delete;
  ~UdsFd()
  {
    if (this->fd >= 0)
      close(this->fd);
  }
  const int fd;
};

/// \brief Shared memory for a message that is too large for a datagram. The
/// sender and the receivers each map it.
struct UdsBuffer : UdsFd
{
  struct Header
  {
    /// \brief Receivers that have not finished with the message.
    std::atomic<uint32_t> readers;
    uint64_t size;
  };

  explicit UdsBuffer(int _memfd);
  ~UdsBuffer();
  char *Data() const
  {
    return reinterpret_cast<char *>(this->header + 1);
  }

  /// \brief Null on error.
  Header *header = nullptr;
  /// \brief Space for a message.
  std::size_t capacity = 0;
};

/// \brief A message for one socket.
struct UdsMsg
{
  sockaddr_un addr;
  uint8_t kind;
  /// \brief The message, for all its receivers. Null if only buffer has it.
  std::shared_ptr<const std::string> frame;
  std::shared_ptr<UdsBuffer> buffer;
};

/// \brief A process to send to, and the socket to send from: what a process
/// does not read fills the send buffer, and must only block itself.
struct UdsPeer : UdsFd
{
  using UdsFd::UdsFd;
  std::mutex mutex;
  /// \brief What the process has no room for yet.
  std::deque<UdsMsg> waiting;
};

struct UdsDest
{
  sockaddr_un addr;
  std::shared_ptr<UdsPeer> peer;
};

class UdsTransport;

struct UdsPublisher : gz::transport::TransportPublisher
{
  explicit UdsPublisher(UdsTransport &_transport) : transport(_transport) {}
  ~UdsPublisher() override;

  bool Publish(const std::string &_type, std::size_t _size,
    const std::function<bool(char *)> &_write) override;

  UdsTransport &transport;
  std::string topic;
  int32_t slot = -1;

  /// \brief A buffer that no receiver reads any more, or a new one. Null on
  /// error.
  std::shared_ptr<UdsBuffer> FreeBuffer(std::size_t _size);

  /// \brief Guards what follows.
  std::mutex mutex;
  /// \brief Used again because new memory is slow.
  std::array<std::shared_ptr<UdsBuffer>, 4> buffers;
  std::size_t nextBuffer = 0;
  /// \brief The receivers, for this registry generation and message type.
  std::vector<UdsDest> dests;
  uint64_t destsGen = UINT64_MAX;
  std::string destsType;
};

/// \brief One instance per process, never destroyed. TransportPlugin.hh says
/// what the functions do.
class UdsTransport : public gz::transport::TransportPlugin
{
  public: bool Init(const std::string &_processUuid,
    gz::transport::TransportHost &_host) override;

  public: std::unique_ptr<gz::transport::TransportPublisher> Advertise(
    const std::string &_topic, const std::string &_type,
    const std::string &_nodeUuid) override;

  public: bool Subscribe(const std::string &_topic,
    const std::set<std::string> &_types) override;

  public: bool AdvertiseService(const std::string &_service,
    const std::string &_requestType, const std::string &_responseType,
    const std::string &_nodeUuid) override;

  public: void UnadvertiseService(const std::string &_service,
    const std::string &_nodeUuid) override;

  public: bool SendRequest(
    const gz::transport::TransportRequest &_request) override;

  private: friend UdsPublisher;

  /// \brief A socket to receive from, and its registry slot.
  private: struct Endpoint : UdsFd
  {
    using UdsFd::UdsFd;
    std::string path;
    uint64_t id = 0;
    int32_t slot = -1;
  };
  private: using EndpointPtr = std::shared_ptr<Endpoint>;

  /// \brief Kind, name, process UUID, node UUID, type, and an ID that changes
  /// if the entity is removed and added again. The type of a service is
  /// "<request type> <response type>".
  private: using Entity =
    std::tuple<gz::transport::TransportEntity::Kind, std::string, std::string,
      std::string, std::string, std::string>;

  /// \brief False in a forked child: all this belongs to its parent.
  private: bool OwnedByThisProcess() const;

  /// \brief Leave the registry, at the end of the process.
  private: void Shutdown();

  // These need epMutex.
  private: int32_t AddSlot(rmw_uds::RegistryEntryType _kind,
    const std::string &_name, const std::string &_nodeUuid,
    const std::string &_type, const std::string &_path);
  private: void ReleaseSlot(int32_t _slot);
  private: EndpointPtr AddEndpoint(const char *_prefix,
    rmw_uds::RegistryEntryType _kind, const std::string &_name,
    const std::string &_nodeUuid, const std::string &_type);
  private: void CloseEndpoint(const Endpoint &_ep);

  private: UdsDest MakeDest(const std::string &_path);
  private: void RefreshDests(UdsPublisher &_pub, const std::string &_type);

  /// \brief Send a message, now or when the receiver has room for it.
  /// \return False if it is lost.
  private: bool Send(UdsPeer &_peer, UdsMsg &_msg);
  private: bool SendService(const std::string &_path, uint8_t _kind,
    std::string _frame);

  /// \brief Send what waits.
  /// \return True if nothing is left.
  private: bool SendWaiting();

  private: void RxLoop();
  private: void Dispatch(uint8_t _kind, std::string_view _frame);
  private: void WatchLoop();
  private: void SyncGraph();
  private: void Report(const Entity &_entity, bool _alive);

  private: pid_t pid = -1;
  private: std::string processUuid;
  private: gz::transport::TransportHost *host = nullptr;
  private: std::atomic<bool> exit{false};

  /// \brief Names the shared files. Far above the ROS domains, to stay apart
  /// from the ROS 2 nodes that use rmw_unix_socket_cpp.
  private: std::size_t domain = 1000;
  private: rmw_uds::RegistryHeader *reg = nullptr;
  private: int epollFd = -1;

  /// \brief Guards the members up to services.
  private: std::mutex epMutex;
  private: std::vector<int32_t> ownSlots;
  private: uint64_t nextId = 1;
  private: std::unordered_map<uint64_t, EndpointPtr> endpoints;
  /// \brief By topic, then by type.
  private: std::map<std::string, std::map<std::string, EndpointPtr>> topics;
  /// \brief By service and node UUID.
  private: std::map<std::pair<std::string, std::string>, EndpointPtr> services;

  /// \brief Receives the responses.
  private: EndpointPtr inbox;
  private: EndpointPtr doorbell;

  private: std::mutex peersMutex;
  private: std::unordered_map<std::string, std::shared_ptr<UdsPeer>> peers;

  /// \brief What the host knows. Only for WatchLoop, after Init().
  private: std::set<Entity> graph;
  private: uint64_t graphGen = UINT64_MAX;
};
}  // namespace gz_unixsocket
#endif
