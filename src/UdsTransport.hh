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

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "gz/transport/TransportPlugin.hh"

// rmw_unix_socket_cpp
#include "registry.hpp"
#include "shm_transport.hpp"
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

/// \brief A socket to send to, and the one to send from.
struct UdsDest
{
  sockaddr_un addr;
  std::shared_ptr<UdsFd> from;
};

/// \brief A request or a response.
struct UdsServiceMsg
{
  UdsDest dest;
  rmw_uds::WireHeader hdr;
  /// \brief Empty if the frame is in the memfd.
  std::string frame;
  std::shared_ptr<UdsFd> memfd;
};

struct UdsPublisher
{
  std::string topic;
  std::string msgType;
  int32_t slot = -1;
  /// \brief What comes before the message in a frame.
  std::string prefix;

  /// \brief Guards what follows.
  std::mutex mutex;
  rmw_uds::ShmRingWriter ring;
  /// \brief Where the message of the reserved ring record goes, or null.
  std::atomic<const char *> staged{nullptr};
  std::size_t stagedLen = 0;
  /// \brief The receivers, for this registry generation and message type.
  std::vector<UdsDest> dests;
  uint64_t destsGen = UINT64_MAX;
  std::string destsType;
};

/// \brief One instance per process, never destroyed. The functions do what
/// TransportPlugin.hh says.
class UdsTransport
{
  public: bool Init(const char *_processUuid, const gz_transport_host *_host);

  public: std::unique_ptr<UdsPublisher> AddPublisher(const std::string &_topic,
    const std::string &_type, const std::string &_nodeUuid);

  public: void RemovePublisher(std::unique_ptr<UdsPublisher> _pub);

  /// \brief Reserve a ring record for a large message. The publisher stays
  /// locked until Publish() or ReturnLoan().
  /// \return Where the message goes, or null if it is small.
  public: char *Loan(UdsPublisher &_pub, const std::string &_prefix,
    std::size_t _size);

  public: void ReturnLoan(UdsPublisher &_pub);

  public: bool Publish(UdsPublisher &_pub, const std::string &_type,
    const char *_data, std::size_t _size);

  public: bool SetSubscription(const std::string &_topic,
    const std::set<std::string> &_types);

  public: bool AdvertiseService(const std::string &_service,
    const std::string &_types, const std::string &_nodeUuid);

  public: void UnadvertiseService(const std::string &_service,
    const std::string &_nodeUuid);

  public: bool SendRequest(const gz_transport_request &_request);

  public: bool SendResponse(const gz_transport_request &_request, bool _result,
    const char *_data, std::size_t _size);

  /// \brief A socket to receive from, and its registry slot.
  private: struct Endpoint : UdsFd
  {
    using UdsFd::UdsFd;
    std::string path;
    uint64_t id = 0;
    int32_t slot = -1;
    /// \brief True if it receives requests or responses.
    bool service = false;
  };
  private: using EndpointPtr = std::shared_ptr<Endpoint>;

  /// \brief Kind, name, process UUID, node UUID and type. The type of a
  /// service is "<request type> <response type>".
  private: using Entity =
    std::tuple<uint32_t, std::string, std::string, std::string, std::string>;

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
  private: bool SendService(const std::string &_path, uint8_t _kind,
    std::string _frame);

  /// \brief Send the waiting requests and responses.
  /// \return True if none is left.
  private: bool SendWaiting();

  private: void RxLoop();
  private: void Dispatch(uint8_t _kind, std::vector<uint8_t> &_payload,
    int _memfd);
  private: void WatchLoop();
  private: void SyncGraph();
  private: void Report(const Entity &_entity, bool _alive);

  private: pid_t pid = -1;
  private: std::string processUuid;
  private: const gz_transport_host *host = nullptr;
  private: std::atomic<bool> exit{false};

  /// \brief Names the shared files. Far above the ROS domains, to stay apart
  /// from the ROS 2 nodes that use rmw_unix_socket_cpp.
  private: std::size_t domain = 1000;
  private: rmw_uds::RegistryHeader *reg = nullptr;
  private: int epollFd = -1;

  /// \brief Guards the members up to oldRings.
  private: std::mutex epMutex;
  private: std::vector<int32_t> ownSlots;
  private: uint64_t nextId = 1;
  private: std::unordered_map<uint64_t, EndpointPtr> endpoints;
  /// \brief By topic, then by type.
  private: std::map<std::string, std::map<std::string, EndpointPtr>> topics;
  /// \brief By service and node UUID, then by types.
  private: std::map<std::pair<std::string, std::string>,
    std::map<std::string, EndpointPtr>> services;
  /// \brief Rings of removed publishers, with the time of removal: a
  /// subscriber may still have to read their last messages.
  private: std::vector<std::pair<std::chrono::steady_clock::time_point,
    rmw_uds::ShmRingWriter>> oldRings;

  /// \brief Receives the responses.
  private: EndpointPtr inbox;
  private: EndpointPtr doorbell;

  /// \brief Sockets to send from, by receiving process: what a process does
  /// not read fills the send buffer, and must only block itself.
  private: std::mutex sendersMutex;
  private: std::unordered_map<std::string, std::shared_ptr<UdsFd>> senders;

  private: std::mutex waitingMutex;
  private: std::list<UdsServiceMsg> waiting;

  /// \brief Only for RxLoop.
  private: rmw_uds::ShmReaderCache readerCache;

  /// \brief What the host knows. Only for WatchLoop, after Init().
  private: std::set<Entity> graph;
  private: uint64_t graphGen = UINT64_MAX;
};
}  // namespace gz_unixsocket
#endif
