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

#include "UdsTransport.hh"

#include <linux/sockios.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <initializer_list>
#include <iterator>
#include <string_view>
#include <thread>
#include <unordered_set>

#include <gz/plugin/Register.hh>

#include "logging.hpp"
#include "transport.hpp"

using namespace gz::transport;

namespace gz_unixsocket
{
namespace
{
// First byte of a datagram. The frame follows, or is in a memfd.
constexpr uint8_t kTopicMsg = 0;
constexpr uint8_t kRequest = 1;
constexpr uint8_t kResponse = 2;

// Type of a subscriber that takes every type.
const char kGenericType[] = "google.protobuf.Message";

// Larger frames travel in a memfd.
constexpr std::size_t kMaxInline = 64 * 1024;

// Messages of topics that wait for a process, as ZeroMQ does by default.
constexpr std::size_t kMaxWaiting = 1000;

// Send no memfd to a process with this much to read, which is about 80
// datagrams. Linux limits the file descriptors on their way per user, with all
// the programs together.
constexpr int kMaxUnread = 64 * 1024;

/// \brief Start a frame: u16 field count, then each field as u16 length and
/// bytes. The protobuf message comes after it.
std::string EncodePrefix(std::initializer_list<std::string_view> _fields)
{
  std::string out;
  auto number = [&out](std::size_t _n)
  {
    const uint16_t n = static_cast<uint16_t>(_n);
    out.append(reinterpret_cast<const char *>(&n), sizeof(n));
  };
  number(_fields.size());
  for (const auto &field : _fields)
  {
    number(field.size());
    out.append(field);
  }
  return out;
}

/// \brief Read the fields of a frame.
/// \param[in,out] _frame In: the frame. Out: the protobuf message.
bool DecodePrefix(std::string_view &_frame, std::string *_fields,
  uint16_t _want)
{
  auto number = [&_frame](uint16_t &_n)
  {
    if (_frame.size() < sizeof(_n))
      return false;
    std::memcpy(&_n, _frame.data(), sizeof(_n));
    _frame.remove_prefix(sizeof(_n));
    return true;
  };
  uint16_t count;
  if (!number(count) || count != _want)
    return false;
  for (uint16_t i = 0; i < count; ++i)
  {
    uint16_t len;
    if (!number(len) || len > _frame.size())
      return false;
    _fields[i] = _frame.substr(0, len);
    _frame.remove_prefix(len);
  }
  return true;
}

/// \brief The process that owns a socket, from its path
/// (".../<prefix>_<pid>_<id>.sock", see rmw_uds::make_socket_path).
std::string ProcessOf(const std::string &_path)
{
  const auto begin = _path.find('_', _path.rfind('/')) + 1;
  return _path.substr(begin, _path.rfind('_') - begin);
}

sockaddr_un MakeAddr(const std::string &_path)
{
  sockaddr_un addr = {};
  addr.sun_family = AF_UNIX;
  _path.copy(addr.sun_path, sizeof(addr.sun_path) - 1);
  return addr;
}

/// \return Null if there is no memory or file descriptor for a new buffer.
std::shared_ptr<UdsBuffer> MakeBuffer(std::size_t _size)
{
  const int fd = memfd_create("gz-transport", MFD_CLOEXEC);
  const std::size_t size = sizeof(UdsBuffer::Header) + _size;
  const bool ok = fd >= 0 && ftruncate(fd, static_cast<off_t>(size)) == 0;
  auto buffer = std::make_shared<UdsBuffer>(fd);
  return ok && buffer->header ? buffer : nullptr;
}

/// \brief Try to send a message.
/// \return 0 or the errno.
int TrySend(int _from, UdsMsg &_msg)
{
  struct iovec iov[2] = {{&_msg.kind, sizeof(_msg.kind)}, {}};
  msghdr m = {};
  m.msg_name = &_msg.addr;
  m.msg_namelen = sizeof(_msg.addr);
  m.msg_iov = iov;
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))] = {};
  if (!_msg.buffer && _msg.frame->size() <= kMaxInline)
  {
    iov[1] = {const_cast<char *>(_msg.frame->data()), _msg.frame->size()};
    m.msg_iovlen = 2;
  }
  else
  {
    int unread = 0;
    if (ioctl(_from, SIOCOUTQ, &unread) == 0 && unread > kMaxUnread)
      return EAGAIN;
    if (!_msg.buffer)
    {
      _msg.buffer = MakeBuffer(_msg.frame->size());
      if (!_msg.buffer)
        return ENOBUFS;
      _msg.buffer->header->size = _msg.frame->size();
      _msg.frame->copy(_msg.buffer->Data(), _msg.frame->size());
    }
    m.msg_iovlen = 1;
    m.msg_control = control;
    m.msg_controllen = sizeof(control);
    cmsghdr *c = CMSG_FIRSTHDR(&m);
    c->cmsg_level = SOL_SOCKET;
    c->cmsg_type = SCM_RIGHTS;
    c->cmsg_len = CMSG_LEN(sizeof(int));
    std::memcpy(CMSG_DATA(c), &_msg.buffer->fd, sizeof(int));
    ++_msg.buffer->header->readers;
  }
  while (sendmsg(_from, &m, MSG_NOSIGNAL | MSG_DONTWAIT) < 0)
  {
    const int err = errno;
    if (err == EINTR)
      continue;
    if (_msg.buffer)
      --_msg.buffer->header->readers;
    return err;
  }
  return 0;
}

/// \brief True if the receiver is gone. Not worth a message: the next graph
/// change removes it.
bool IsGone(int _err)
{
  return _err == ENOENT || _err == ECONNREFUSED;
}

/// \brief True if the same send can work later.
bool IsFull(int _err)
{
  return _err == EAGAIN || _err == ENOBUFS || _err == ETOOMANYREFS;
}

/// \brief Keep other users out of the registry and of the socket folder.
/// \return False if one of them can change these, or may have opened the
/// registry when it could: it has the paths of sockets to delete, which could
/// then be any file of this user.
bool MakePrivate(int _registry, const std::string &_dir)
{
  const uid_t me = geteuid();
  const std::string top = _dir.substr(0, _dir.rfind('/'));
  struct stat st;
  return fstat(_registry, &st) == 0 && st.st_uid == me &&
    !(st.st_mode & 022) && fchmod(_registry, 0600) == 0 &&
    // Other users can have sockets in the top folder, but not move ours.
    lstat(top.c_str(), &st) == 0 && S_ISDIR(st.st_mode) &&
    (st.st_uid == me || st.st_uid == 0) &&
    (!(st.st_mode & 022) || (st.st_mode & S_ISVTX) ||
     chmod(top.c_str(), (st.st_mode & 07777) | S_ISVTX) == 0) &&
    lstat(_dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode) && st.st_uid == me &&
    chmod(_dir.c_str(), 0700) == 0;
}
}  // namespace

//////////////////////////////////////////////////
UdsBuffer::UdsBuffer(int _memfd) : UdsFd(_memfd)
{
  struct stat st;
  if (fstat(_memfd, &st) != 0 ||
      st.st_size < static_cast<off_t>(sizeof(Header)))
  {
    return;
  }
  const std::size_t size = static_cast<std::size_t>(st.st_size);
  void *memory = mmap(nullptr, size, PROT_READ | PROT_WRITE,
    MAP_SHARED | MAP_POPULATE, _memfd, 0);
  if (memory == MAP_FAILED)
    return;
  this->header = static_cast<Header *>(memory);
  this->capacity = size - sizeof(Header);
}

//////////////////////////////////////////////////
UdsBuffer::~UdsBuffer()
{
  if (this->header)
    munmap(this->header, sizeof(Header) + this->capacity);
}

//////////////////////////////////////////////////
bool UdsTransport::Init(const std::string &_processUuid, TransportHost &_host)
{
  this->pid = getpid();
  this->processUuid = _processUuid;
  this->host = &_host;
  if (const char *value = std::getenv("GZ_TRANSPORT_UDS_DOMAIN"))
  {
    char *end = nullptr;
    const auto number = std::strtoull(value, &end, 10);
    if (*value && !*end)
      this->domain = number;
  }

  void *registry = nullptr;
  std::size_t size = 0;
  const int fd = rmw_uds::registry_open(this->domain, &registry, &size);
  if (fd < 0)
  {
    RMW_UDS_LOG_ERROR("cannot open the shared-memory registry for domain %zu",
      this->domain);
    return false;
  }
  if (!MakePrivate(fd, rmw_uds::ensure_socket_dir(this->domain)))
  {
    RMW_UDS_LOG_ERROR("other users can change /dev/shm/ros2_uds_%zu or "
      "/tmp/ros2_uds/%zu: delete them when no process uses them, or set "
      "another GZ_TRANSPORT_UDS_DOMAIN", this->domain, this->domain);
    return false;
  }
  this->reg = rmw_uds::registry_header(registry);
  rmw_uds::registry_cleanup_stale(this->reg);
  rmw_uds::cleanup_orphan_socket_files(this->domain);

  this->epollFd = epoll_create1(EPOLL_CLOEXEC);
  if (this->epollFd < 0)
    return false;
  {
    std::lock_guard<std::mutex> lk(this->epMutex);
    this->inbox = this->AddEndpoint("cli", rmw_uds::ENTRY_CLIENT, "", "", "");
    const std::string path = rmw_uds::make_socket_path(this->domain, "bell");
    this->doorbell =
      std::make_shared<Endpoint>(rmw_uds::create_bound_socket(path));
    this->doorbell->path = path;
    if (!this->inbox || this->doorbell->fd < 0 ||
        this->AddSlot(rmw_uds::ENTRY_DOORBELL, "", "", "", path) < 0)
    {
      return false;
    }
  }

  // So that the others see this process leave right away.
  static UdsTransport *instance;
  instance = this;
  std::atexit([] {instance->Shutdown();});

  // A short process (gz topic -l) must see every topic from its first call.
  this->SyncGraph();

  // Never joined, as the threads of ZeroMQ: at the end of the process, others
  // may still run user code.
  std::thread(&UdsTransport::RxLoop, this).detach();
  std::thread(&UdsTransport::WatchLoop, this).detach();
  return true;
}

//////////////////////////////////////////////////
bool UdsTransport::OwnedByThisProcess() const
{
  return this->pid == getpid();
}

//////////////////////////////////////////////////
void UdsTransport::Shutdown()
{
  if (!this->OwnedByThisProcess())
    return;
  this->exit = true;
  std::lock_guard<std::mutex> lk(this->epMutex);
  for (const int32_t slot : this->ownSlots)
    rmw_uds::registry_remove(this->reg, slot);
  this->ownSlots.clear();
}

//////////////////////////////////////////////////
int32_t UdsTransport::AddSlot(rmw_uds::RegistryEntryType _kind,
  const std::string &_name, const std::string &_nodeUuid,
  const std::string &_type, const std::string &_path)
{
  rmw_uds::RegistryEntry e;
  std::memset(&e, 0, sizeof(e));
  if (_name.size() >= sizeof(e.topic_name) ||
      _type.size() >= sizeof(e.type_name) ||
      _path.size() >= sizeof(e.socket_path) ||
      _nodeUuid.size() >= sizeof(e.node_name) ||
      this->processUuid.size() >= sizeof(e.node_namespace))
  {
    RMW_UDS_LOG_ERROR("name too long for a registry slot: [%s]",
      _name.c_str());
    return -1;
  }
  static uint32_t counter = 0;
  ++counter;
  e.type = _kind;
  e.pid = this->pid;
  std::memcpy(e.gid, &this->pid, sizeof(this->pid));
  std::memcpy(e.gid + sizeof(this->pid), &counter, sizeof(counter));
  std::memcpy(e.node_name, _nodeUuid.data(), _nodeUuid.size());
  std::memcpy(e.node_namespace, this->processUuid.data(),
    this->processUuid.size());
  std::memcpy(e.topic_name, _name.data(), _name.size());
  std::memcpy(e.type_name, _type.data(), _type.size());
  std::memcpy(e.socket_path, _path.data(), _path.size());
  const int32_t slot = rmw_uds::registry_add(this->reg, e);
  if (slot < 0)
    RMW_UDS_LOG_ERROR("registry full, cannot register [%s]", _name.c_str());
  else
    this->ownSlots.push_back(slot);
  return slot;
}

//////////////////////////////////////////////////
void UdsTransport::ReleaseSlot(int32_t _slot)
{
  // Shutdown() already released the slots that are not in ownSlots any more:
  // they can belong to another process now.
  const auto it =
    std::find(this->ownSlots.begin(), this->ownSlots.end(), _slot);
  if (it == this->ownSlots.end())
    return;
  rmw_uds::registry_remove(this->reg, _slot);
  this->ownSlots.erase(it);
}

//////////////////////////////////////////////////
UdsTransport::EndpointPtr UdsTransport::AddEndpoint(const char *_prefix,
  rmw_uds::RegistryEntryType _kind, const std::string &_name,
  const std::string &_nodeUuid, const std::string &_type)
{
  const std::string path = rmw_uds::make_socket_path(this->domain, _prefix);
  auto ep = std::make_shared<Endpoint>(rmw_uds::create_bound_socket(path));
  if (ep->fd < 0)
    return nullptr;
  ep->path = path;
  ep->id = this->nextId++;
  epoll_event ev = {};
  ev.events = EPOLLIN;
  ev.data.u64 = ep->id;
  // Receive before the others can see it.
  if (epoll_ctl(this->epollFd, EPOLL_CTL_ADD, ep->fd, &ev) == 0)
  {
    this->endpoints[ep->id] = ep;
    ep->slot = this->AddSlot(_kind, _name, _nodeUuid, _type, path);
    if (ep->slot >= 0)
      return ep;
    this->CloseEndpoint(*ep);
  }
  unlink(path.c_str());
  return nullptr;
}

//////////////////////////////////////////////////
void UdsTransport::CloseEndpoint(const Endpoint &_ep)
{
  // This also deletes the socket file. The file descriptor closes when RxLoop
  // has finished with it.
  this->ReleaseSlot(_ep.slot);
  epoll_ctl(this->epollFd, EPOLL_CTL_DEL, _ep.fd, nullptr);
  this->endpoints.erase(_ep.id);
}

//////////////////////////////////////////////////
std::unique_ptr<TransportPublisher> UdsTransport::Advertise(
  const std::string &_topic, const std::string &_type,
  const std::string &_nodeUuid)
{
  std::lock_guard<std::mutex> lk(this->epMutex);
  const int32_t slot =
    this->AddSlot(rmw_uds::ENTRY_PUBLISHER, _topic, _nodeUuid, _type, "");
  if (slot < 0)
    return nullptr;
  auto pub = std::make_unique<UdsPublisher>(*this);
  pub->topic = _topic;
  pub->slot = slot;
  return pub;
}

//////////////////////////////////////////////////
UdsPublisher::~UdsPublisher()
{
  if (!this->transport.OwnedByThisProcess())
    return;
  std::lock_guard<std::mutex> lk(this->transport.epMutex);
  this->transport.ReleaseSlot(this->slot);
}

//////////////////////////////////////////////////
UdsDest UdsTransport::MakeDest(const std::string &_path)
{
  std::lock_guard<std::mutex> lk(this->peersMutex);
  auto &peer = this->peers[ProcessOf(_path)];
  if (!peer)
    peer = std::make_shared<UdsPeer>(rmw_uds::create_send_socket());
  return {MakeAddr(_path), peer};
}

//////////////////////////////////////////////////
void UdsTransport::RefreshDests(UdsPublisher &_pub, const std::string &_type)
{
  const uint64_t gen = rmw_uds::registry_generation(this->reg);
  if (gen == _pub.destsGen && _type == _pub.destsType)
    return;
  _pub.dests.clear();
  std::unordered_set<std::string> seen;
  for (const auto &s : rmw_uds::registry_query(this->reg,
         rmw_uds::ENTRY_SUBSCRIPTION, _pub.topic.c_str(), nullptr, nullptr))
  {
    // gz-transport itself serves the subscribers of this process.
    if (s.node_namespace == this->processUuid ||
        (s.type_name != _type && s.type_name != kGenericType))
    {
      continue;
    }
    // One copy per process: it has a socket per type, and gives a message to
    // all its subscribers whichever socket received it.
    if (seen.insert(s.node_namespace).second)
      _pub.dests.push_back(this->MakeDest(s.socket_path));
  }
  _pub.destsGen = gen;
  _pub.destsType = _type;
}

//////////////////////////////////////////////////
std::shared_ptr<UdsBuffer> UdsPublisher::FreeBuffer(std::size_t _size)
{
  for (const auto &buffer : this->buffers)
  {
    if (buffer && buffer->capacity >= _size && buffer->header->readers == 0)
      return buffer;
  }
  // The receivers keep the memory of the one that this replaces.
  auto &buffer = this->buffers[this->nextBuffer++ % this->buffers.size()];
  buffer = MakeBuffer(_size);
  return buffer;
}

//////////////////////////////////////////////////
bool UdsPublisher::Publish(const std::string &_type, std::size_t _size,
  const std::function<bool(char *)> &_write)
{
  const std::string prefix = EncodePrefix({this->topic, _type});
  const std::size_t size = prefix.size() + _size;
  std::lock_guard<std::mutex> lk(this->mutex);

  UdsMsg msg{{}, kTopicMsg, nullptr, nullptr};
  char *data;
  if (size > kMaxInline)
  {
    msg.buffer = this->FreeBuffer(size);
    if (!msg.buffer)
      return false;
    msg.buffer->header->size = size;
    data = msg.buffer->Data();
  }
  else
  {
    auto frame = std::make_shared<std::string>(size, '\0');
    data = frame->data();
    msg.frame = std::move(frame);
  }
  prefix.copy(data, prefix.size());
  if (!_write(data + prefix.size()))
    return false;

  this->transport.RefreshDests(*this, _type);
  for (const auto &dest : this->dests)
  {
    msg.addr = dest.addr;
    this->transport.Send(*dest.peer, msg);
  }
  return true;
}

//////////////////////////////////////////////////
bool UdsTransport::Subscribe(const std::string &_topic,
  const std::set<std::string> &_types)
{
  if (!this->OwnedByThisProcess())
    return false;
  std::lock_guard<std::mutex> lk(this->epMutex);
  auto &eps = this->topics[_topic];
  for (auto it = eps.begin(); it != eps.end();)
  {
    if (_types.count(it->first))
    {
      ++it;
      continue;
    }
    this->CloseEndpoint(*it->second);
    it = eps.erase(it);
  }
  bool ok = true;
  for (const auto &type : _types)
  {
    if (eps.count(type))
      continue;
    if (auto ep = this->AddEndpoint("sub", rmw_uds::ENTRY_SUBSCRIPTION, _topic,
          "", type))
      eps[type] = ep;
    else
      ok = false;
  }
  if (eps.empty())
    this->topics.erase(_topic);
  return ok;
}

//////////////////////////////////////////////////
bool UdsTransport::AdvertiseService(const std::string &_service,
  const std::string &_requestType, const std::string &_responseType,
  const std::string &_nodeUuid)
{
  std::lock_guard<std::mutex> lk(this->epMutex);
  auto ep = this->AddEndpoint("srv", rmw_uds::ENTRY_SERVICE, _service,
    _nodeUuid, _requestType + " " + _responseType);
  if (!ep)
    return false;
  this->services[{_service, _nodeUuid}] = ep;
  return true;
}

//////////////////////////////////////////////////
void UdsTransport::UnadvertiseService(const std::string &_service,
  const std::string &_nodeUuid)
{
  if (!this->OwnedByThisProcess())
    return;
  std::lock_guard<std::mutex> lk(this->epMutex);
  const auto it = this->services.find({_service, _nodeUuid});
  if (it == this->services.end())
    return;
  this->CloseEndpoint(*it->second);
  this->services.erase(it);
}

//////////////////////////////////////////////////
bool UdsTransport::SendRequest(const TransportRequest &_request)
{
  const std::string types = _request.requestType + " " + _request.responseType;
  for (const auto &s : rmw_uds::registry_query(this->reg,
         rmw_uds::ENTRY_SERVICE, _request.service.c_str(), nullptr, nullptr))
  {
    // The next one if this one has just crashed.
    if (s.type_name == types && s.node_namespace != this->processUuid &&
        this->SendService(s.socket_path, kRequest,
          EncodePrefix({_request.service, _request.requestType,
            _request.responseType, _request.nodeUuid, _request.requestUuid,
            this->inbox->path}) + _request.data))
    {
      return true;
    }
  }
  return false;
}

//////////////////////////////////////////////////
bool UdsTransport::SendService(const std::string &_path, uint8_t _kind,
  std::string _frame)
{
  const UdsDest dest = this->MakeDest(_path);
  UdsMsg msg{dest.addr, _kind,
    std::make_shared<std::string>(std::move(_frame)), nullptr};
  return this->Send(*dest.peer, msg);
}

//////////////////////////////////////////////////
bool UdsTransport::Send(UdsPeer &_peer, UdsMsg &_msg)
{
  std::lock_guard<std::mutex> lk(_peer.mutex);
  // Behind what already waits.
  const int err = _peer.waiting.empty() ? TrySend(_peer.fd, _msg) : EAGAIN;
  if (!err)
    return true;
  if (IsGone(err))
    return false;
  // Requests and responses are never lost.
  if (!IsFull(err) ||
      (_msg.kind == kTopicMsg && _peer.waiting.size() >= kMaxWaiting))
  {
    RMW_UDS_LOG_WARN_THROTTLE(1000, "message to '%s' lost: %s",
      _msg.addr.sun_path, std::strerror(err));
    return false;
  }
  // Without the buffer: each one needs a file descriptor.
  if (!_msg.frame)
  {
    _msg.frame = std::make_shared<std::string>(
      _msg.buffer->Data(), _msg.buffer->header->size);
  }
  _peer.waiting.push_back({_msg.addr, _msg.kind, _msg.frame, nullptr});
  if (_peer.waiting.size() == 1)
  {
    // Wake up WatchLoop.
    const sockaddr_un bell = MakeAddr(this->doorbell->path);
    sendto(this->doorbell->fd, "", 1, MSG_NOSIGNAL | MSG_DONTWAIT,
      reinterpret_cast<const sockaddr *>(&bell), sizeof(bell));
  }
  return true;
}

//////////////////////////////////////////////////
bool UdsTransport::SendWaiting()
{
  std::vector<std::shared_ptr<UdsPeer>> all;
  {
    std::lock_guard<std::mutex> lk(this->peersMutex);
    for (const auto &[process, peer] : this->peers)
      all.push_back(peer);
  }
  bool done = true;
  for (const auto &peer : all)
  {
    std::lock_guard<std::mutex> lk(peer->mutex);
    while (!peer->waiting.empty() &&
           !IsFull(TrySend(peer->fd, peer->waiting.front())))
    {
      peer->waiting.pop_front();
    }
    done = done && peer->waiting.empty();
  }
  return done;
}

//////////////////////////////////////////////////
void UdsTransport::RxLoop()
{
  epoll_event events[64];
  std::vector<char> buffer(kMaxInline);
  while (!this->exit)
  {
    const int n = epoll_wait(this->epollFd, events, 64, 200);
    for (int i = 0; i < n && !this->exit; ++i)
    {
      EndpointPtr ep;
      {
        std::lock_guard<std::mutex> lk(this->epMutex);
        const auto it = this->endpoints.find(events[i].data.u64);
        if (it == this->endpoints.end())
          continue;
        ep = it->second;
      }
      // One message per socket and round, so that messages of different topics
      // stay close to the order they were sent.
      uint8_t kind;
      struct iovec iov[2] = {
        {&kind, sizeof(kind)}, {buffer.data(), buffer.size()}};
      int fd = -1;
      alignas(cmsghdr) char control[CMSG_SPACE(sizeof(fd))];
      msghdr m = {};
      m.msg_iov = iov;
      m.msg_iovlen = 2;
      m.msg_control = control;
      m.msg_controllen = sizeof(control);
      const ssize_t size =
        recvmsg(ep->fd, &m, MSG_DONTWAIT | MSG_CMSG_CLOEXEC);
      if (size < 1)
        continue;
      const cmsghdr *c = CMSG_FIRSTHDR(&m);
      if (!c || c->cmsg_level != SOL_SOCKET || c->cmsg_type != SCM_RIGHTS)
      {
        this->Dispatch(kind,
          {buffer.data(), static_cast<std::size_t>(size) - 1});
        continue;
      }

      std::memcpy(&fd, CMSG_DATA(c), sizeof(fd));
      const UdsBuffer message(fd);
      if (!message.header || message.header->size > message.capacity)
        continue;
      this->Dispatch(kind, {message.Data(), message.header->size});
      --message.header->readers;
    }
  }
}

//////////////////////////////////////////////////
void UdsTransport::Dispatch(uint8_t _kind, std::string_view _frame)
{
  std::string f[6];
  if (_kind == kTopicMsg && DecodePrefix(_frame, f, 2))
  {
    this->host->OnMessage(f[0], f[1], _frame.data(), _frame.size());
  }
  else if (_kind == kRequest && DecodePrefix(_frame, f, 6))
  {
    std::string response;
    const bool result = this->host->OnRequest(
      {f[0], f[1], f[2], f[3], f[4], std::string(_frame)}, response);
    this->SendService(f[5], kResponse,
      EncodePrefix({f[0], f[3], f[4], result ? "1" : "0"}) + response);
  }
  else if (_kind == kResponse && DecodePrefix(_frame, f, 4))
  {
    this->host->OnResponse(f[0], f[1], f[2], std::string(_frame), f[3] == "1");
  }
}

//////////////////////////////////////////////////
void UdsTransport::WatchLoop()
{
  auto lastSweep = std::chrono::steady_clock::now();
  while (!this->exit)
  {
    this->SyncGraph();
    // The doorbell rings after every change of the registry. The timeout is
    // for the rest of this loop.
    pollfd pfd = {this->doorbell->fd, POLLIN, 0};
    if (poll(&pfd, 1, this->SendWaiting() ? 500 : 1) > 0)
    {
      char buf[64];
      while (recv(this->doorbell->fd, buf, sizeof(buf), MSG_DONTWAIT) > 0)
      {
      }
    }
    const auto now = std::chrono::steady_clock::now();
    if (now - lastSweep < std::chrono::seconds(1))
      continue;
    lastSweep = now;
    // Processes that crashed.
    rmw_uds::registry_cleanup_stale(this->reg);
  }
}

//////////////////////////////////////////////////
void UdsTransport::SyncGraph()
{
  const uint64_t gen = rmw_uds::registry_generation(this->reg);
  if (gen == this->graphGen)
    return;
  this->graphGen = gen;
  std::set<Entity> current;
  std::unordered_set<std::string> processes;
  for (const auto &r : rmw_uds::registry_query(this->reg,
         rmw_uds::ENTRY_EMPTY, nullptr, nullptr, nullptr))
  {
    if (!r.socket_path.empty())
      processes.insert(ProcessOf(r.socket_path));
    auto kind = TransportEntity::Kind::PUBLISHER;
    if (r.type == rmw_uds::ENTRY_SUBSCRIPTION)
      kind = TransportEntity::Kind::SUBSCRIBER;
    else if (r.type == rmw_uds::ENTRY_SERVICE)
      kind = TransportEntity::Kind::SERVICE;
    else if (r.type != rmw_uds::ENTRY_PUBLISHER)
      continue;
    // The names of gz-transport are "@<partition>@<topic>".
    if (!r.topic_name.empty() && r.topic_name[0] == '@')
    {
      current.emplace(kind, r.topic_name, r.node_namespace, r.node_name,
        r.type_name, std::string(r.gid, r.gid + sizeof(r.gid)));
    }
  }
  {
    std::lock_guard<std::mutex> lk(this->peersMutex);
    for (auto it = this->peers.begin(); it != this->peers.end();)
    {
      const auto peer = it->second;
      std::lock_guard<std::mutex> peerLock(peer->mutex);
      // One in use can be newer than this list of processes.
      const bool used = processes.count(it->first) ||
        peer.use_count() > 2 || !peer->waiting.empty();
      it = used ? std::next(it) : this->peers.erase(it);
    }
  }
  this->graph.swap(current);
  for (const auto &entity : current)
  {
    if (!this->graph.count(entity))
      this->Report(entity, false);
  }
  for (const auto &entity : this->graph)
  {
    if (!current.count(entity))
      this->Report(entity, true);
  }
}

//////////////////////////////////////////////////
void UdsTransport::Report(const Entity &_entity, bool _alive)
{
  const auto &[kind, name, process, node, types, id] = _entity;
  TransportEntity entity{kind, name, process, node, types, ""};
  if (kind == TransportEntity::Kind::SERVICE)
  {
    const auto space = types.find(' ');
    entity.type = types.substr(0, space);
    entity.responseType = types.substr(space + 1);
  }
  this->host->OnEntity(entity, _alive);
}
}  // namespace gz_unixsocket

GZ_ADD_PLUGIN(gz_unixsocket::UdsTransport, TransportPlugin)
