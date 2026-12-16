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

#include <poll.h>
#include <sys/epoll.h>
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

#include "logging.hpp"
#include "transport.hpp"

namespace gz_unixsocket
{
namespace
{
// WireHeader::msg_type, with SHM_PAYLOAD_FLAG if the frame is not inline.
constexpr uint8_t kTopicMsg = 0;
constexpr uint8_t kRequest = 1;
constexpr uint8_t kResponse = 2;

// Type of a subscriber that takes every type.
const char kGenericType[] = "google.protobuf.Message";

// shortcut: a fixed time, so a subscriber that is stuck for longer loses the
// last large messages of a removed publisher. Needs an acknowledgement to do
// better.
constexpr std::chrono::seconds kOldRingLife{5};

// Same limit as ZeroMQ's default queues.
constexpr int kMaxWaitingPerDest = 1000;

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

rmw_uds::WireHeader MakeHeader(uint8_t _kind, std::size_t _size)
{
  rmw_uds::WireHeader hdr = {};
  hdr.msg_type = _kind;
  hdr.payload_size = static_cast<uint32_t>(_size);
  return hdr;
}

/// \brief The process that owns a socket, from its path
/// (".../<prefix>_<pid>_<id>.sock", see rmw_uds::make_socket_path).
std::string ProcessOf(const std::string &_path)
{
  const auto begin = _path.find('_', _path.rfind('/')) + 1;
  return _path.substr(begin, _path.rfind('_') - begin);
}

/// \brief Send a datagram, with a file descriptor if _memfd is not -1.
/// \return 0 or the errno.
int Send(const UdsDest &_dest, struct iovec *_iov, std::size_t _iovCnt,
  int _memfd = -1)
{
  msghdr m = {};
  m.msg_name = const_cast<sockaddr_un *>(&_dest.addr);
  m.msg_namelen = sizeof(_dest.addr);
  m.msg_iov = _iov;
  m.msg_iovlen = _iovCnt;
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(_memfd))] = {};
  if (_memfd >= 0)
  {
    m.msg_control = control;
    m.msg_controllen = sizeof(control);
    cmsghdr *c = CMSG_FIRSTHDR(&m);
    c->cmsg_level = SOL_SOCKET;
    c->cmsg_type = SCM_RIGHTS;
    c->cmsg_len = CMSG_LEN(sizeof(_memfd));
    std::memcpy(CMSG_DATA(c), &_memfd, sizeof(_memfd));
  }
  while (sendmsg(_dest.from->fd, &m, MSG_NOSIGNAL | MSG_DONTWAIT) < 0)
  {
    if (errno != EINTR)
      return errno;
  }
  return 0;
}

int Send(const UdsServiceMsg &_msg)
{
  struct iovec iov[2] = {
    {const_cast<rmw_uds::WireHeader *>(&_msg.hdr), sizeof(_msg.hdr)},
    {const_cast<char *>(_msg.frame.data()), _msg.frame.size()}};
  return Send(_msg.dest, iov, 2, _msg.memfd ? _msg.memfd->fd : -1);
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

void SendToAll(const std::vector<UdsDest> &_dests, struct iovec *_iov,
  std::size_t _iovCnt)
{
  for (const auto &dest : _dests)
  {
    const int err = Send(dest, _iov, _iovCnt);
    if (err && !IsGone(err))
    {
      RMW_UDS_LOG_WARN_THROTTLE(1000, "send to '%s' failed: %s",
        dest.addr.sun_path, std::strerror(err));
    }
  }
}

/// \brief Put a frame in a new memfd.
/// \return Null if there is no memory for it.
std::shared_ptr<UdsFd> MakeMemfd(const std::string &_frame)
{
  auto memfd =
    std::make_shared<UdsFd>(memfd_create("gz-transport", MFD_CLOEXEC));
  const ssize_t size = static_cast<ssize_t>(_frame.size());
  if (memfd->fd < 0 || write(memfd->fd, _frame.data(), _frame.size()) != size)
    return nullptr;
  return memfd;
}

bool ReadMemfd(int _fd, std::vector<uint8_t> &_out)
{
  struct stat st;
  if (_fd < 0 || fstat(_fd, &st) != 0)
    return false;
  _out.resize(static_cast<std::size_t>(st.st_size));
  return pread(_fd, _out.data(), _out.size(), 0) == st.st_size;
}

/// \brief Get the file descriptor that comes with the next datagram, which
/// stays in the queue for rmw_uds::recv_from.
/// \return The file descriptor or -1.
int PeekMemfd(int _socket)
{
  char byte;
  struct iovec iov = {&byte, 1};
  int fd = -1;
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(fd))];
  msghdr m = {};
  m.msg_iov = &iov;
  m.msg_iovlen = 1;
  m.msg_control = control;
  m.msg_controllen = sizeof(control);
  if (recvmsg(_socket, &m, MSG_PEEK | MSG_DONTWAIT | MSG_CMSG_CLOEXEC) < 0)
    return -1;
  const cmsghdr *c = CMSG_FIRSTHDR(&m);
  if (c && c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_RIGHTS)
    std::memcpy(&fd, CMSG_DATA(c), sizeof(fd));
  return fd;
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
bool UdsTransport::Init(const char *_processUuid,
  const gz_transport_host *_host)
{
  this->pid = getpid();
  this->processUuid = _processUuid;
  this->host = _host;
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
  rmw_uds::shm_cleanup_orphan_segments(this->domain);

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
  ep->service = _kind != rmw_uds::ENTRY_SUBSCRIPTION;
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
std::unique_ptr<UdsPublisher> UdsTransport::AddPublisher(
  const std::string &_topic, const std::string &_type,
  const std::string &_nodeUuid)
{
  auto pub = std::make_unique<UdsPublisher>();
  pub->topic = _topic;
  pub->msgType = _type;
  pub->prefix = EncodePrefix({_topic, _type});
  std::lock_guard<std::mutex> lk(this->epMutex);
  pub->slot =
    this->AddSlot(rmw_uds::ENTRY_PUBLISHER, _topic, _nodeUuid, _type, "");
  return pub->slot < 0 ? nullptr : std::move(pub);
}

//////////////////////////////////////////////////
void UdsTransport::RemovePublisher(std::unique_ptr<UdsPublisher> _pub)
{
  if (!this->OwnedByThisProcess())
    return;
  std::lock_guard<std::mutex> lk(this->epMutex);
  this->ReleaseSlot(_pub->slot);
  if (_pub->ring.base)
    this->oldRings.emplace_back(std::chrono::steady_clock::now(), _pub->ring);
}

//////////////////////////////////////////////////
UdsDest UdsTransport::MakeDest(const std::string &_path)
{
  UdsDest dest = {};
  dest.addr.sun_family = AF_UNIX;
  _path.copy(dest.addr.sun_path, sizeof(dest.addr.sun_path) - 1);
  std::lock_guard<std::mutex> lk(this->sendersMutex);
  auto &from = this->senders[ProcessOf(_path)];
  if (!from)
    from = std::make_shared<UdsFd>(rmw_uds::create_send_socket());
  dest.from = from;
  return dest;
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
char *UdsTransport::Loan(UdsPublisher &_pub, const std::string &_prefix,
  std::size_t _size)
{
  const std::size_t frameLen = _prefix.size() + _size;
  if (frameLen < rmw_uds::SHM_PAYLOAD_THRESHOLD)
    return nullptr;
  std::unique_lock<std::mutex> lk(_pub.mutex);
  uint8_t *frame = rmw_uds::shm_stage_reserve(_pub.ring, this->domain,
    frameLen);
  if (!frame)
    return nullptr;
  std::memcpy(frame, _prefix.data(), _prefix.size());
  char *data = reinterpret_cast<char *>(frame + _prefix.size());
  _pub.stagedLen = frameLen;
  _pub.staged = data;
  lk.release();
  return data;
}

//////////////////////////////////////////////////
void UdsTransport::ReturnLoan(UdsPublisher &_pub)
{
  rmw_uds::shm_stage_abort(_pub.ring);
  _pub.staged = nullptr;
  _pub.mutex.unlock();
}

//////////////////////////////////////////////////
bool UdsTransport::Publish(UdsPublisher &_pub, const std::string &_type,
  const char *_data, std::size_t _size)
{
  std::string otherPrefix;
  if (_type != _pub.msgType)
    otherPrefix = EncodePrefix({_pub.topic, _type});
  const std::string &prefix = otherPrefix.empty() ? _pub.prefix : otherPrefix;

  // Only the thread that has the loan can pass its address, so this does not
  // match the loan of another thread.
  bool staged = _data && _data == _pub.staged;
  if (!staged)
  {
    if (char *loan = this->Loan(_pub, prefix, _size))
    {
      std::memcpy(loan, _data, _size);
      staged = true;
    }
  }

  if (staged)
  {
    std::lock_guard<std::mutex> lk(_pub.mutex, std::adopt_lock);
    rmw_uds::ShmPayloadDescriptor desc;
    const bool ok = rmw_uds::shm_stage_commit(_pub.ring, _pub.stagedLen, desc);
    _pub.staged = nullptr;
    if (!ok)
      return false;
    this->RefreshDests(_pub, _type);
    auto hdr = MakeHeader(kTopicMsg | rmw_uds::SHM_PAYLOAD_FLAG, sizeof(desc));
    struct iovec iov[2] = {{&hdr, sizeof(hdr)}, {&desc, sizeof(desc)}};
    SendToAll(_pub.dests, iov, 2);
    return true;
  }

  std::lock_guard<std::mutex> lk(_pub.mutex);
  this->RefreshDests(_pub, _type);
  auto hdr = MakeHeader(kTopicMsg, prefix.size() + _size);
  struct iovec iov[3] = {
    {&hdr, sizeof(hdr)},
    {const_cast<char *>(prefix.data()), prefix.size()},
    {const_cast<char *>(_data), _size}};
  SendToAll(_pub.dests, iov, 3);
  return true;
}

//////////////////////////////////////////////////
bool UdsTransport::SetSubscription(const std::string &_topic,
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
  const std::string &_types, const std::string &_nodeUuid)
{
  std::lock_guard<std::mutex> lk(this->epMutex);
  auto &ep = this->services[{_service, _nodeUuid}][_types];
  if (!ep)
  {
    ep = this->AddEndpoint("srv", rmw_uds::ENTRY_SERVICE, _service, _nodeUuid,
      _types);
  }
  return ep != nullptr;
}

//////////////////////////////////////////////////
void UdsTransport::UnadvertiseService(const std::string &_service,
  const std::string &_nodeUuid)
{
  if (!this->OwnedByThisProcess())
    return;
  std::lock_guard<std::mutex> lk(this->epMutex);
  for (const auto &[types, ep] : this->services[{_service, _nodeUuid}])
  {
    if (ep)
      this->CloseEndpoint(*ep);
  }
  this->services.erase({_service, _nodeUuid});
}

//////////////////////////////////////////////////
bool UdsTransport::SendRequest(const gz_transport_request &_request)
{
  const std::string types =
    std::string(_request.request_type) + " " + _request.response_type;
  for (const auto &s : rmw_uds::registry_query(this->reg,
         rmw_uds::ENTRY_SERVICE, _request.service, nullptr, nullptr))
  {
    if (s.type_name != types)
      continue;
    std::string frame = EncodePrefix({_request.service, this->inbox->path,
      _request.node_uuid, _request.request_uuid, _request.request_type,
      _request.response_type});
    frame.append(static_cast<const char *>(_request.data), _request.size);
    return this->SendService(s.socket_path, kRequest, std::move(frame));
  }
  return false;
}

//////////////////////////////////////////////////
bool UdsTransport::SendResponse(const gz_transport_request &_request,
  bool _result, const char *_data, std::size_t _size)
{
  std::string frame = EncodePrefix({_request.service, _request.node_uuid,
    _request.request_uuid, _result ? "1" : "0"});
  frame.append(_data, _size);
  return this->SendService(_request.reply_to, kResponse, std::move(frame));
}

//////////////////////////////////////////////////
bool UdsTransport::SendService(const std::string &_path, uint8_t _kind,
  std::string _frame)
{
  UdsServiceMsg msg;
  msg.dest = this->MakeDest(_path);
  if (_frame.size() >= rmw_uds::SHM_PAYLOAD_THRESHOLD)
    msg.memfd = MakeMemfd(_frame);
  if (msg.memfd)
    _kind |= rmw_uds::SHM_PAYLOAD_FLAG;
  else
    msg.frame = std::move(_frame);
  msg.hdr = MakeHeader(_kind, msg.frame.size());

  std::lock_guard<std::mutex> lk(this->waitingMutex);
  // Behind the ones that already wait for this receiver.
  const auto before = std::count_if(this->waiting.begin(), this->waiting.end(),
    [&_path](const UdsServiceMsg &_m)
    {
      return _path == _m.dest.addr.sun_path;
    });
  const int err = before ? EAGAIN : Send(msg);
  if (!err)
    return true;
  if (IsGone(err))
    return false;
  if (!IsFull(err) || before >= kMaxWaitingPerDest)
  {
    RMW_UDS_LOG_WARN_THROTTLE(1000, "service send to '%s' failed: %s",
      _path.c_str(), std::strerror(err));
    return false;
  }
  this->waiting.push_back(std::move(msg));
  // Wake up WatchLoop.
  char byte = 0;
  struct iovec iov = {&byte, 1};
  Send(this->MakeDest(this->doorbell->path), &iov, 1);
  return true;
}

//////////////////////////////////////////////////
bool UdsTransport::SendWaiting()
{
  std::lock_guard<std::mutex> lk(this->waitingMutex);
  // Receivers that are still full: what follows for them must wait too.
  std::unordered_set<std::string> full;
  for (auto it = this->waiting.begin(); it != this->waiting.end();)
  {
    const std::string path = it->dest.addr.sun_path;
    if (full.count(path) || IsFull(Send(*it)))
    {
      full.insert(path);
      ++it;
    }
    else
    {
      it = this->waiting.erase(it);
    }
  }
  return this->waiting.empty();
}

//////////////////////////////////////////////////
void UdsTransport::RxLoop()
{
  epoll_event events[64];
  rmw_uds::WireHeader hdr;
  std::vector<uint8_t> payload;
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
      const UdsFd memfd(ep->service ? PeekMemfd(ep->fd) : -1);
      if (rmw_uds::recv_from(ep->fd, hdr, payload))
        this->Dispatch(hdr.msg_type, payload, memfd.fd);
    }
  }
}

//////////////////////////////////////////////////
void UdsTransport::Dispatch(uint8_t _kind, std::vector<uint8_t> &_payload,
  int _memfd)
{
  if (_kind & rmw_uds::SHM_PAYLOAD_FLAG)
  {
    _kind &= static_cast<uint8_t>(~rmw_uds::SHM_PAYLOAD_FLAG);
    // False if the ring already reused the record: the message is lost.
    if (!(_kind == kTopicMsg ?
          rmw_uds::shm_fetch_payload(this->readerCache, this->domain,
            _payload) :
          ReadMemfd(_memfd, _payload)))
    {
      return;
    }
  }
  std::string_view data(reinterpret_cast<const char *>(_payload.data()),
    _payload.size());
  std::string f[6];
  void *context = this->host->context;
  if (_kind == kTopicMsg && DecodePrefix(data, f, 2))
  {
    this->host->on_message(context, f[0].c_str(), f[1].c_str(), data.data(),
      data.size());
  }
  else if (_kind == kRequest && DecodePrefix(data, f, 6))
  {
    const gz_transport_request request{f[0].c_str(), f[4].c_str(),
      f[5].c_str(), f[2].c_str(), f[3].c_str(), f[1].c_str(), data.data(),
      data.size()};
    this->host->on_request(context, &request);
  }
  else if (_kind == kResponse && DecodePrefix(data, f, 4))
  {
    this->host->on_response(context, f[0].c_str(), f[1].c_str(), f[2].c_str(),
      f[3] == "1", data.data(), data.size());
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
    std::lock_guard<std::mutex> lk(this->epMutex);
    while (!this->oldRings.empty() &&
           now - this->oldRings.front().first > kOldRingLife)
    {
      rmw_uds::shm_writer_close(this->oldRings.front().second);
      this->oldRings.erase(this->oldRings.begin());
    }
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
    uint32_t kind = GZ_TRANSPORT_PUBLISHER;
    if (r.type == rmw_uds::ENTRY_SUBSCRIPTION)
      kind = GZ_TRANSPORT_SUBSCRIBER;
    else if (r.type == rmw_uds::ENTRY_SERVICE)
      kind = GZ_TRANSPORT_SERVICE;
    else if (r.type != rmw_uds::ENTRY_PUBLISHER)
      continue;
    // The names of gz-transport are "@<partition>@<topic>".
    if (!r.topic_name.empty() && r.topic_name[0] == '@')
    {
      current.emplace(kind, r.topic_name, r.node_namespace, r.node_name,
        r.type_name);
    }
  }
  {
    std::lock_guard<std::mutex> lk(this->sendersMutex);
    for (auto it = this->senders.begin(); it != this->senders.end();)
      it = processes.count(it->first) ? std::next(it) : this->senders.erase(it);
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
  const auto &[kind, name, process, node, types] = _entity;
  std::string type = types;
  std::string responseType;
  const auto space = types.find(' ');
  if (kind == GZ_TRANSPORT_SERVICE && space != std::string::npos)
  {
    type = types.substr(0, space);
    responseType = types.substr(space + 1);
  }
  gz_transport_entity entity{};
  entity.kind = static_cast<decltype(entity.kind)>(kind);
  entity.name = name.c_str();
  entity.process_uuid = process.c_str();
  entity.node_uuid = node.c_str();
  entity.type = type.c_str();
  entity.response_type = responseType.c_str();
  this->host->on_entity(this->host->context, &entity, _alive);
}
}  // namespace gz_unixsocket
