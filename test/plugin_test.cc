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

// Tests of the plugin alone, without gz-transport. Without an argument, runs
// every case. Each case, and each other process that it needs, is this program
// started again with a name of kPrograms.

#include <signal.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <gz/plugin/Loader.hh>

#include "gz/transport/TransportPlugin.hh"

using namespace gz::transport;
using Kind = TransportEntity::Kind;

/// \brief Replaces the one of libc in this program, to give every PC the send
/// buffer limit that Linux has by default (net.core.wmem_max).
extern "C" __attribute__((visibility("default")))
int setsockopt(int _fd, int _level, int _name, const void *_value,
  socklen_t _len) noexcept
{
  int size = 0;
  if (_level == SOL_SOCKET && _name == SO_SNDBUF)
  {
    size = std::min(*static_cast<const int *>(_value), 212992);
    _value = &size;
  }
  return static_cast<int>(
    syscall(SYS_setsockopt, _fd, _level, _name, _value, _len));
}

#define CHECK(_condition) \
  do { if (!(_condition)) { \
    std::fprintf(stderr, "%s:%d: failed: %s\n", __FILE__, __LINE__, \
      #_condition); \
    std::_Exit(1); } } while (0)

namespace
{
const char *kTopic = "@/uds_test@/topic";
const char *kService = "@/uds_test@/service";

// Never destroyed: the threads of the plugin use them until the process ends.
auto &gPlugin = *new std::shared_ptr<TransportPlugin>;
std::string &gProcess = *new std::string;
std::mutex gMutex;
/// \brief Number of messages received, by type and size.
auto &gMessages = *new std::map<std::string, int>;
/// \brief Size of each message received, in order.
auto &gSizes = *new std::vector<std::size_t>;
/// \brief Number of requests received, by response type.
auto &gRequests = *new std::map<std::string, int>;
/// \brief Number of good responses received, by request and size.
auto &gResponses = *new std::map<std::string, int>;
/// \brief Number of living entities of other processes, by kind.
auto &gEntities = *new std::map<Kind, int>;

void Sleep(int _ms)
{
  std::this_thread::sleep_for(std::chrono::milliseconds(_ms));
}

/// \brief Wait up to 10 s for a condition on the global maps.
bool WaitFor(const std::function<bool()> &_condition)
{
  for (int i = 0; i < 1000; ++i)
  {
    {
      std::lock_guard<std::mutex> lock(gMutex);
      if (_condition())
        return true;
    }
    Sleep(10);
  }
  return false;
}

class Host : public TransportHost
{
  public: void OnMessage(const std::string &, const std::string &_type,
    const char *, std::size_t _size) override
  {
    std::lock_guard<std::mutex> lock(gMutex);
    ++gMessages[_type + " " + std::to_string(_size)];
    gSizes.push_back(_size);
  }

  public: bool OnRequest(const TransportRequest &_request,
    std::string &_response) override
  {
    _response = _request.data;
    std::lock_guard<std::mutex> lock(gMutex);
    ++gRequests[_request.responseType];
    return true;
  }

  public: void OnResponse(const std::string &, const std::string &,
    const std::string &_requestUuid, const std::string &_response,
    bool _result) override
  {
    std::lock_guard<std::mutex> lock(gMutex);
    if (_result)
      ++gResponses[_requestUuid + " " + std::to_string(_response.size())];
  }

  public: void OnEntity(const TransportEntity &_entity, bool _alive) override
  {
    std::lock_guard<std::mutex> lock(gMutex);
    if (_entity.processUuid != gProcess)
      gEntities[_entity.kind] += _alive ? 1 : -1;
  }
};

/// \brief Load the plugin as gz-transport does, and start it.
/// \return What Init() returns.
bool Init(const std::string &_process)
{
  gz::plugin::Loader loader;
  const auto names = loader.LoadLib(PLUGIN_PATH, true);
  CHECK(names.size() == 1);
  gPlugin = loader.Instantiate(*names.begin())
    ->QueryInterfaceSharedPtr<TransportPlugin>();
  CHECK(gPlugin);
  gProcess = _process;
  return gPlugin->Init(_process, *new Host);
}

void Start(const std::string &_process)
{
  CHECK(Init(_process));
}

void Subscribe()
{
  CHECK(gPlugin->Subscribe(kTopic, {"A"}));
}

std::unique_ptr<TransportPublisher> Advertise(const char *_topic)
{
  auto pub = gPlugin->Advertise(_topic, "A", "node");
  CHECK(pub);
  return pub;
}

bool Publish(TransportPublisher &_pub, const char *_type, std::size_t _size)
{
  return _pub.Publish(_type, _size, [_size](char *_buffer)
  {
    std::fill_n(_buffer, _size, 'x');
    return true;
  });
}

bool Request(const char *_responseType, const std::string &_uuid,
  const std::string &_data)
{
  return gPlugin->SendRequest(
    {kService, "Req", _responseType, "node", _uuid, _data});
}

bool WaitEntities(Kind _kind, int _count)
{
  return WaitFor([=] { return gEntities[_kind] == _count; });
}

/// \brief Start another process, which does not outlive this one.
pid_t Run(const char *_program)
{
  const pid_t pid = fork();
  if (pid == 0)
  {
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    execl("/proc/self/exe", "plugin_test", _program, nullptr);
    std::_Exit(1);
  }
  return pid;
}

/// \brief Wait for another process.
/// \return True if it succeeded.
bool Succeeds(pid_t _pid)
{
  int status = 1;
  return waitpid(_pid, &status, 0) == _pid && status == 0;
}

//////////////////////////////////////////////////
void BasicPublisher()
{
  Start("publisher");
  CHECK(WaitEntities(Kind::SUBSCRIBER, 1));
  CHECK(WaitEntities(Kind::SERVICE, 1));
  const auto pub = Advertise(kTopic);

  for (const std::size_t size : {10, 1000000})
  {
    CHECK(Publish(*pub, "A", size));
    // Nothing is sent if the message cannot be written.
    CHECK(!pub->Publish("A", size + 1, [](char *) { return false; }));
    CHECK(Publish(*pub, "A", size + 2));
  }
  CHECK(Publish(*pub, "B", 10));

  CHECK(Request("Rep", "id", "hello"));
  CHECK(WaitFor([] { return gResponses["id 5"] == 1; }));
  CHECK(!Request("Other", "id", "hello"));
}

/// \brief Messages, a service, and a forked child.
void Basic()
{
  Start("subscriber");
  Subscribe();
  CHECK(gPlugin->AdvertiseService(kService, "Req", "Rep", "node"));
  auto pub = Advertise("@/uds_test@/own");

  // A forked child that cleans up must not remove the entities of its parent.
  const pid_t child = fork();
  if (child == 0)
  {
    gPlugin->Subscribe(kTopic, {});
    gPlugin->UnadvertiseService(kService, "node");
    pub.reset();
    std::exit(0);
  }
  CHECK(Succeeds(child));

  CHECK(Succeeds(Run("BasicPublisher")));
  CHECK(WaitFor([] { return gMessages["A 1000002"] == 1; }));
  for (const char *message : {"A 10", "A 12", "A 1000000"})
    CHECK(gMessages[message] == 1);
  CHECK(gMessages.size() == 4);

  // The publisher left.
  CHECK(WaitEntities(Kind::PUBLISHER, 0));
  pub.reset();
  gPlugin->UnadvertiseService(kService, "node");
  CHECK(gPlugin->Subscribe(kTopic, {}));
}

//////////////////////////////////////////////////
void StalledSubscriber()
{
  Start("stalled");
  Subscribe();
  raise(SIGSTOP);
}

void GoodSubscriber()
{
  Start("good");
  Subscribe();
  CHECK(WaitFor([] { return gMessages["A 60000"] >= 90; }));
}

/// \brief A subscriber that stops reading must not block the other ones.
void Stalled()
{
  const pid_t stalled = Run("StalledSubscriber");
  int status;
  CHECK(waitpid(stalled, &status, WUNTRACED) == stalled && WIFSTOPPED(status));
  const pid_t good = Run("GoodSubscriber");

  Start("publisher");
  auto pub = Advertise(kTopic);
  CHECK(WaitEntities(Kind::SUBSCRIBER, 2));
  // Just below the size that goes through shared memory.
  for (int i = 0; i < 100; ++i)
  {
    Publish(*pub, "A", 60000);
    Sleep(10);
  }
  CHECK(Succeeds(good));
  kill(stalled, SIGKILL);
  waitpid(stalled, &status, 0);
  pub.reset();
}

//////////////////////////////////////////////////
/// \brief Size of message _i. The large ones get smaller, so that each one fits
/// in the shared memory of those before it.
std::size_t BurstSize(int _i)
{
  return (_i % 2 ? 100000 : 0) + 1000 - _i;
}

void BurstSubscriber()
{
  Start("subscriber");
  Subscribe();
  raise(SIGSTOP);
  CHECK(WaitFor([] { return gSizes.size() == 1000; }));
  for (int i = 0; i < 1000; ++i)
    CHECK(gSizes[i] == BurstSize(i));

  raise(SIGSTOP);
  CHECK(WaitFor([] { return gSizes.size() >= 2000; }));
  Sleep(500);
  std::lock_guard<std::mutex> lock(gMutex);
  CHECK(gSizes.size() < 4000);
}

/// \brief A subscriber that is stuck for a while gets the next 1000 messages,
/// large or small, in order. The memory for it has a limit.
void Burst()
{
  const pid_t subscriber = Run("BurstSubscriber");
  int status;
  CHECK(waitpid(subscriber, &status, WUNTRACED) == subscriber);
  Start("publisher");
  auto pub = Advertise(kTopic);
  CHECK(WaitEntities(Kind::SUBSCRIBER, 1));
  for (int i = 0; i < 1000; ++i)
    CHECK(Publish(*pub, "A", BurstSize(i)));
  // No file descriptor for each message that waits.
  const std::filesystem::directory_iterator files("/proc/self/fd");
  CHECK(std::distance(begin(files), end(files)) < 50);

  kill(subscriber, SIGCONT);
  CHECK(waitpid(subscriber, &status, WUNTRACED) == subscriber);
  CHECK(WIFSTOPPED(status));
  for (int i = 0; i < 3000; ++i)
    Publish(*pub, "A", 1);
  kill(subscriber, SIGCONT);
  CHECK(Succeeds(subscriber));
}

//////////////////////////////////////////////////
void BurstServer()
{
  Start("server");
  CHECK(gPlugin->AdvertiseService(kService, "Req", "Rep", "node"));
  CHECK(WaitFor([] { return gRequests["Rep"] == 1530; }));
  // The last responses may still have to be sent.
  Sleep(500);
}

/// \brief Every request and response of a burst must arrive, large or small,
/// even if the server is stuck for a while.
void ServiceBurst()
{
  const pid_t server = Run("BurstServer");
  Start("client");
  CHECK(WaitEntities(Kind::SERVICE, 1));
  kill(server, SIGSTOP);
  for (int i = 0; i < 30; ++i)
    CHECK(Request("Rep", "large", std::string(100000, 'x')));
  for (int i = 0; i < 1500; ++i)
    CHECK(Request("Rep", "small", "x"));
  kill(server, SIGCONT);
  CHECK(WaitFor([] { return gResponses["large 100000"] == 30; }));
  CHECK(WaitFor([] { return gResponses["small 1"] == 1500; }));
  CHECK(Succeeds(server));
}

//////////////////////////////////////////////////
void LargeSubscriber()
{
  Start("subscriber");
  Subscribe();
  CHECK(WaitFor([] { return gMessages["A 200000"] == 20; }));
}

/// \brief A large message must arrive even if its publisher is removed right
/// after.
void RemovedPublisher()
{
  const pid_t subscriber = Run("LargeSubscriber");
  Start("publisher");
  CHECK(WaitEntities(Kind::SUBSCRIBER, 1));
  for (int i = 0; i < 20; ++i)
  {
    auto pub = Advertise(kTopic);
    CHECK(Publish(*pub, "A", 200000));
    pub.reset();
    Sleep(20);
  }
  CHECK(Succeeds(subscriber));
}

//////////////////////////////////////////////////
void StoppedServer()
{
  Start("a");
  CHECK(gPlugin->AdvertiseService(kService, "Req", "Rep", "node"));
  raise(SIGSTOP);
}

void Server()
{
  Start("b");
  CHECK(gPlugin->AdvertiseService(kService, "Req", "Rep", "node"));
  CHECK(WaitFor([] { return gRequests["Rep"] == 1; }));
  Sleep(500);
}

/// \brief A request must go to another process if the first one has crashed.
void CrashedServer()
{
  const pid_t crashed = Run("StoppedServer");
  int status;
  CHECK(waitpid(crashed, &status, WUNTRACED) == crashed && WIFSTOPPED(status));
  const pid_t server = Run("Server");
  Start("client");
  CHECK(WaitEntities(Kind::SERVICE, 2));
  kill(crashed, SIGKILL);
  CHECK(waitpid(crashed, &status, 0) == crashed);
  CHECK(Request("Rep", "id", "x"));
  CHECK(WaitFor([] { return gResponses["id 1"] == 1; }));
  CHECK(Succeeds(server));
}

//////////////////////////////////////////////////
/// \brief The shared files must be private, whatever the umask is.
void Permissions()
{
  const std::string domain = std::getenv("GZ_TRANSPORT_UDS_DOMAIN");
  umask(0);
  Start("publisher");
  auto pub = Advertise(kTopic);
  CHECK(Publish(*pub, "A", 200000));

  struct stat st;
  int files = 0;
  for (const auto &file : std::filesystem::directory_iterator("/dev/shm"))
  {
    if (file.path().string().find("_" + domain) == std::string::npos)
      continue;
    CHECK(stat(file.path().c_str(), &st) == 0);
    CHECK((st.st_mode & 0777) == 0600);
    ++files;
  }
  // The registry. Messages have no file.
  CHECK(files == 1);
  CHECK(stat(("/tmp/ros2_uds/" + domain).c_str(), &st) == 0);
  CHECK((st.st_mode & 0777) == 0700);
  pub.reset();

  // Others may already have opened a registry that they can write to.
  CHECK(chmod(("/dev/shm/ros2_uds_" + domain).c_str(), 0666) == 0);
  CHECK(Succeeds(Run("MustNotStart")));
}

//////////////////////////////////////////////////
void MustStart()
{
  Start("first");
}

void MustNotStart()
{
  CHECK(!Init("second"));
}

/// \brief Shared files that another user owns must not be used: they can name
/// any file of this user as an old socket to delete.
void OtherUser()
{
  const std::string domain = std::getenv("GZ_TRANSPORT_UDS_DOMAIN");
  const std::string registry = "/dev/shm/ros2_uds_" + domain;
  const std::string sockets = "/tmp/ros2_uds/" + domain;
  for (const auto &path : {registry, sockets})
  {
    CHECK(Succeeds(Run("MustStart")));
    CHECK(chown(path.c_str(), 1, 1) == 0);
    CHECK(Succeeds(Run("MustNotStart")));
    CHECK(chown(path.c_str(), 0, 0) == 0);
  }
}

const std::map<std::string, void (*)()> kPrograms = {
  {"BasicPublisher", BasicPublisher}, {"StalledSubscriber", StalledSubscriber},
  {"GoodSubscriber", GoodSubscriber}, {"BurstSubscriber", BurstSubscriber},
  {"BurstServer", BurstServer},
  {"LargeSubscriber", LargeSubscriber}, {"StoppedServer", StoppedServer},
  {"Server", Server},
  {"Basic", Basic}, {"Stalled", Stalled}, {"Burst", Burst},
  {"ServiceBurst", ServiceBurst},
  {"RemovedPublisher", RemovedPublisher}, {"CrashedServer", CrashedServer},
  {"Permissions", Permissions}, {"MustStart", MustStart},
  {"MustNotStart", MustNotStart}, {"OtherUser", OtherUser}};
}  // namespace

int main(int _argc, char **_argv)
{
  if (_argc > 1)
  {
    kPrograms.at(_argv[1])();
    return 0;
  }

  bool ok = true;
  for (const char *test :
    {"Basic", "Stalled", "Burst", "ServiceBurst", "RemovedPublisher",
      "CrashedServer", "Permissions", "OtherUser"})
  {
    if (test == std::string("OtherUser") && geteuid() != 0)
    {
      std::printf("skipped %s: needs root\n", test);
      continue;
    }
    // A registry of its own, removed at the end.
    const std::string domain = std::to_string(2000 + getpid() % 100000);
    setenv("GZ_TRANSPORT_UDS_DOMAIN", domain.c_str(), 1);
    const bool passed = Succeeds(Run(test));
    std::printf("%s %s\n", passed ? "passed" : "FAILED", test);
    ok = ok && passed;
    shm_unlink(("/ros2_uds_" + domain).c_str());
    rmdir(("/tmp/ros2_uds/" + domain).c_str());
  }
  return ok ? 0 : 1;
}
