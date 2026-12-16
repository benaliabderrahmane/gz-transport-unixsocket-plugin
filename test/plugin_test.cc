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

// Tests of the plugin through its C interface, without gz-transport. Without an
// argument, runs every case. Each case, and each other process that it needs,
// is this program started again with a name of kPrograms.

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
#include <mutex>
#include <string>
#include <thread>

#include "gz/transport/TransportPlugin.hh"

extern "C" const gz_transport_plugin *gz_transport_plugin_get();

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
const gz_transport_plugin *gPlugin = nullptr;
void *gSelf = nullptr;

// Never destroyed: the threads of the plugin use them until the process ends.
std::string &gProcess = *new std::string;
std::mutex gMutex;
/// \brief Number of messages received, by type and size.
auto &gMessages = *new std::map<std::string, int>;
/// \brief Number of requests received, by response type.
auto &gRequests = *new std::map<std::string, int>;
/// \brief Number of good responses received, by request and size.
auto &gResponses = *new std::map<std::string, int>;
/// \brief Number of living entities of other processes, by kind.
auto &gEntities = *new std::map<uint32_t, int>;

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

/// \brief Start the plugin in this process.
void Start(const std::string &_process)
{
  static gz_transport_host host = {};
  gProcess = _process;
  host.on_message = [](void *, const char *, const char *_type, const void *,
    size_t _size)
  {
    std::lock_guard<std::mutex> lock(gMutex);
    ++gMessages[_type + std::string(" ") + std::to_string(_size)];
  };
  host.on_request = [](void *, const gz_transport_request *_request)
  {
    CHECK(gPlugin->send_response(gSelf, _request, true, _request->data,
      _request->size));
    std::lock_guard<std::mutex> lock(gMutex);
    ++gRequests[_request->response_type];
  };
  host.on_response = [](void *, const char *, const char *, const char *_uuid,
    bool _result, const void *, size_t _size)
  {
    std::lock_guard<std::mutex> lock(gMutex);
    if (_result)
      ++gResponses[_uuid + std::string(" ") + std::to_string(_size)];
  };
  host.on_entity = [](void *, const gz_transport_entity *_entity, bool _alive)
  {
    std::lock_guard<std::mutex> lock(gMutex);
    if (_entity->process_uuid != gProcess)
      gEntities[_entity->kind] += _alive ? 1 : -1;
  };
  gPlugin = gz_transport_plugin_get();
  CHECK(gPlugin->abi_version == GZ_TRANSPORT_PLUGIN_ABI_VERSION);
  gSelf = gPlugin->init(_process.c_str(), &host);
  CHECK(gSelf);
}

void Subscribe()
{
  const char *types[] = {"A"};
  CHECK(gPlugin->set_subscription(gSelf, kTopic, types, 1));
}

void *Advertise(const char *_topic)
{
  void *pub = gPlugin->add_publisher(gSelf, _topic, "A", "node");
  CHECK(pub);
  return pub;
}

bool Publish(void *_pub, const char *_type, const std::string &_data)
{
  return gPlugin->publish(gSelf, _pub, _type, _data.data(), _data.size());
}

bool Request(const char *_responseType, const std::string &_uuid,
  const std::string &_data)
{
  const gz_transport_request request{kService, "Req", _responseType, "node",
    _uuid.c_str(), "", _data.data(), _data.size()};
  return gPlugin->send_request(gSelf, &request);
}

bool WaitEntities(uint32_t _kind, int _count)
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
  CHECK(WaitEntities(GZ_TRANSPORT_SUBSCRIBER, 1));
  CHECK(WaitEntities(GZ_TRANSPORT_SERVICE, 1));
  void *pub = Advertise(kTopic);

  const std::string small(10, 'x');
  const std::string large(1000000, 'x');
  CHECK(!gPlugin->loan(gSelf, pub, small.size()));
  CHECK(Publish(pub, "A", small));
  CHECK(Publish(pub, "B", small));
  CHECK(Publish(pub, "A", large));
  void *loan = gPlugin->loan(gSelf, pub, large.size() + 1);
  CHECK(loan);
  gPlugin->return_loan(gSelf, pub, loan);
  loan = gPlugin->loan(gSelf, pub, large.size() + 2);
  CHECK(loan);
  CHECK(gPlugin->publish(gSelf, pub, "A", loan, large.size() + 2));

  CHECK(Request("Rep", "id", "hello"));
  CHECK(WaitFor([] { return gResponses["id 5"] == 1; }));
  CHECK(!Request("Other", "id", "hello"));
  gPlugin->remove_publisher(gSelf, pub);
}

/// \brief Messages, loans, a service, and a forked child.
void Basic()
{
  Start("subscriber");
  Subscribe();
  CHECK(gPlugin->advertise_service(gSelf, kService, "Req", "Rep", "node"));
  void *pub = Advertise("@/uds_test@/own");

  // A forked child that cleans up must not remove the entities of its parent.
  const pid_t child = fork();
  if (child == 0)
  {
    gPlugin->set_subscription(gSelf, kTopic, nullptr, 0);
    gPlugin->unadvertise_service(gSelf, kService, "node");
    gPlugin->remove_publisher(gSelf, pub);
    std::exit(0);
  }
  CHECK(Succeeds(child));

  CHECK(Succeeds(Run("BasicPublisher")));
  CHECK(WaitFor([] { return gMessages["A 1000002"] == 1; }));
  CHECK(gMessages["A 10"] == 1);
  CHECK(gMessages["A 1000000"] == 1);
  CHECK(gMessages.size() == 3);

  // The publisher left.
  CHECK(WaitEntities(GZ_TRANSPORT_PUBLISHER, 0));
  gPlugin->remove_publisher(gSelf, pub);
  gPlugin->unadvertise_service(gSelf, kService, "node");
  CHECK(gPlugin->set_subscription(gSelf, kTopic, nullptr, 0));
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
  void *pub = Advertise(kTopic);
  CHECK(WaitEntities(GZ_TRANSPORT_SUBSCRIBER, 2));
  // Just below the size that goes through shared memory.
  for (int i = 0; i < 100; ++i)
  {
    Publish(pub, "A", std::string(60000, 'x'));
    Sleep(10);
  }
  CHECK(Succeeds(good));
  kill(stalled, SIGKILL);
  waitpid(stalled, &status, 0);
  gPlugin->remove_publisher(gSelf, pub);
}

//////////////////////////////////////////////////
void BurstServer()
{
  Start("server");
  CHECK(gPlugin->advertise_service(gSelf, kService, "Req", "Rep", "node"));
  CHECK(WaitFor([] { return gRequests["Rep"] == 330; }));
  // The last responses may still have to be sent.
  Sleep(500);
}

/// \brief Every request and response of a burst must arrive, large or small.
void ServiceBurst()
{
  const pid_t server = Run("BurstServer");
  Start("client");
  CHECK(WaitEntities(GZ_TRANSPORT_SERVICE, 1));
  for (int i = 0; i < 30; ++i)
    CHECK(Request("Rep", "large", std::string(100000, 'x')));
  for (int i = 0; i < 300; ++i)
    CHECK(Request("Rep", "small", "x"));
  CHECK(WaitFor([] { return gResponses["large 100000"] == 30; }));
  CHECK(WaitFor([] { return gResponses["small 1"] == 300; }));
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
  CHECK(WaitEntities(GZ_TRANSPORT_SUBSCRIBER, 1));
  for (int i = 0; i < 20; ++i)
  {
    void *pub = Advertise(kTopic);
    CHECK(Publish(pub, "A", std::string(200000, 'x')));
    gPlugin->remove_publisher(gSelf, pub);
    Sleep(20);
  }
  CHECK(Succeeds(subscriber));
}

//////////////////////////////////////////////////
void TypesClient()
{
  Start("client");
  CHECK(WaitEntities(GZ_TRANSPORT_SERVICE, 2));
  CHECK(Request("Rep", "first", "x"));
  CHECK(Request("Other", "second", "x"));
  CHECK(WaitFor([]
  {
    return gResponses["first 1"] == 1 && gResponses["second 1"] == 1;
  }));
  // The server then removes both at once.
  CHECK(WaitEntities(GZ_TRANSPORT_SERVICE, 0));
}

/// \brief A node can offer a service with several types.
void ServiceTypes()
{
  Start("server");
  CHECK(gPlugin->advertise_service(gSelf, kService, "Req", "Rep", "node"));
  CHECK(gPlugin->advertise_service(gSelf, kService, "Req", "Other", "node"));
  const pid_t client = Run("TypesClient");
  CHECK(WaitFor([] { return gRequests["Rep"] && gRequests["Other"]; }));
  Sleep(200);
  gPlugin->unadvertise_service(gSelf, kService, "node");
  CHECK(Succeeds(client));
}

//////////////////////////////////////////////////
/// \brief The shared files must be private, whatever the umask is.
void Permissions()
{
  const std::string domain = std::getenv("GZ_TRANSPORT_UDS_DOMAIN");
  umask(0);
  Start("publisher");
  void *pub = Advertise(kTopic);
  CHECK(Publish(pub, "A", std::string(200000, 'x')));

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
  // The registry and the messages.
  CHECK(files == 2);
  CHECK(stat(("/tmp/ros2_uds/" + domain).c_str(), &st) == 0);
  CHECK((st.st_mode & 0777) == 0700);
  gPlugin->remove_publisher(gSelf, pub);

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
  gz_transport_host host = {};
  CHECK(!gz_transport_plugin_get()->init("second", &host));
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
  {"GoodSubscriber", GoodSubscriber}, {"BurstServer", BurstServer},
  {"LargeSubscriber", LargeSubscriber}, {"TypesClient", TypesClient},
  {"Basic", Basic}, {"Stalled", Stalled}, {"ServiceBurst", ServiceBurst},
  {"RemovedPublisher", RemovedPublisher}, {"ServiceTypes", ServiceTypes},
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
    {"Basic", "Stalled", "ServiceBurst", "RemovedPublisher", "ServiceTypes",
      "Permissions", "OtherUser"})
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
