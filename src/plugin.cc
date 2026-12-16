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

// UdsTransport behind the C interface of gz-transport.

#include <memory>
#include <set>
#include <string>

#include "UdsTransport.hh"

using gz_unixsocket::UdsPublisher;
using gz_unixsocket::UdsTransport;

namespace
{
UdsTransport &Self(void *_self)
{
  return *static_cast<UdsTransport *>(_self);
}

UdsPublisher &Publisher(void *_publisher)
{
  return *static_cast<UdsPublisher *>(_publisher);
}

void *Init(const char *_processUuid, const gz_transport_host *_host)
{
  auto self = std::make_unique<UdsTransport>();
  return self->Init(_processUuid, _host) ? self.release() : nullptr;
}

void *AddPublisher(void *_self, const char *_topic, const char *_type,
  const char *_nodeUuid)
{
  return Self(_self).AddPublisher(_topic, _type, _nodeUuid).release();
}

void RemovePublisher(void *_self, void *_publisher)
{
  Self(_self).RemovePublisher(
    std::unique_ptr<UdsPublisher>(&Publisher(_publisher)));
}

void *Loan(void *_self, void *_publisher, size_t _size)
{
  UdsPublisher &publisher = Publisher(_publisher);
  return Self(_self).Loan(publisher, publisher.prefix, _size);
}

void ReturnLoan(void *_self, void *_publisher, void *)
{
  Self(_self).ReturnLoan(Publisher(_publisher));
}

bool Publish(void *_self, void *_publisher, const char *_type,
  const void *_data, size_t _size)
{
  return Self(_self).Publish(Publisher(_publisher), _type,
    static_cast<const char *>(_data), _size);
}

bool SetSubscription(void *_self, const char *_topic,
  const char *const *_types, size_t _count)
{
  return Self(_self).SetSubscription(_topic,
    std::set<std::string>(_types, _types + _count));
}

bool AdvertiseService(void *_self, const char *_service,
  const char *_requestType, const char *_responseType, const char *_nodeUuid)
{
  return Self(_self).AdvertiseService(_service,
    std::string(_requestType) + " " + _responseType, _nodeUuid);
}

void UnadvertiseService(void *_self, const char *_service,
  const char *_nodeUuid)
{
  Self(_self).UnadvertiseService(_service, _nodeUuid);
}

bool SendRequest(void *_self, const gz_transport_request *_request)
{
  return Self(_self).SendRequest(*_request);
}

bool SendResponse(void *_self, const gz_transport_request *_request,
  bool _result, const void *_data, size_t _size)
{
  return Self(_self).SendResponse(*_request, _result,
    static_cast<const char *>(_data), _size);
}

const gz_transport_plugin kPlugin = {GZ_TRANSPORT_PLUGIN_ABI_VERSION, Init,
  AddPublisher, RemovePublisher, Loan, ReturnLoan, Publish, SetSubscription,
  AdvertiseService, UnadvertiseService, SendRequest, SendResponse};
}  // namespace

extern "C" __attribute__((visibility("default")))
const gz_transport_plugin *gz_transport_plugin_get()
{
  return &kPlugin;
}
