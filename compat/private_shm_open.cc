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

// What rmw_unix_socket_cpp calls instead of shm_open (see CMakeLists.txt), so
// that its files are private from the start. It makes them readable by everyone.

#undef shm_open
#include <sys/mman.h>

extern "C" int gz_uds_shm_open(const char *_name, int _flags, mode_t)
{
  return shm_open(_name, _flags, 0600);
}
