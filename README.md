# gz-transport-unixsocket-plugin

A transport plugin for [Gazebo Transport](https://github.com/gazebosim/gz-transport).
It sends messages between the processes of one Linux PC over Unix sockets and
shared memory, without the network. It is built on
[rmw_unix_socket_cpp](https://github.com/benaliabderrahmane/rmw_unix_socket_cpp).

## Requirements

Gazebo Transport must be able to load plugins. For now, only the
[`plugin-loader`](https://github.com/benaliabderrahmane/gz-transport/tree/plugin-loader)
branch of this fork can. Build and install it first, then compile the programs
that use it (Gazebo for example) once against it.

## Build

```bash
git clone --recurse-submodules https://github.com/benaliabderrahmane/gz-transport-unixsocket-plugin.git
cd gz-transport-unixsocket-plugin
cmake -B build -DCMAKE_PREFIX_PATH=<where gz-transport is installed>
cmake --build build
```

## Use

```bash
export LD_LIBRARY_PATH=$PWD/build:$LD_LIBRARY_PATH
export GZ_TRANSPORT_IMPLEMENTATION=unixsocket
gz sim shapes.sdf
```

Every process must use the same transport. To keep two groups of processes
apart, give each one its own number in `GZ_TRANSPORT_UDS_DOMAIN` (default:
1000).

## Limits

- One PC and one user. The plugin does not start if another user already has
  the same domain.
- A subscriber that reads too slowly loses messages. Requests and responses of
  services wait instead.
- Other users of the PC can read topic messages of 64 KiB and more. Do not use
  it on a PC that you share with users you do not trust.

## Test

```bash
ctest --test-dir build --output-on-failure
```

One of the cases needs root, and is skipped without it.
