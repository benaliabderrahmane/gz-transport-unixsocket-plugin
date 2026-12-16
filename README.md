# gz-transport-unixsocket-plugin

A transport plugin for [Gazebo Transport](https://github.com/gazebosim/gz-transport).
It sends messages between the processes of one Linux PC over Unix sockets and
shared memory, without the network. It is built on
[rmw_unix_socket_cpp](https://github.com/benaliabderrahmane/rmw_unix_socket_cpp).

## Requirements

Gazebo Transport must be able to load plugins. For now, only the
[`plugin-loader`](https://github.com/benaliabderrahmane/gz-transport/tree/plugin-loader)
branch of this fork can. Build and install it first, then compile the programs
that use it (Gazebo for example) once against it. The plugin also needs
[Gazebo Plugin](https://github.com/gazebosim/gz-plugin), as that branch does.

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
- When a subscriber is too slow, up to 1000 messages wait for its process in the
  memory of the publisher, as with ZeroMQ. With 4 MB messages that is 4 GB. The
  next messages are lost, and so is what still waits when the publisher exits.
  Requests and responses of services have no limit.
- Messages of one topic arrive in the order they were sent. If the subscriber is
  late, the order between different topics can change.
- No login or encryption: `GZ_TRANSPORT_USERNAME` and `GZ_TRANSPORT_PASSWORD`
  have no effect. Its files are private to your user, but every program that you
  run can read and send messages.

## Test

```bash
ctest --test-dir build --output-on-failure
```

One of the cases needs root, and is skipped without it.
