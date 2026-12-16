// Stand-in for the ROS header of the same
// name, so rmw_unix_socket_cpp's transport sources (third_party/
// rmw_unix_socket_cpp) compile unmodified without ROS. Only what those
// sources use is declared.
#ifndef GZ_UDS_COMPAT_RCUTILS_LOGGING_MACROS_H_
#define GZ_UDS_COMPAT_RCUTILS_LOGGING_MACROS_H_

#include <chrono>
#include <cstdio>

#define GZ_UDS_LOG_(level, name, ...) \
  do { std::fprintf(stderr, "[%s] [%s] ", level, name); \
       std::fprintf(stderr, __VA_ARGS__); std::fputc('\n', stderr); } while (0)

#define GZ_UDS_LOG_THROTTLE_(level, period_ms, name, ...) \
  do { \
    static std::chrono::steady_clock::time_point gzUdsLast_{}; \
    const auto gzUdsNow_ = std::chrono::steady_clock::now(); \
    if (gzUdsNow_ - gzUdsLast_ >= std::chrono::milliseconds(period_ms)) { \
      gzUdsLast_ = gzUdsNow_; GZ_UDS_LOG_(level, name, __VA_ARGS__); } \
  } while (0)

#define RCUTILS_LOG_DEBUG_NAMED(name, ...) do {} while (0)
#define RCUTILS_LOG_INFO_NAMED(name, ...) GZ_UDS_LOG_("INFO", name, __VA_ARGS__)
#define RCUTILS_LOG_WARN_NAMED(name, ...) GZ_UDS_LOG_("WARN", name, __VA_ARGS__)
#define RCUTILS_LOG_ERROR_NAMED(name, ...) GZ_UDS_LOG_("ERROR", name, __VA_ARGS__)
#define RCUTILS_LOG_INFO_THROTTLE_NAMED(clock, period_ms, name, ...) \
  GZ_UDS_LOG_THROTTLE_("INFO", period_ms, name, __VA_ARGS__)
#define RCUTILS_LOG_WARN_THROTTLE_NAMED(clock, period_ms, name, ...) \
  GZ_UDS_LOG_THROTTLE_("WARN", period_ms, name, __VA_ARGS__)
#define RCUTILS_LOG_ERROR_THROTTLE_NAMED(clock, period_ms, name, ...) \
  GZ_UDS_LOG_THROTTLE_("ERROR", period_ms, name, __VA_ARGS__)

#endif
