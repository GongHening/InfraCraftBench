// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "metrics.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include "frame.h"

namespace ckptd {

Counters& GlobalCounters() {
  static Counters counters;
  return counters;
}

std::string RenderMetrics() {
  Counters& c = GlobalCounters();
  std::string out;
  out += "# TYPE ckptd_bytes_written gauge\n";
  out += "ckptd_bytes_written " + std::to_string(c.bytes_written.load()) + "\n";
  out += "# TYPE ckptd_checkpoints_written gauge\n";
  out += "ckptd_checkpoints_written " + std::to_string(c.checkpoints_written.load()) + "\n";
  out += "# TYPE ckptd_write_errors gauge\n";
  out += "ckptd_write_errors " + std::to_string(c.write_errors.load()) + "\n";
  out += "# TYPE ckptd_last_write_ms gauge\n";
  out += "ckptd_last_write_ms " + std::to_string(c.last_write_ms.load()) + "\n";
  out += "# TYPE ckptd_active_transfers gauge\n";
  out += "ckptd_active_transfers " + std::to_string(c.active_transfers.load()) + "\n";
  return out;
}

bool ServeMetrics(int port, std::string* error) {
  int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    *error = std::string("metrics socket: ") + std::strerror(errno);
    return false;
  }
  int enable = 1;
  ::setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable));
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_ANY);
  address.sin_port = htons(static_cast<uint16_t>(port));
  if (::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 ||
      ::listen(listener, 16) != 0) {
    *error = std::string("metrics bind: ") + std::strerror(errno);
    ::close(listener);
    return false;
  }
  while (true) {
    int client = ::accept(listener, nullptr, nullptr);
    if (client < 0) {
      if (errno == EINTR) continue;
      break;
    }
    char request[1024];
    ssize_t got = ::read(client, request, sizeof(request) - 1);
    std::string response;
    if (got > 0 && std::strncmp(request, "GET /metrics", 12) == 0) {
      std::string body = RenderMetrics();
      response = "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: " +
                 std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n" + body;
    } else {
      response = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    }
    WriteAll(client, response.data(), response.size());
    ::close(client);
  }
  ::close(listener);
  return true;
}

}  // namespace ckptd
