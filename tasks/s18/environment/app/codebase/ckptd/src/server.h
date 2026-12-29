// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// UNIX-socket front end of ckptd: one thread per client connection.
#pragma once

#include <atomic>
#include <string>

#include "store.h"

namespace ckptd {

class Server {
 public:
  explicit Server(const Config& config) : config_(config), store_(config) {}
  bool Listen(std::string* error);
  void Run();
  void Stop();

 private:
  void Handle(int fd);
  Config config_;
  Store store_;
  int listener_ = -1;
  std::atomic<bool> stopping_{false};
};

}  // namespace ckptd
