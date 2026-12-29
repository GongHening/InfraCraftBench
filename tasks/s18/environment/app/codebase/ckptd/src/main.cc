// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// ckptd: node-local checkpoint writer for Osprey training ranks.
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include "config.h"
#include "metrics.h"
#include "server.h"

namespace {

ckptd::Server* g_server = nullptr;

void OnSignal(int) {
  if (g_server != nullptr) g_server->Stop();
}

void Usage() {
  std::fprintf(stderr,
               "usage: ckptd [--config FILE] [--socket PATH] [--root DIR] [--metrics-port N]\n");
}

}  // namespace

int main(int argc, char** argv) {
  ckptd::Config config;
  std::string error;
  for (int i = 1; i < argc; ++i) {
    std::string flag = argv[i];
    if (i + 1 >= argc) {
      Usage();
      return 2;
    }
    std::string value = argv[++i];
    if (flag == "--config") {
      if (!ckptd::LoadConfig(value, &config, &error)) {
        std::fprintf(stderr, "ckptd: %s\n", error.c_str());
        return 2;
      }
    } else if (flag == "--socket") {
      config.socket_path = value;
    } else if (flag == "--root") {
      config.root = value;
    } else if (flag == "--metrics-port") {
      config.metrics_port = std::atoi(value.c_str());
    } else {
      Usage();
      return 2;
    }
  }
  std::signal(SIGPIPE, SIG_IGN);
  ckptd::Server server(config);
  if (!server.Listen(&error)) {
    std::fprintf(stderr, "ckptd: %s\n", error.c_str());
    return 1;
  }
  g_server = &server;
  std::signal(SIGTERM, OnSignal);
  std::signal(SIGINT, OnSignal);
  if (config.metrics_port > 0) {
    std::thread([port = config.metrics_port] {
      std::string metrics_error;
      if (!ckptd::ServeMetrics(port, &metrics_error)) {
        std::fprintf(stderr, "ckptd metrics disabled: %s\n", metrics_error.c_str());
      }
    }).detach();
  }
  std::fprintf(stderr, "ckptd: socket=%s root=%s compact_moments=%d\n", config.socket_path.c_str(),
               config.root.c_str(), config.compact_moments ? 1 : 0);
  server.Run();
  return 0;
}
