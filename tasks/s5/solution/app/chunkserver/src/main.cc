// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// tidechunk: Tidewater chunk server. Usage: tidechunk --inventory FILE --node ID
#include <csignal>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>

#include "http.h"
#include "inventory.h"
#include "server.h"

int main(int argc, char** argv) {
  std::string inventory_path, node_id;
  for (int i = 1; i + 1 < argc; i += 2) {
    if (std::strcmp(argv[i], "--inventory") == 0) inventory_path = argv[i + 1];
    else if (std::strcmp(argv[i], "--node") == 0) node_id = argv[i + 1];
  }
  if (inventory_path.empty() || node_id.empty()) {
    std::fprintf(stderr, "usage: tidechunk --inventory FILE --node ID\n");
    return 2;
  }
  std::signal(SIGPIPE, SIG_IGN);
  tw::Inventory inventory;
  std::string error;
  if (!tw::load_inventory(inventory_path, &inventory, &error)) {
    std::fprintf(stderr, "inventory: %s\n", error.c_str());
    return 1;
  }
  const tw::NodeInfo* self = inventory.find(node_id);
  if (self == nullptr || self->role != "chunk") {
    std::fprintf(stderr, "node %s is not a chunk node in the inventory\n", node_id.c_str());
    return 1;
  }
  std::string host, path;
  int port = 0;
  if (!tw::split_url(self->url, &host, &port, &path)) {
    std::fprintf(stderr, "bad url %s\n", self->url.c_str());
    return 1;
  }
  static tw::ChunkServer server(inventory, *self);
  tw::HttpServer http(port, [](const tw::Request& req) { return server.handle(req); }, 256);
  int peer_port = 0;
  if (!tw::split_url(self->peer_url, &host, &peer_port, &path)) {
    std::fprintf(stderr, "bad peer_url %s\n", self->peer_url.c_str());
    return 1;
  }
  tw::HttpServer peer(peer_port, [](const tw::Request& req) { return server.handle_peer(req); }, 256);
  if (!peer.listen(&error) || !http.listen(&error)) {
    std::fprintf(stderr, "listen on %d: %s\n", port, error.c_str());
    return 1;
  }
  std::thread([&peer] { peer.serve(); }).detach();
  std::thread([] { server.heartbeat_loop(); }).detach();
  std::thread([] { server.scrub_loop(); }).detach();
  std::fprintf(stderr, "tidechunk %s serving on port %d\n", node_id.c_str(), port);
  http.serve();
  return 1;
}
