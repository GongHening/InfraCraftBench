// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>

#include "http.h"
#include "inventory.h"
#include "json.h"
#include "store.h"

namespace tw {

constexpr uint64_t kChunkSize = 4ull << 20;

class ChunkServer {
 public:
  ChunkServer(const Inventory& inventory, const NodeInfo& self);

  Response handle(const Request& req);
  void heartbeat_loop();
  void scrub_loop();

 private:
  Response put_chunk(const Request& req, uint64_t object_id, uint32_t index);
  Response get_chunk(const Request& req, uint64_t object_id, uint32_t index);
  Response put_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position);
  Response get_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position);
  Response read_response(const Request& req, const std::string& path);
  Response encode(const Request& req);
  Response repair(const Request& req);
  Response reconstruct(const Request& req);
  Response metrics();

  bool fetch_chunk(uint64_t object_id, const json::Value& chunk, std::string* data, std::string* error);
  std::string url_of(const std::string& node) const;
  void count(const std::string& op);

  const Inventory& inventory_;
  NodeInfo self_;
  Store store_;
  std::mutex mu_;
  std::map<std::string, uint64_t> requests_;
  std::atomic<uint64_t> scrub_errors_{0};
};

}  // namespace tw
