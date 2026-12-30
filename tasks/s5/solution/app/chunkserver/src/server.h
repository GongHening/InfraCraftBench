// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <sys/stat.h>

#include <atomic>
#include <cstdint>
#include <chrono>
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
  Response handle_peer(const Request& req);
  void heartbeat_loop();
  void scrub_loop();

 private:
  Response put_chunk(const Request& req, uint64_t object_id, uint32_t index);
  Response get_chunk(const Request& req, uint64_t object_id, uint32_t index);
  Response put_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position);
  Response get_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position);
  Response read_response(const Request& req, const std::string& path, uint64_t object_id, uint32_t index,
                         uint32_t generation = 0, uint32_t position = 0);
  Response fence(uint64_t epoch);
  Response encode(const Request& req);
  Response repair(const Request& req);
  Response reconstruct(const Request& req);
  Response reconstruct_fragment(const json::Value& body, uint64_t want, uint64_t offset,
                                uint64_t length, const std::string& checksum, const std::string& traffic_class = "");
  Response restore(const Request& req);
  Response discard(const Request& req);
  Response metrics();
  Response storage_inventory();
  Response corruption_inventory();
  ClientResponse background_call(const std::string& method, const std::string& url, HeaderList headers,
                                 const std::string& body, int timeout, const std::string& traffic_class);
  void pace_background(uint64_t bytes);
  static void lower_background_priority();
  void background_count(const std::string& traffic_class, uint64_t incoming, uint64_t outgoing);
  void corruption(const std::string& path, const Header& header);
  void corruption_resolved(const std::string& path);
  void scrub_alert(const std::string& details, const std::string& event);

  bool fetch_chunk(uint64_t object_id, const json::Value& chunk, std::string* data, std::string* error);
  std::string url_of(const std::string& node) const;
  void count(const std::string& op);

  const Inventory& inventory_;
  NodeInfo self_;
  Store store_;
  std::mutex epoch_mu_;
  uint64_t max_epoch_;
  std::mutex mu_;
  std::map<std::string, uint64_t> requests_;
  std::atomic<uint64_t> scrub_errors_{0};
  std::atomic<uint64_t> scrub_verified_bytes_{0};
  std::atomic<uint64_t> degraded_reads_{0};
  std::atomic<uint64_t> reconstruct_failures_{0};
  std::mutex background_mu_;
  std::map<std::string, uint64_t> background_bytes_;
  std::chrono::steady_clock::time_point background_next_;
  std::mutex corruption_mu_;
  std::map<std::string, std::string> corruptions_;
  uint64_t corrupt_replica_ = 0;
  uint64_t corrupt_fragment_ = 0;

  struct InventoryEntry {
    struct stat status;
    std::string json;
  };
  std::mutex inventory_mu_;
  std::map<std::string, InventoryEntry> inventory_cache_;
};

}  // namespace tw
