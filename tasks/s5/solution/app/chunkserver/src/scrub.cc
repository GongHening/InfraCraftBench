// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include <algorithm>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <set>
#include <thread>

#include "server.h"

namespace tw {
namespace {

bool parse_object_id(const std::string& value, uint64_t* id) {
  auto parsed = std::from_chars(value.data(), value.data() + value.size(), *id, 16);
  return parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size();
}

bool identify(const std::string& path, Header* header) {
  auto fields = split(std::filesystem::path(path).stem().string(), '-');
  if (fields.size() < 3 || !parse_object_id(fields[1], &header->object_id)) return false;
  uint64_t number;
  if (!json::parse_u64(fields[2], &number) || number > UINT32_MAX) return false;
  if (fields[0] == "r" && fields.size() == 3) {
    header->kind = kKindReplica;
    header->chunk_index = static_cast<uint32_t>(number);
    return true;
  }
  if (fields[0] != "f" || fields.size() != 5) return false;
  header->kind = kKindFragment;
  header->stripe_index = static_cast<uint32_t>(number);
  if (!json::parse_u64(fields[3], &number) || number > UINT32_MAX) return false;
  header->generation = static_cast<uint32_t>(number);
  if (!json::parse_u64(fields[4], &number) || number > 8) return false;
  header->frag_index = static_cast<uint8_t>(number);
  header->chunk_index = header->stripe_index * 6 + header->frag_index;
  return true;
}

}  // namespace

void ChunkServer::scrub_alert(const std::string& details, const std::string& event) {
  if (inventory_.alert_url.empty()) return;
  const auto body = "{\"schema\":\"tidewater-alert-v1\",\"cluster_id\":" + json::quote(inventory_.cluster_id) +
      ",\"event_id\":" + json::quote(event) +
      ",\"alert\":\"scrub_corruption\",\"state\":\"firing\",\"details\":" + details + "}";
  for (int attempt = 0; attempt <= 5; ++attempt) {
    const auto reply = http_call("POST", inventory_.alert_url, {{"Content-Type", "application/json"}}, body, 5000);
    if (reply.status >= 200 && reply.status < 300) return;
    if (attempt < 5) std::this_thread::sleep_for(std::chrono::seconds(1));
  }
}

void ChunkServer::corruption(const std::string& path, const Header& header) {
  auto details = "{\"node\":" + json::quote(self_.id) + ",\"object_id\":" +
      json::quote(std::to_string(header.object_id)) + ",\"kind\":" +
      json::quote(header.kind == kKindReplica ? "replica" : "fragment");
  if (header.kind == kKindReplica || header.frag_index < 6)
    details += ",\"chunk_index\":" + std::to_string(header.chunk_index);
  if (header.kind == kKindFragment)
    details += ",\"stripe\":" + std::to_string(header.stripe_index) + ",\"frag_index\":" +
        std::to_string(header.frag_index) + ",\"generation\":" + std::to_string(header.generation);
  details += "}";
  uint64_t sequence;
  {
    std::lock_guard<std::mutex> lock(corruption_mu_);
    if (!corruptions_.emplace(path, details).second) return;
    if (header.kind == kKindReplica) ++corrupt_replica_;
    else ++corrupt_fragment_;
    sequence = corrupt_replica_ + corrupt_fragment_;
  }
  const auto timestamp = std::chrono::system_clock::now().time_since_epoch().count();
  auto event = self_.id + "/" + std::to_string(timestamp) + "/" + std::to_string(sequence);
  std::thread([this, details, event] { scrub_alert(details, event); }).detach();
}

// The report ends with the damaged file, not with the next scrub: metadata orders another
// repair for as long as it finds the report.
void ChunkServer::corruption_resolved(const std::string& path) {
  std::lock_guard<std::mutex> lock(corruption_mu_);
  corruptions_.erase(path);
}

Response ChunkServer::corruption_inventory() {
  std::lock_guard<std::mutex> lock(corruption_mu_);
  std::string body = "[";
  for (const auto& item : corruptions_) {
    if (body.size() > 1) body += ',';
    body += item.second;
  }
  return Response::json(200, body + ']');
}

void ChunkServer::scrub_loop() {
  lower_background_priority();
  const auto period = std::chrono::seconds(std::max<int64_t>(1, inventory_.setting("scrub_period_s", 86400)));
  auto next = std::chrono::steady_clock::now();
  while (true) {
    // The period runs from the beginning of one pass to that of the next, however long a pass takes.
    next = std::max(next + period, std::chrono::steady_clock::now());
    std::this_thread::sleep_until(next);
    bool complete = false;
    auto paths = store_.containers(&complete);
    std::set<std::string> active;
    for (const auto& path : paths) {
      Header header;
      std::string error;
      int status = store_.verify(path, &header, &error);
      if (status == 0) scrub_verified_bytes_ += header.payload_length;
      if (status == 2) complete = false;
      if (status == 1 && identify(path, &header)) {
        active.insert(path);
        corruption(path, header);
      }
    }
    if (complete) {
      std::lock_guard<std::mutex> lock(corruption_mu_);
      for (auto it = corruptions_.begin(); it != corruptions_.end();) {
        if (active.count(it->first)) ++it;
        else it = corruptions_.erase(it);
      }
    }
  }
}

}  // namespace tw
