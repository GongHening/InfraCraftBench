// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "server.h"

#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <future>
#include <system_error>
#include <thread>
#include <vector>

#include "crc32c.h"
#include "rs.h"

namespace tw {
namespace {

bool parse_u32(const std::string& text, uint32_t* out) {
  uint64_t v;
  if (!json::parse_u64(text, &v) || v > 0xffffffffull) return false;
  *out = static_cast<uint32_t>(v);
  return true;
}

bool is_background_class(const std::string& name) {
  return name == "migration" || name == "repair" || name == "rollback" || name == "scrub";
}

bool parse_cycle(const Request& req, uint32_t* out) {
  const auto value = req.header("x-tide-replica-cycle");
  return parse_u32(value, out) && std::to_string(*out) == value;
}

std::string node_list_json(const std::vector<std::string>& nodes) {
  std::string out = "[";
  for (size_t i = 0; i < nodes.size(); ++i) out += (i ? "," : "") + json::quote(nodes[i]);
  return out + "]";
}

}  // namespace

ChunkServer::ChunkServer(const Inventory& inventory, const NodeInfo& self)
    : inventory_(inventory), self_(self), store_(self.data_dir), max_epoch_(store_.load_epoch()),
      background_bytes_(store_.load_background_bytes()) {}

std::string ChunkServer::url_of(const std::string& node) const {
  const NodeInfo* n = inventory_.find(node);
  return n ? n->url : std::string();
}

void ChunkServer::count(const std::string& op) {
  std::lock_guard<std::mutex> lock(mu_);
  ++requests_[op];
}

// The caller holds epoch_mu_ until a local metadata-ordered write or unlink finishes.
Response ChunkServer::fence(uint64_t epoch) {
  if (epoch < max_epoch_) return Response::error(409, "STALE_EPOCH", "metadata epoch is stale", false, true);
  if (epoch > max_epoch_) {
    if (!store_.save_epoch(epoch)) return Response::error(500, "IO_ERROR", "cannot persist metadata epoch", true, false);
    max_epoch_ = epoch;
  }
  return Response{};
}

void ChunkServer::lower_background_priority() {
  // Requests run on dedicated Linux threads, so prioritizing foreground work
  // does not change the process's listener or any foreground worker.
  (void)::setpriority(PRIO_PROCESS, 0, 10);
#ifdef SYS_ioprio_set
  constexpr int process = 1;
  constexpr int best_effort_lowest = (2 << 13) | 7;
  (void)::syscall(SYS_ioprio_set, process, 0, best_effort_lowest);
#endif
}

void ChunkServer::pace_background(uint64_t bytes) {
  if (!bytes) return;
  const auto node_rate = inventory_.setting("node_bg_bytes_per_s", 40'000'000);
  const auto rack_rate = inventory_.setting("rack_uplink_bg_bytes_per_s", 100'000'000);
  const auto rate = std::max<int64_t>(1, std::min(node_rate, rack_rate / 4) * 4 / 5);
  std::chrono::steady_clock::time_point send_at;
  {
    std::lock_guard<std::mutex> lock(background_mu_);
    const auto now = std::chrono::steady_clock::now();
    send_at = std::max(now, background_next_) + std::chrono::nanoseconds(bytes * 1'000'000'000 / rate);
    background_next_ = send_at;
  }
  std::this_thread::sleep_until(send_at);
}

void ChunkServer::background_count(const std::string& traffic_class, uint64_t incoming, uint64_t outgoing) {
  if ((!incoming && !outgoing) || !is_background_class(traffic_class)) return;
  // Publish both directions together, in the same order as the in-memory
  // increments. A slow writer must never overwrite a more recent snapshot.
  std::lock_guard<std::mutex> lock(background_mu_);
  background_bytes_[traffic_class + "/in"] += incoming;
  background_bytes_[traffic_class + "/out"] += outgoing;
  // An I/O error on telemetry must not fail a durable transfer. The next
  // exchange retries with the full cumulative totals, including this one.
  if (!store_.save_background_bytes(background_bytes_))
    std::fprintf(stderr, "failed to checkpoint background byte counters on %s\n", self_.id.c_str());
}

Response ChunkServer::handle_peer(const Request& req) {
  auto traffic_class = req.header("x-tide-background-class");
  const bool background = is_background_class(traffic_class);
  if (background) lower_background_priority();
  auto reply = handle(req);
  if (background) {
    pace_background(reply.body.size());
    background_count(traffic_class, req.body.size(), reply.body.size());
  }
  return reply;
}

ClientResponse ChunkServer::background_call(const std::string& method, const std::string& url,
                                             HeaderList headers, const std::string& body, int timeout,
                                             const std::string& traffic_class) {
  if (!traffic_class.empty()) {
    headers.emplace_back("x-tide-background-class", traffic_class);
    pace_background(body.size());
  }
  auto reply = http_call(method, url, headers, body, timeout);
  if (!traffic_class.empty()) {
    background_count(traffic_class, reply.body.size(), body.size());
  }
  return reply;
}

Response ChunkServer::handle(const Request& req) {
  std::vector<std::string> parts = split(req.path, '/');
  // parts[0] is empty because paths start with '/'.
  auto at = [&](size_t i) { return i < parts.size() ? parts[i] : std::string(); };
  const std::string& m = req.method;
  if (req.path == "/healthz") return Response::json(200, "{\"ready\":true,\"node\":" + json::quote(self_.id) + "}");
  if (req.path == "/metrics") return metrics();
  if (req.path == "/internal/v1/corruptions" && m == "GET") return corruption_inventory();
  if (req.path == "/internal/v1/storage_inventory" && m == "GET") return storage_inventory();
  if (req.path == "/internal/v1/epoch" && m == "GET") {
    std::lock_guard<std::mutex> lock(epoch_mu_);
    return Response::json(200, "{\"node\":" + json::quote(self_.id) + ",\"max_epoch\":\"" +
                               std::to_string(max_epoch_) + "\"}");
  }
  const bool coordinator = m == "POST" && (req.path == "/internal/v1/encode" || req.path == "/internal/v1/repair" || req.path == "/internal/v1/restore");
  if (coordinator) lower_background_priority();
  const bool discarding = m == "POST" && req.path == "/internal/v1/discard";
  const bool ordered = coordinator || discarding || m == "DELETE" ||
                       (m == "PUT" && (at(2) == "fragments" || !req.header("x-tide-meta-epoch").empty()));
  std::unique_lock<std::mutex> admission(epoch_mu_, std::defer_lock);
  if (ordered) {
    uint64_t epoch;
    if (!json::parse_u64(req.header("x-tide-meta-epoch"), &epoch))
      return Response::error(400, "INVALID_ARGUMENT", "a metadata epoch is required", false, true);
    const auto deadline_header = req.header("x-tide-lease-deadline-ms");
    if (!deadline_header.empty()) {
      uint64_t deadline;
      if (!json::parse_u64(deadline_header, &deadline))
        return Response::error(400, "INVALID_ARGUMENT", "invalid lease deadline", false, true);
      auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      if (deadline <= static_cast<uint64_t>(now)) {
        bool live = false;
        for (const auto& witness : inventory_.with_role("witness")) {
          auto start = std::chrono::steady_clock::now();
          auto response = http_call("GET", witness.url + "/v1/lease", {}, "", 1000);
          json::Value lease;
          std::string error;
          auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::steady_clock::now() - start).count();
          live = response.status == 200 && json::parse(response.body, &lease, &error) &&
                 lease.u64("epoch") == epoch && lease.u64("expires_in_ms") > static_cast<uint64_t>(elapsed);
        }
        if (!live) return Response::error(409, "STALE_EPOCH", "metadata lease expired", false, true);
      }
    }
    admission.lock();
    auto gate = fence(epoch);
    if (gate.status != 200) return gate;
    // Coordinators send conditional writes, including to this same node.
    if (coordinator) admission.unlock();
  }
  if (req.path == "/internal/v1/encode" && m == "POST") return encode(req);
  if (req.path == "/internal/v1/repair" && m == "POST") return repair(req);
  if (req.path == "/internal/v1/restore" && m == "POST") return restore(req);
  if (discarding) return discard(req);
  if (req.path == "/v1/reconstruct" && m == "POST") return reconstruct(req);
  uint64_t object_id = 0;
  uint32_t a = 0, b = 0;
  if (at(1) == "v1" && at(2) == "chunks" && parts.size() == 5 && json::parse_u64(at(3), &object_id) &&
      parse_u32(at(4), &a)) {
    if (m == "PUT") return put_chunk(req, object_id, a);
    if (m == "GET") return get_chunk(req, object_id, a);
    if (m == "DELETE") {
      count("delete_chunk");
      uint32_t cycle;
      if (!parse_cycle(req, &cycle))
        return Response::error(400, "INVALID_ARGUMENT", "a replica cycle is required", false, true);
      // The admission lock spans the *on-disk* header check and unlink.
      // Rechecking metadata here would race a replacement on this node.
      const auto path = store_.replica_path(object_id, a);
      const auto current = store_.read(path, 0, 0, false);
      if (current.status == 404) return Response{204, {}, ""};
      const auto& h = current.header;
      if (current.status != 200 || h.kind != kKindReplica || h.object_id != object_id ||
          h.chunk_index != a || (h.version != 1 && h.version != 2))
        return Response::error(500, "IO_ERROR", "cannot verify replica identity", true, true);
      if (h.replica_cycle != cycle)
        return Response::error(409, "STALE_REPLICA", "different replica cycle", false, true);
      if (!store_.remove(path))
        return Response::error(500, "IO_ERROR", "cannot remove replica", true, false);
      corruption_resolved(path);
      return Response{204, {}, ""};
    }
  }
  if (at(1) == "v1" && at(2) == "fragments" && parts.size() == 6 && json::parse_u64(at(3), &object_id) &&
      parse_u32(at(4), &a) && parse_u32(at(5), &b) && b < static_cast<uint32_t>(rs::kTotal)) {
    if (m == "PUT") return put_fragment(req, object_id, a, b);
    if (m == "GET") return get_fragment(req, object_id, a, b);
    if (m == "DELETE") {
      count("delete_fragment");
      std::string raw;
      uint32_t generation;
      if (!req.param("generation", &raw) || !parse_u32(raw, &generation) || !generation)
        return Response::error(400, "INVALID_ARGUMENT", "valid generation required", false, true);
      const auto path = store_.fragment_path(object_id, a, b, generation);
      if (!store_.remove(path))
        return Response::error(500, "IO_ERROR", "cannot remove fragment", true, false);
      corruption_resolved(path);
      return Response{204, {}, ""};
    }
  }
  return Response::error(404, "INVALID_ARGUMENT", "no such endpoint", false, true);
}

Response ChunkServer::put_chunk(const Request& req, uint64_t object_id, uint32_t index) {
  count("put_chunk");
  uint32_t expected = 0;
  uint64_t object_size = 0;
  if (!parse_crc_hex(req.header("x-tide-crc32c"), &expected) ||
      !json::parse_u64(req.header("x-tide-object-size"), &object_size) || req.body.size() > kChunkSize) {
    return Response::error(400, "INVALID_ARGUMENT", "missing or malformed chunk headers", false, true);
  }
  if (crc32c(req.body) != expected) return Response::error(400, "CRC_MISMATCH", "body does not match x-tide-crc32c", false, true);
  const uint64_t chunk_start = uint64_t(index) * kChunkSize;
  if (chunk_start >= object_size || req.body.size() != std::min(kChunkSize, object_size - chunk_start))
    return Response::error(400, "INVALID_ARGUMENT", "replica length does not match object size", false, true);
  Header h;
  h.version = 2;
  h.kind = kKindReplica;
  h.object_id = object_id;
  h.chunk_index = index;
  h.stripe_index = UINT32_MAX;
  h.frag_index = UINT8_MAX;
  h.object_size = object_size;
  const bool ordered = !req.header("x-tide-meta-epoch").empty();
  if (ordered) {
    json::parse_u64(req.header("x-tide-meta-epoch"), &h.meta_epoch);
    if (!parse_cycle(req, &h.replica_cycle))
      return Response::error(400, "INVALID_ARGUMENT", "a replica cycle is required", false, true);
  }
  bool existed = false;
  {
    // Ordered requests already hold epoch_mu_. Serialize uploads too, but
    // release their lock before HTTP fan-out to avoid cross-node deadlocks.
    std::unique_lock<std::mutex> publication(epoch_mu_, std::defer_lock);
    if (!ordered) publication.lock();
    const auto path = store_.replica_path(object_id, index);
    const auto previous = store_.read(path, 0, 0, false);
    if (previous.status == 200) {
      if (!ordered && previous.header.payload_crc != expected)
        return Response::error(409, "EXISTS_DIFFERENT", "replica content changed", false, true);
      if (previous.header.replica_cycle > h.replica_cycle) {
        // An identical late 1.4 upload is idempotent. Never republish it
        // with cycle zero or fan it out to its old placement.
        if (!ordered) {
          const auto existing = store_.read(path, 0, 0, true);
          if (existing.status == 200 && existing.data == req.body)
            return Response::json(200, "{\"stored\":[" + json::quote(self_.id) + "]}");
        }
        return Response::error(409, "STALE_REPLICA", "cannot roll back replica cycle", false, true);
      }
      existed = previous.header.replica_cycle == h.replica_cycle && store_.read(path, 0, 0, true).data == req.body;
    } else if (previous.status != 404 && !ordered) {
      // The cycle of an unreadable replica is unknown and an upload must not reset it.
      // Metadata knows the cycle, so its repair replaces the file.
      return Response::error(500, "IO_ERROR", "cannot verify prior replica", true, true);
    }
    std::string error;
    // An identical replica is written again: it may have been published without being durable.
    if (!store_.write(path, h, req.body, true, &error))
      return Response::error(500, "IO_ERROR", error, false, false);
    corruption_resolved(path);
  }
  std::vector<std::string> stored{self_.id};
  bool failed = false;
  if (req.header("x-tide-forwarded").empty()) {
    const auto path = "/v1/chunks/" + std::to_string(object_id) + "/" + std::to_string(index);
    const HeaderList headers{{"x-tide-crc32c", req.header("x-tide-crc32c")},
                             {"x-tide-object-size", req.header("x-tide-object-size")},
                             {"x-tide-upload-id", req.header("x-tide-upload-id")}, {"x-tide-forwarded", "1"}};
    std::vector<std::pair<std::string, std::future<ClientResponse>>> pending;
    auto collect = [&] {
      for (auto& peer : pending) {
        auto reply = peer.second.get();
        if (reply.status == 200 || reply.status == 201) stored.push_back(peer.first);
        else failed = true;
        if (reply.status == 201) existed = false;
      }
      pending.clear();
    };
    for (const std::string& node : split(req.header("x-tide-replicas"), ',')) {
      if (node.empty() || node == self_.id) continue;
      const std::string url = url_of(node);
      if (url.empty()) {
        failed = true;
        continue;
      }
      if (pending.size() == 2) collect();
      auto send = [&, url] { return http_call("PUT", url + path, headers, req.body, 10000); };
      try {
        pending.emplace_back(node, std::async(std::launch::async, send));
      } catch (const std::system_error&) {
        // A constrained node can still fan out sequentially after thread exhaustion.
        pending.emplace_back(node, std::async(std::launch::deferred, send));
      }
    }
    collect();
  }
  if (!ordered && !failed && stored.size() == 3) {
    // A holder can disappear between the upload acknowledgement and commit.
    // Preserve the successful fan-out and its checksum in replicated metadata.
    const auto receipt = "{\"upload_id\":" + json::quote(req.header("x-tide-upload-id")) +
                         ",\"object_id\":" + json::quote(std::to_string(object_id)) +
                         ",\"size\":" + json::quote(std::to_string(object_size)) +
                         ",\"index\":" + std::to_string(index) +
                         ",\"crc32c\":" + json::quote(crc_hex(expected)) +
                         ",\"nodes\":" + node_list_json(stored) + "}";
    failed = true;
    for (const auto& meta : inventory_.with_role("meta")) {
      auto reply = http_call("POST", meta.url + "/internal/v1/chunk-stored",
                             {{"Content-Type", "application/json"}}, receipt, 5000);
      if (reply.status == 204) {
        failed = false;
        break;
      }
    }
  }
  if (failed) {
    return Response::json(502, "{\"code\":\"REPLICATION_FAILED\",\"message\":\"replica fan-out failed\",\"retryable\":true,"
                               "\"definite\":false,\"stored\":" + node_list_json(stored) + "}");
  }
  return Response::json(existed ? 200 : 201, "{\"stored\":" + node_list_json(stored) + "}");
}

Response ChunkServer::read_response(const Request& req, const std::string& path, uint64_t object_id, uint32_t index,
                                    uint32_t generation, uint32_t position) {
  std::string raw_offset, raw_length;
  uint64_t offset = 0, length = 0;
  bool has_offset = req.param("offset", &raw_offset);
  bool has_length = req.param("length", &raw_length);
  if ((has_offset && !json::parse_u64(raw_offset, &offset)) || (has_length && !json::parse_u64(raw_length, &length))) {
    return Response::error(400, "INVALID_ARGUMENT", "offset and length must be decimal", false, true);
  }
  ReadResult r = store_.read(path, offset, has_length ? length : UINT64_MAX, !has_offset && !has_length);
  switch (r.status) {
    case 404: return Response::error(410, "STALE_LAYOUT", "no such container", true, true);
    case 416: return Response::error(416, "INVALID_RANGE", "offset beyond payload", false, true);
    case 500: {
      ++scrub_errors_;
      Header identity;
      identity.object_id = object_id;
      identity.kind = generation ? kKindFragment : kKindReplica;
      identity.generation = generation;
      identity.stripe_index = generation ? index : 0;
      identity.frag_index = position;
      identity.chunk_index = generation ? index * rs::kData + position : index;
      corruption(path, identity);
      return Response::error(500, "CORRUPT", r.error, true, true);
    }
    default: break;
  }
  const auto& h = r.header;
  bool matches = h.object_id == object_id;
  if (generation) {
    matches = matches && h.version == 2 && h.codec == 1 && h.kind == kKindFragment && h.generation == generation &&
              h.stripe_index == index && h.frag_index == position;
  } else {
    matches = matches && h.kind == kKindReplica && h.chunk_index == index;
  }
  if (!matches) return Response::error(410, "STALE_LAYOUT", "container identity differs", true, true);
  Response resp;
  resp.status = 200;
  resp.headers.emplace_back("Content-Type", "application/octet-stream");
  resp.headers.emplace_back("x-tide-crc32c", crc_hex(crc32c(r.data)));
  resp.headers.emplace_back("x-tide-payload-length", std::to_string(r.payload_length));
  resp.body = std::move(r.data);
  return resp;
}

Response ChunkServer::get_chunk(const Request& req, uint64_t object_id, uint32_t index) {
  count("get_chunk");
  return read_response(req, store_.replica_path(object_id, index), object_id, index);
}

Response ChunkServer::get_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position) {
  count("get_fragment");
  std::string raw;
  uint32_t generation;
  if (!req.param("generation", &raw) || !parse_u32(raw, &generation) || !generation)
    return Response::error(400, "INVALID_ARGUMENT", "valid generation required", false, true);
  return read_response(req, store_.fragment_path(object_id, stripe, position, generation),
                       object_id, stripe, generation, position);
}

Response ChunkServer::put_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position) {
  count("put_fragment");
  uint64_t object_size = 0;
  if (!json::parse_u64(req.header("x-tide-object-size"), &object_size)) {
    return Response::error(400, "INVALID_ARGUMENT", "x-tide-object-size required", false, true);
  }
  uint64_t base = uint64_t(stripe) * rs::kData * kChunkSize;
  uint32_t generation, checksum;
  uint64_t epoch;
  if (base >= object_size || !parse_u32(req.header("x-tide-generation"), &generation) || !generation ||
      !parse_crc_hex(req.header("x-tide-crc32c"), &checksum) ||
      !json::parse_u64(req.header("x-tide-meta-epoch"), &epoch))
    return Response::error(400, "INVALID_ARGUMENT", "invalid fragment metadata", false, true);
  Header h;
  h.version = 2;
  h.codec = 1;
  h.kind = kKindFragment;
  h.object_id = object_id;
  h.stripe_index = stripe;
  h.generation = generation;
  h.meta_epoch = epoch;
  h.frag_index = static_cast<uint8_t>(position);
  h.data_count = static_cast<uint8_t>(std::min<uint64_t>(rs::kData, 1 + (object_size - base - 1) / kChunkSize));
  h.parity_length = std::min(kChunkSize, object_size - base);
  h.object_size = object_size;
  h.chunk_index = UINT32_MAX;
  uint64_t expected_length = h.parity_length;
  if (position < rs::kData) {
    if (position >= h.data_count) return Response::error(400, "INVALID_ARGUMENT", "virtual fragment", false, true);
    h.chunk_index = stripe * rs::kData + position;
    expected_length = std::min(kChunkSize, object_size - base - position * kChunkSize);
  }
  if (req.body.size() != expected_length || crc32c(req.body) != checksum)
    return Response::error(400, "CRC_MISMATCH", "fragment length or CRC mismatch", false, true);
  std::string error;
  const auto path = store_.fragment_path(object_id, stripe, position, generation);
  if (!store_.write(path, h, req.body, true, &error)) {
    return Response::error(500, "IO_ERROR", error, false, false);
  }
  corruption_resolved(path);
  return Response::json(201, "{\"stored\":true}");
}

bool ChunkServer::fetch_chunk(uint64_t object_id, const json::Value& chunk, std::string* data, std::string* error) {
  uint32_t index = static_cast<uint32_t>(chunk.u64("index"));
  uint32_t checksum = 0;
  if (!parse_crc_hex(chunk.str("crc32c"), &checksum)) {
    *error = "chunk has no checksum";
    return false;
  }
  ReadResult local = store_.read(store_.replica_path(object_id, index), 0, 0, true);
  if (local.status == 200 && crc32c(local.data) == checksum) {
    *data = std::move(local.data);
    return true;
  }
  const json::Value* sources = chunk.get("sources");
  if (sources == nullptr) {
    *error = "chunk has no sources";
    return false;
  }
  for (const json::Value& src : sources->items) {
    std::string url = src.str("url");
    if (url.empty()) continue;
    ClientResponse r = background_call("GET", url + "/v1/chunks/" + std::to_string(object_id) + "/" + std::to_string(index), {}, "", 2000, "migration");
    if (r.status == 200 && crc32c(r.body) == checksum) {
      *data = std::move(r.body);
      return true;
    }
  }
  *error = "no source returned chunk " + std::to_string(index);
  return false;
}

Response ChunkServer::encode(const Request& req) {
  count("encode");
  json::Value body;
  std::string error;
  if (!json::parse(req.body, &body, &error)) return Response::error(400, "INVALID_ARGUMENT", error, false, true);
  uint64_t object_id = body.u64("object_id");
  uint32_t stripe = static_cast<uint32_t>(body.u64("stripe"));
  const json::Value* chunks = body.get("chunks");
  const json::Value* targets = body.get("targets");
  if (object_id == 0 || chunks == nullptr || targets == nullptr || chunks->items.empty() ||
      chunks->items.size() > static_cast<size_t>(rs::kData)) {
    return Response::error(400, "INVALID_ARGUMENT", "malformed encode request", false, true);
  }
  std::vector<std::string> data(chunks->items.size());
  for (size_t j = 0; j < chunks->items.size(); ++j) {
    if (!fetch_chunk(object_id, chunks->items[j], &data[j], &error)) return Response::error(503, "UNAVAILABLE", error, true, true);
  }
  std::vector<std::string> parity;
  rs::encode(data, &parity);
  std::string object_size = body.str("object_size", "0");
  for (const json::Value& t : targets->items) {
    uint32_t position = static_cast<uint32_t>(t.u64("frag_index"));
    std::string url = t.str("url");
    if (position >= static_cast<uint32_t>(rs::kTotal) || url.empty()) {
      return Response::error(400, "INVALID_ARGUMENT", "bad target", false, true);
    }
    if (position < rs::kData && position >= data.size()) continue;
    const std::string& payload = position < static_cast<uint32_t>(rs::kData) ? data[position] : parity[position - rs::kData];
    ClientResponse r = background_call("PUT", url + "/v1/fragments/" + std::to_string(object_id) + "/" + std::to_string(stripe) + "/" + std::to_string(position),
                                 {{"x-tide-object-size", object_size}, {"x-tide-generation", std::to_string(body.u64("generation"))},
                                  {"x-tide-crc32c", crc_hex(crc32c(payload))}, {"x-tide-meta-epoch", req.header("x-tide-meta-epoch")},
                                  {"x-tide-lease-deadline-ms", req.header("x-tide-lease-deadline-ms")}},
                                 payload, 3000, "migration");
    if (r.status != 201) {
      return Response::error(502, "UNAVAILABLE", "fragment " + std::to_string(position) + " write failed: " + r.error, true, false);
    }
  }
  return Response::json(200, "{\"fragments\":" + std::to_string(targets->items.size()) + "}");
}

Response ChunkServer::repair(const Request& req) {
  count("repair");
  json::Value body;
  std::string error;
  if (!json::parse(req.body, &body, &error)) return Response::error(400, "INVALID_ARGUMENT", error, false, true);
  uint64_t object_id = body.u64("object_id");
  uint32_t index = static_cast<uint32_t>(body.u64("index"));
  const json::Value* target = body.get("target");
  std::string url = target ? target->str("url") : "";
  if (object_id == 0 || url.empty()) return Response::error(400, "INVALID_ARGUMENT", "malformed repair request", false, true);
  ReadResult local = store_.read(store_.replica_path(object_id, index), 0, 0, true);
  if (local.status != 200 || local.header.replica_cycle != body.u64("replica_cycle", UINT64_MAX) ||
      local.data.size() != body.u64("length") ||
      crc_hex(crc32c(local.data)) != body.str("crc32c"))
    return Response::error(503, "UNAVAILABLE", "no verified local replica: " + local.error, true, true);
  ClientResponse r = background_call("PUT", url + "/v1/chunks/" + std::to_string(object_id) + "/" + std::to_string(index),
                               {{"x-tide-crc32c", crc_hex(crc32c(local.data))},
                                {"x-tide-object-size", body.str("object_size", "0")},
                                {"x-tide-meta-epoch", req.header("x-tide-meta-epoch")},
                                {"x-tide-lease-deadline-ms", req.header("x-tide-lease-deadline-ms")},
                                {"x-tide-replica-cycle", std::to_string(local.header.replica_cycle)},
                                {"x-tide-replicas", target->str("node")},
                                {"x-tide-forwarded", "1"}},
                               local.data, 3000, body.str("class", "repair"));
  if (r.status != 201 && r.status != 200) return Response::error(502, "UNAVAILABLE", "copy failed: " + r.error, true, false);
  return Response::json(200, "{\"repaired\":true}");
}

Response ChunkServer::reconstruct(const Request& req) {
  json::Value body;
  std::string error;
  if (!json::parse(req.body, &body, &error)) return Response::error(400, "INVALID_ARGUMENT", error, false, true);
  auto reply = reconstruct_fragment(body, body.u64("frag_index"), body.u64("offset"),
                                    body.u64("length"), body.str("chunk_crc32c"));
  if (reply.status == 200) ++degraded_reads_;
  if (reply.status == 503) ++reconstruct_failures_;
  return reply;
}

Response ChunkServer::reconstruct_fragment(const json::Value& body, uint64_t want, uint64_t offset,
                                            uint64_t length, const std::string& checksum, const std::string& traffic_class) {
  count("reconstruct");
  std::string error;
  uint64_t object_id = body.u64("object_id");
  uint32_t stripe = static_cast<uint32_t>(body.u64("stripe"));
  const auto* sources = body.get("sources");
  const uint64_t generation = body.u64("generation");
  const uint64_t object_size = body.u64("object_size");
  uint64_t base = uint64_t(stripe) * rs::kData * kChunkSize;
  uint32_t expected;
  if (!object_id || !generation || generation > UINT32_MAX || base >= object_size ||
      !sources || !parse_crc_hex(checksum, &expected))
    return Response::error(400, "INVALID_ARGUMENT", "invalid reconstruction", false, true);
  unsigned d = std::min<uint64_t>(rs::kData, 1 + (object_size - base - 1) / kChunkSize);
  if (want >= d) return Response::error(400, "INVALID_ARGUMENT", "invalid data index", false, true);
  uint64_t padded = std::min(kChunkSize, object_size - base);
  auto size_of = [&](unsigned pos) {
    return pos < d ? std::min(kChunkSize, object_size - base - pos * kChunkSize) : padded;
  };
  if (offset > size_of(want)) return Response::error(416, "INVALID_RANGE", "offset beyond data", false, true);
  auto success = [&](const std::string& complete) {
    Response reply;
    reply.body = complete.substr(offset, std::min(length, size_of(want) - offset));
    reply.headers.emplace_back("Content-Type", "application/octet-stream");
    reply.headers.emplace_back("x-tide-crc32c", crc_hex(crc32c(reply.body)));
    reply.headers.emplace_back("x-tide-payload-length", std::to_string(size_of(want)));
    return reply;
  };
  std::vector<std::string> pieces(rs::kTotal);
  unsigned known = 0;
  for (unsigned j = d; j < rs::kData; ++j) {
    pieces[j].resize(padded, 0);
    known |= 1u << j;
  }
  // The wanted fragment is enough on its own if it can still be read, so it comes first.
  std::vector<const json::Value*> order;
  for (const auto& source : sources->items)
    order.insert(source.u64("frag_index", UINT64_MAX) == want ? order.begin() : order.end(), &source);
  for (const auto* source : order) {
    uint64_t j = source->u64("frag_index");
    if (j >= rs::kTotal || (known & (1u << j))) continue;
    auto url = source->str("url") + "/v1/fragments/" + std::to_string(object_id) + "/" +
               std::to_string(stripe) + "/" + std::to_string(j) + "?generation=" + std::to_string(generation);
    auto reply = background_call("GET", url, {}, "", 2000, traffic_class);
    uint32_t received;
    if (reply.status != 200 || reply.body.size() != size_of(j) ||
        !parse_crc_hex(reply.header("x-tide-crc32c"), &received) || crc32c(reply.body) != received) continue;
    if (j == want) {
      if (received == expected) return success(reply.body);
      continue;
    }
    pieces[j] = std::move(reply.body);
    pieces[j].resize(padded, 0);
    unsigned newest = 1u << j;
    known |= newest;
    // Every newly available combination is checked once, including alternate parity rows.
    for (unsigned mask = known; mask; mask = (mask - 1) & known) {
      if (!(mask & newest) || __builtin_popcount(mask) != rs::kData) continue;
      std::vector<bool> present(rs::kTotal);
      std::vector<std::string> attempt(rs::kTotal);
      for (int k = 0; k < rs::kTotal; ++k) if (mask & (1u << k)) {
        present[k] = true;
        attempt[k] = pieces[k];
      }
      if (!rs::reconstruct(&attempt, present, &error)) continue;
      attempt[want].resize(size_of(want));
      if (crc32c(attempt[want]) == expected) return success(attempt[want]);
    }
  }
  return Response::error(503, "DATA_UNAVAILABLE", "no verified reconstruction", true, true);
}

Response ChunkServer::restore(const Request& req) {
  json::Value body;
  std::string error;
  if (!json::parse(req.body, &body, &error))
    return Response::error(400, "INVALID_ARGUMENT", error, false, true);
  const auto* chunks = body.get("chunks");
  if (!chunks || chunks->items.empty())
    return Response::error(400, "INVALID_ARGUMENT", "missing restore chunks", false, true);
  auto traffic_class = body.str("class", "rollback");
  const auto* fragment = body.get("fragment_target");
  const auto wanted = fragment ? fragment->u64("frag_index", UINT64_MAX) : UINT64_MAX;
  std::vector<std::string> data(chunks->items.size());
  for (const auto& ch : chunks->items) {
    auto pos = ch.u64("frag_index", UINT64_MAX);
    if (pos >= data.size()) return Response::error(400, "INVALID_ARGUMENT", "bad restore chunk index", false, true);
    if (wanted < rs::kData && wanted != pos) continue;
    auto checksum = ch.str("crc32c");
    auto decoded = reconstruct_fragment(body, pos, 0, ch.u64("length"), checksum, traffic_class);
    if (decoded.status != 200) return decoded;
    data[pos] = std::move(decoded.body);
    if (fragment) continue;
    auto* targets = ch.get("targets");
    if (!targets || targets->items.size() != 3)
      return Response::error(400, "INVALID_ARGUMENT", "restore needs three targets", false, true);
    auto path = "/v1/chunks/" + body.str("object_id") + "/" +
                std::to_string(body.u64("stripe") * rs::kData + pos);
    for (const auto& target : targets->items) {
      auto reply = background_call("PUT", target.text + path,
          {{"x-tide-crc32c", checksum}, {"x-tide-object-size", body.str("object_size")},
           {"x-tide-replica-cycle", std::to_string(body.u64("replica_cycle", UINT64_MAX))},
           {"x-tide-forwarded", "1"}, {"x-tide-meta-epoch", req.header("x-tide-meta-epoch")},
                                  {"x-tide-lease-deadline-ms", req.header("x-tide-lease-deadline-ms")}},
          data[pos], 3000, traffic_class);
      if (reply.status != 200 && reply.status != 201)
        return Response::error(503, "UNAVAILABLE", "restore target failed: " + reply.error, true, false);
    }
  }
  if (fragment) {
    if (wanted >= rs::kTotal || (wanted < rs::kData && wanted >= data.size()))
      return Response::error(400, "INVALID_ARGUMENT", "bad fragment target", false, true);
    std::vector<std::string> parity;
    if (wanted >= rs::kData) rs::encode(data, &parity);
    const auto& payload = wanted < rs::kData ? data[wanted] : parity[wanted - rs::kData];
    auto path = "/v1/fragments/" + body.str("object_id") + "/" +
        std::to_string(body.u64("stripe")) + "/" + std::to_string(wanted);
    auto reply = background_call("PUT", fragment->str("url") + path,
        {{"x-tide-crc32c", crc_hex(crc32c(payload))}, {"x-tide-object-size", body.str("object_size")},
         {"x-tide-generation", std::to_string(body.u64("generation"))}, {"x-tide-meta-epoch", req.header("x-tide-meta-epoch")},
                                  {"x-tide-lease-deadline-ms", req.header("x-tide-lease-deadline-ms")}},
        payload, 3000, traffic_class);
    if (reply.status != 201)
      return Response::error(503, "UNAVAILABLE", "fragment restore failed: " + reply.error, true, false);
  }
  return Response::json(200, "{\"restored\":true}");
}

// Removes a container that fails verification from a location that no layout names. No
// repair would replace it, and a replica without a readable cycle cannot be deleted by one.
Response ChunkServer::discard(const Request& req) {
  count("discard");
  json::Value body;
  std::string error;
  if (!json::parse(req.body, &body, &error)) return Response::error(400, "INVALID_ARGUMENT", error, false, true);
  auto field = [&](const char* name) { return static_cast<uint32_t>(body.u64(name)); };
  const auto path = body.str("kind") == "replica"
      ? store_.replica_path(body.u64("object_id"), field("chunk_index"))
      : store_.fragment_path(body.u64("object_id"), field("stripe"), field("frag_index"), field("generation"));
  if (store_.exists(path)) {
    Header header;
    const int state = store_.verify(path, &header, &error);
    if (state == 0) return Response::error(409, "INVALID_STATE", "container is valid", false, true);
    if (state == 2 || !store_.remove(path))
      return Response::error(500, "IO_ERROR", "cannot remove container", true, false);
  }
  corruption_resolved(path);
  return Response{204, {}, ""};
}

Response ChunkServer::metrics() {
  std::string out = "# TYPE tidewater_chunk_requests_total counter\n";
  {
    std::lock_guard<std::mutex> lock(mu_);
    for (const auto& kv : requests_) {
      out += "tidewater_chunk_requests_total{op=\"" + kv.first + "\"} " + std::to_string(kv.second) + "\n";
    }
  }
  out += "# TYPE tidewater_chunk_bytes gauge\n";
  out += "tidewater_chunk_bytes{node_id=\"" + self_.id + "\"} " + std::to_string(store_.used_bytes()) + "\n";
  out += "# TYPE tidechunk_scrub_errors counter\n";
  out += "tidechunk_scrub_errors " + std::to_string(scrub_errors_.load()) + "\n";
  const auto node = "{node=" + json::quote(self_.id);
  auto append_node = [&](const std::string& name, const std::string& type, uint64_t value) {
    out += "# TYPE " + name + " " + type + "\n" + name + node + "} " + std::to_string(value) + "\n";
  };
  append_node("tidewater_degraded_reads_total", "counter", degraded_reads_.load());
  append_node("tidewater_reconstruct_verify_failures_total", "counter", reconstruct_failures_.load());
  append_node("tidewater_scrub_verified_bytes_total", "counter", scrub_verified_bytes_.load());
  out += "# TYPE tidewater_background_bytes_total counter\n";
  {
    std::lock_guard<std::mutex> lock(background_mu_);
    for (const std::string traffic_class : {"migration", "repair", "rollback", "scrub"}) {
      for (const std::string direction : {"in", "out"}) {
        out += "tidewater_background_bytes_total" + node + ",direction=" + json::quote(direction) +
            ",class=" + json::quote(traffic_class) + "} " +
            std::to_string(background_bytes_[traffic_class + "/" + direction]) + "\n";
      }
    }
  }
  out += "# TYPE tidewater_scrub_corruptions_total counter\n";
  {
    std::lock_guard<std::mutex> lock(corruption_mu_);
    out += "tidewater_scrub_corruptions_total" + node + ",kind=\"replica\"} " +
        std::to_string(corrupt_replica_) + "\n";
    out += "tidewater_scrub_corruptions_total" + node + ",kind=\"fragment\"} " +
        std::to_string(corrupt_fragment_) + "\n";
  }
  out += "# TYPE tidewater_container_bytes gauge\n";
  uint64_t replica_bytes = 0, fragment_bytes = 0;
  json::Value inventory;
  std::string error;
  auto stored = storage_inventory();
  if (stored.status == 200 && json::parse(stored.body, &inventory, &error)) {
    if (const auto* containers = inventory.get("containers")) {
      for (const auto& container : containers->items) {
        if (container.u64("kind") == kKindReplica) replica_bytes += container.u64("bytes");
        if (container.u64("kind") == kKindFragment) fragment_bytes += container.u64("bytes");
      }
    }
  }
  out += "tidewater_container_bytes" + node + ",kind=\"replica\"} " + std::to_string(replica_bytes) + "\n";
  out += "tidewater_container_bytes" + node + ",kind=\"fragment\"} " + std::to_string(fragment_bytes) + "\n";
  Response r;
  r.headers.emplace_back("Content-Type", "text/plain; version=0.0.4");
  r.body = out;
  return r;
}

Response ChunkServer::storage_inventory() {
  std::lock_guard<std::mutex> lock(inventory_mu_);
  uint64_t quarantine = 0;
  if (!store_.quarantine_bytes(&quarantine))
    return Response::error(503, "UNAVAILABLE", "cannot enumerate quarantine", true, true);
  std::string body = "{\"quarantine_bytes\":" + std::to_string(quarantine) + ",\"containers\":[";
  bool complete = false;
  const auto paths = store_.containers(&complete);
  if (!complete) return Response::error(503, "UNAVAILABLE", "cannot enumerate containers", true, true);

  const auto same_file = [](const struct stat& a, const struct stat& b) {
    return a.st_dev == b.st_dev && a.st_ino == b.st_ino && a.st_size == b.st_size &&
        a.st_mtim.tv_sec == b.st_mtim.tv_sec && a.st_mtim.tv_nsec == b.st_mtim.tv_nsec &&
        a.st_ctim.tv_sec == b.st_ctim.tv_sec && a.st_ctim.tv_nsec == b.st_ctim.tv_nsec;
  };
  std::map<std::string, InventoryEntry> observed;
  for (const auto& path : paths) {
    struct stat status;
    if (::stat(path.c_str(), &status) != 0) {
      if (errno == ENOENT) continue;
      return Response::error(503, "UNAVAILABLE", "cannot stat container", true, true);
    }
    const auto cached = inventory_cache_.find(path);
    if (cached != inventory_cache_.end() && same_file(status, cached->second.status)) {
      observed.emplace(path, cached->second);
      continue;
    }
    Header header;
    std::string error;
    const auto size = static_cast<uint64_t>(status.st_size);
    const auto max_container_size = kHeaderSize + 4ull * block_count_for(kChunkSize) + kChunkSize;
    const int result = size > max_container_size ? 1 : store_.verify(path, &header, &error);
    struct stat checked;
    if (::stat(path.c_str(), &checked) != 0) {
      if (errno == ENOENT) continue;
      return Response::error(503, "UNAVAILABLE", "cannot stat verified container", true, true);
    }
    if (result == 2 || !same_file(status, checked))
      return Response::error(503, "UNAVAILABLE", "container changed during inventory", true, true);
    const bool replica = header.kind == kKindReplica;
    const auto canonical = replica
        ? store_.replica_path(header.object_id, header.chunk_index)
        : store_.fragment_path(header.object_id, header.stripe_index, header.frag_index, header.generation);
    const bool valid = result == 0 && (replica || header.kind == kKindFragment) && path == canonical;
    const uint64_t payload = header.payload_length && header.payload_length <= size
        ? header.payload_length : size;
    std::string entry = "{\"bytes\":" + std::to_string(payload);
    if (valid) {
      entry += ",\"kind\":" + std::to_string(header.kind) +
               ",\"crc32c\":" + json::quote(crc_hex(header.payload_crc)) +
               ",\"object_id\":" + std::to_string(header.object_id) +
               ",\"chunk_index\":" + std::to_string(header.chunk_index) +
               ",\"replica_cycle\":" + std::to_string(header.replica_cycle) +
               ",\"stripe_index\":" + std::to_string(header.stripe_index) +
               ",\"generation\":" + std::to_string(header.generation) +
               ",\"frag_index\":" + std::to_string(header.frag_index);
    }
    observed.emplace(path, InventoryEntry{status, entry + '}'});
  }
  bool first = true;
  for (const auto& item : observed) {
    if (!first) body += ',';
    first = false;
    body += item.second.json;
  }
  inventory_cache_.swap(observed);
  return Response::json(200, body + "]}");
}

void ChunkServer::heartbeat_loop() {
  while (true) {
    std::vector<std::string> paths = store_.containers();
    std::string body = "{\"node\":" + json::quote(self_.id) + ",\"used_bytes\":" + std::to_string(store_.used_bytes()) +
                       ",\"containers\":" + std::to_string(paths.size()) + "}";
    for (const NodeInfo& meta : inventory_.with_role("meta")) {
      auto reply = http_call("POST", meta.url + "/internal/v1/heartbeat", {{"Content-Type", "application/json"}}, body, 1000);
      json::Value doc;
      std::string error;
      if (reply.status == 200 && json::parse(reply.body, &doc, &error)) {
        std::lock_guard<std::mutex> lock(epoch_mu_);
        fence(doc.u64("meta_epoch"));
      }
    }
    std::this_thread::sleep_for(std::chrono::seconds(2));
  }
}

}  // namespace tw
