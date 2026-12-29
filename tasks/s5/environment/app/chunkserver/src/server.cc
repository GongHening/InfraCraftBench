// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "server.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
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

std::string node_list_json(const std::vector<std::string>& nodes) {
  std::string out = "[";
  for (size_t i = 0; i < nodes.size(); ++i) out += (i ? "," : "") + json::quote(nodes[i]);
  return out + "]";
}

}  // namespace

ChunkServer::ChunkServer(const Inventory& inventory, const NodeInfo& self)
    : inventory_(inventory), self_(self), store_(self.data_dir) {}

std::string ChunkServer::url_of(const std::string& node) const {
  const NodeInfo* n = inventory_.find(node);
  return n ? n->url : std::string();
}

void ChunkServer::count(const std::string& op) {
  std::lock_guard<std::mutex> lock(mu_);
  ++requests_[op];
}

Response ChunkServer::handle(const Request& req) {
  std::vector<std::string> parts = split(req.path, '/');
  // parts[0] is empty because paths start with '/'.
  auto at = [&](size_t i) { return i < parts.size() ? parts[i] : std::string(); };
  const std::string& m = req.method;
  if (req.path == "/healthz") return Response::json(200, "{\"ready\":true,\"node\":" + json::quote(self_.id) + "}");
  if (req.path == "/metrics") return metrics();
  if (req.path == "/internal/v1/encode" && m == "POST") return encode(req);
  if (req.path == "/internal/v1/repair" && m == "POST") return repair(req);
  if (req.path == "/v1/reconstruct" && m == "POST") return reconstruct(req);
  uint64_t object_id = 0;
  uint32_t a = 0, b = 0;
  if (at(1) == "v1" && at(2) == "chunks" && parts.size() == 5 && json::parse_u64(at(3), &object_id) &&
      parse_u32(at(4), &a)) {
    if (m == "PUT") return put_chunk(req, object_id, a);
    if (m == "GET") return get_chunk(req, object_id, a);
    if (m == "DELETE") {
      count("delete_chunk");
      store_.remove(store_.replica_path(object_id, a));
      return Response{204, {}, ""};
    }
  }
  if (at(1) == "v1" && at(2) == "fragments" && parts.size() == 6 && json::parse_u64(at(3), &object_id) &&
      parse_u32(at(4), &a) && parse_u32(at(5), &b) && b < static_cast<uint32_t>(rs::kTotal)) {
    if (m == "PUT") return put_fragment(req, object_id, a, b);
    if (m == "GET") return get_fragment(req, object_id, a, b);
    if (m == "DELETE") {
      count("delete_fragment");
      store_.remove(store_.fragment_path(object_id, a, b));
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
  Header h;
  h.version = 1;
  h.kind = kKindReplica;
  h.object_id = object_id;
  h.chunk_index = index;
  h.object_size = object_size;
  std::string error;
  if (!store_.write(store_.replica_path(object_id, index), h, req.body, true, &error)) {
    return Response::error(500, "IO_ERROR", error, false, false);
  }
  std::vector<std::string> stored{self_.id};
  bool failed = false;
  if (req.header("x-tide-forwarded").empty()) {
    for (const std::string& node : split(req.header("x-tide-replicas"), ',')) {
      if (node.empty() || node == self_.id) continue;
      std::string url = url_of(node);
      ClientResponse r;
      if (!url.empty()) {
        r = http_call("PUT", url + "/v1/chunks/" + std::to_string(object_id) + "/" + std::to_string(index),
                      {{"x-tide-crc32c", req.header("x-tide-crc32c")},
                       {"x-tide-object-size", req.header("x-tide-object-size")},
                       {"x-tide-upload-id", req.header("x-tide-upload-id")},
                       {"x-tide-forwarded", "1"}},
                      req.body, 10000);
      }
      if (r.status == 200 || r.status == 201) {
        stored.push_back(node);
      } else {
        failed = true;
      }
    }
  }
  if (failed) {
    return Response::json(502, "{\"code\":\"REPLICATION_FAILED\",\"message\":\"replica fan-out failed\",\"retryable\":true,"
                               "\"definite\":false,\"stored\":" + node_list_json(stored) + "}");
  }
  return Response::json(201, "{\"stored\":" + node_list_json(stored) + "}");
}

Response ChunkServer::read_response(const Request& req, const std::string& path) {
  std::string raw_offset, raw_length;
  uint64_t offset = 0, length = 0;
  bool has_offset = req.param("offset", &raw_offset);
  bool has_length = req.param("length", &raw_length);
  if ((has_offset && !json::parse_u64(raw_offset, &offset)) || (has_length && !json::parse_u64(raw_length, &length))) {
    return Response::error(400, "INVALID_ARGUMENT", "offset and length must be decimal", false, true);
  }
  ReadResult r = store_.read(path, offset, has_length ? length : UINT64_MAX, !has_offset && !has_length);
  switch (r.status) {
    case 404: return Response::error(404, "NOT_FOUND", "no such container", false, true);
    case 416: return Response::error(416, "INVALID_RANGE", "offset beyond payload", false, true);
    case 500:
      ++scrub_errors_;
      return Response::error(500, "CORRUPT", r.error, true, true);
    default: break;
  }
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
  return read_response(req, store_.replica_path(object_id, index));
}

Response ChunkServer::get_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position) {
  count("get_fragment");
  return read_response(req, store_.fragment_path(object_id, stripe, position));
}

Response ChunkServer::put_fragment(const Request& req, uint64_t object_id, uint32_t stripe, uint32_t position) {
  count("put_fragment");
  uint64_t object_size = 0;
  if (!json::parse_u64(req.header("x-tide-object-size"), &object_size)) {
    return Response::error(400, "INVALID_ARGUMENT", "x-tide-object-size required", false, true);
  }
  Header h;
  h.version = 1;
  h.kind = kKindFragment;
  h.object_id = object_id;
  h.stripe_index = stripe;
  h.frag_index = static_cast<uint8_t>(position);
  h.chunk_index = position < static_cast<uint32_t>(rs::kData) ? stripe * rs::kData + position : 0xffffffffu;
  h.data_count = rs::kData;
  h.object_size = object_size;
  std::string error;
  // Fragments can always be rebuilt from the replicas, so they skip the per-file fsync;
  // the kernel writes them back within its dirty-page expiry.
  if (!store_.write(store_.fragment_path(object_id, stripe, position), h, req.body, false, &error)) {
    return Response::error(500, "IO_ERROR", error, false, false);
  }
  return Response::json(201, "{\"stored\":true}");
}

bool ChunkServer::fetch_chunk(uint64_t object_id, const json::Value& chunk, std::string* data, std::string* error) {
  uint32_t index = static_cast<uint32_t>(chunk.u64("index"));
  ReadResult local = store_.read(store_.replica_path(object_id, index), 0, 0, true);
  if (local.status == 200) {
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
    ClientResponse r = http_call("GET", url + "/v1/chunks/" + std::to_string(object_id) + "/" + std::to_string(index), {}, "", 30000);
    if (r.status == 200) {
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
  // Every position is a full 4 MiB slot so all fragments have the same length.
  std::vector<std::string> data(rs::kData, std::string(kChunkSize, '\0'));
  for (size_t j = 0; j < chunks->items.size(); ++j) {
    std::string bytes;
    if (!fetch_chunk(object_id, chunks->items[j], &bytes, &error)) return Response::error(503, "UNAVAILABLE", error, true, true);
    uint32_t want = 0;
    if (!parse_crc_hex(chunks->items[j].str("crc32c"), &want) || crc32c(bytes) != want) {
      return Response::error(503, "UNAVAILABLE", "source chunk failed its checksum", true, true);
    }
    std::copy(bytes.begin(), bytes.end(), data[j].begin());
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
    const std::string& payload = position < static_cast<uint32_t>(rs::kData) ? data[position] : parity[position - rs::kData];
    ClientResponse r = http_call("PUT", url + "/v1/fragments/" + std::to_string(object_id) + "/" + std::to_string(stripe) + "/" + std::to_string(position),
                                 {{"x-tide-object-size", object_size}}, payload, 30000);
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
  if (local.status != 200) return Response::error(503, "UNAVAILABLE", "no local replica: " + local.error, true, true);
  ClientResponse r = http_call("PUT", url + "/v1/chunks/" + std::to_string(object_id) + "/" + std::to_string(index),
                               {{"x-tide-crc32c", crc_hex(crc32c(local.data))},
                                {"x-tide-object-size", body.str("object_size", "0")},
                                {"x-tide-replicas", target->str("node")},
                                {"x-tide-forwarded", "1"}},
                               local.data, 30000);
  if (r.status != 201 && r.status != 200) return Response::error(502, "UNAVAILABLE", "copy failed: " + r.error, true, false);
  return Response::json(200, "{\"repaired\":true}");
}

Response ChunkServer::reconstruct(const Request& req) {
  count("reconstruct");
  json::Value body;
  std::string error;
  if (!json::parse(req.body, &body, &error)) return Response::error(400, "INVALID_ARGUMENT", error, false, true);
  uint64_t object_id = body.u64("object_id");
  uint32_t stripe = static_cast<uint32_t>(body.u64("stripe"));
  uint32_t want = static_cast<uint32_t>(body.u64("frag_index"));
  uint64_t offset = body.u64("offset");
  uint64_t length = body.u64("length");
  const json::Value* sources = body.get("sources");
  if (object_id == 0 || sources == nullptr || want >= static_cast<uint32_t>(rs::kData)) {
    return Response::error(400, "INVALID_ARGUMENT", "malformed reconstruct request", false, true);
  }
  std::vector<std::string> frags(rs::kTotal);
  std::vector<bool> present(rs::kTotal, false);
  for (const json::Value& src : sources->items) {
    uint32_t position = static_cast<uint32_t>(src.u64("frag_index"));
    std::string url = src.str("url");
    if (position >= static_cast<uint32_t>(rs::kTotal) || url.empty() || present[position]) continue;
    ClientResponse r = http_call("GET", url + "/v1/fragments/" + std::to_string(object_id) + "/" + std::to_string(stripe) + "/" + std::to_string(position), {}, "", 10000);
    if (r.status == 200) {
      frags[position] = std::move(r.body);
      present[position] = true;
    }
  }
  if (!present[want]) {
    size_t len = 0;
    for (int i = 0; i < rs::kTotal; ++i) {
      if (!present[i]) continue;
      if (len == 0) len = frags[i].size();
      if (frags[i].size() != len) present[i] = false;
    }
    if (!rs::reconstruct(&frags, present, &error)) return Response::error(503, "DATA_UNAVAILABLE", error, true, true);
  }
  const std::string& data = frags[want];
  if (offset > data.size()) return Response::error(416, "INVALID_RANGE", "offset beyond fragment", false, true);
  std::string slice = data.substr(offset, std::min<uint64_t>(length, data.size() - offset));
  Response resp;
  resp.headers.emplace_back("Content-Type", "application/octet-stream");
  resp.headers.emplace_back("x-tide-crc32c", crc_hex(crc32c(slice)));
  resp.body = std::move(slice);
  return resp;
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
  Response r;
  r.headers.emplace_back("Content-Type", "text/plain; version=0.0.4");
  r.body = out;
  return r;
}

void ChunkServer::heartbeat_loop() {
  while (true) {
    std::vector<std::string> paths = store_.containers();
    std::string body = "{\"node\":" + json::quote(self_.id) + ",\"used_bytes\":" + std::to_string(store_.used_bytes()) +
                       ",\"containers\":" + std::to_string(paths.size()) + "}";
    for (const NodeInfo& meta : inventory_.with_role("meta")) {
      http_call("POST", meta.url + "/internal/v1/heartbeat", {{"Content-Type", "application/json"}}, body, 1000);
    }
    std::this_thread::sleep_for(std::chrono::seconds(2));
  }
}

}  // namespace tw
