// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Baseline unit tests for tidechunk (no framework; exit status reports failures).
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

#include "container.h"
#include "crc32c.h"
#include "gf256.h"
#include "json.h"
#include "rs.h"
#include "server.h"
#include "store.h"

namespace {

int failures = 0;

#define CHECK(cond)                                                                    \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);    \
      ++failures;                                                                      \
    }                                                                                  \
  } while (0)

void test_crc32c() {
  CHECK(tw::crc32c(std::string("123456789")) == 0xe3069283u);
  CHECK(tw::crc32c(std::string()) == 0u);
  std::string a(100000, 'x');
  uint32_t whole = tw::crc32c(a);
  uint32_t part = tw::crc32c(a.data(), 4097);
  CHECK(tw::crc32c(a.data() + 4097, a.size() - 4097, part) == whole);
  uint32_t parsed = 0;
  CHECK(tw::parse_crc_hex(tw::crc_hex(0x0a0b0c0du), &parsed) && parsed == 0x0a0b0c0du);
  CHECK(!tw::parse_crc_hex("0A0B0C0D", &parsed));
}

void test_gf() {
  CHECK(tw::gf::mul(0x80, 0x02) == 0x1d);  // x^8 = x^4 + x^3 + x^2 + 1
  for (int a = 1; a < 256; ++a) {
    uint8_t v = static_cast<uint8_t>(a);
    CHECK(tw::gf::mul(v, tw::gf::inv(v)) == 1);
  }
}

std::string bytes(const std::string& hex) {
  std::string out;
  for (size_t i = 0; i < hex.size(); i += 2) out.push_back(static_cast<char>(std::stoi(hex.substr(i, 2), nullptr, 16)));
  return out;
}

// Two vectors of task/interfaces/rs-vectors.json: a full stripe, and one that ends in a short chunk.
void test_rs_vectors() {
  std::vector<std::string> columns, parity;
  for (char value = 1; value <= 6; ++value) columns.push_back(std::string(8, value));
  tw::rs::encode(columns, &parity);
  CHECK(parity == (std::vector<std::string>{bytes("dadadadadadadada"), bytes("2020202020202020"), bytes("d2d2d2d2d2d2d2d2")}));
  tw::rs::encode({bytes("e2267223bf984f658637861c"), bytes("bd71c9ea192f81d5df34bcb5"), bytes("c2e06b5fe916224531cf51d6"),
                  bytes("7f75af378599ee118dcc84db"), bytes("91c2a03bee35b78027af1884"), bytes("88371096d9b416")},
                 &parity);
  CHECK(parity == (std::vector<std::string>{bytes("5ab92a3e6be2aa344738f92e"), bytes("5ef2fb69673d279c6c1becf3"),
                                            bytes("7087590073b289cabd9ce15a")}));
}

void test_rs_roundtrip() {
  std::vector<std::string> data;
  for (int j = 0; j < tw::rs::kData; ++j) {
    std::string d(1000, '\0');
    for (size_t i = 0; i < d.size(); ++i) d[i] = static_cast<char>((i * 7 + static_cast<size_t>(j) * 13) & 0xff);
    data.push_back(d);
  }
  std::vector<std::string> parity;
  tw::rs::encode(data, &parity);
  CHECK(parity.size() == 3);
  std::vector<std::string> all(data);
  all.insert(all.end(), parity.begin(), parity.end());
  std::string error;
  {
    std::vector<std::string> frags = all;
    std::vector<bool> present(tw::rs::kTotal, true);
    present[7] = false;
    frags[7].clear();
    CHECK(tw::rs::reconstruct(&frags, present, &error));
    CHECK(frags[7] == all[7]);
  }
  {
    std::vector<std::string> frags = all;
    std::vector<bool> present(tw::rs::kTotal, true);
    for (int lost : {1, 4, 8}) {
      present[lost] = false;
      frags[lost].clear();
    }
    CHECK(tw::rs::reconstruct(&frags, present, &error));
    CHECK(frags == all);
  }
  {
    std::vector<std::string> frags = all;
    std::vector<bool> present(tw::rs::kTotal, true);
    for (int lost : {0, 2, 5, 6}) present[lost] = false;
    CHECK(!tw::rs::reconstruct(&frags, present, &error));
  }
}

void flip_bit(const std::string& path, long offset) {
  FILE* f = std::fopen(path.c_str(), "r+b");
  CHECK(f != nullptr);
  if (f == nullptr) return;
  std::fseek(f, offset, SEEK_SET);
  int c = std::fgetc(f);
  std::fseek(f, offset, SEEK_SET);
  std::fputc(c ^ 1, f);
  std::fclose(f);
}

void test_store() {
  char pattern[] = "/tmp/tidechunk-test-XXXXXX";
  char* dir = mkdtemp(pattern);
  CHECK(dir != nullptr);
  if (dir == nullptr) return;
  tw::Store store(dir);
  std::string payload(200000, '\0');
  for (size_t i = 0; i < payload.size(); ++i) payload[i] = static_cast<char>(i % 251);
  tw::Header h;
  h.object_id = 42;
  h.chunk_index = 3;
  h.object_size = 12u << 20;
  std::string error;
  std::string path = store.replica_path(42, 3);
  CHECK(store.write(path, h, payload, true, &error));
  tw::ReadResult r = store.read(path, 70000, 100000, false);
  CHECK(r.status == 200 && r.data == payload.substr(70000, 100000));
  r = store.read(path, 0, 0, true);
  CHECK(r.status == 200 && r.data == payload);
  CHECK(store.read(path, 300000, 1, false).status == 416);
  tw::Header back;
  CHECK(store.verify(path, &back, &error) == 0 && back.object_id == 42 && back.chunk_index == 3);
  // 200000 bytes -> 4 blocks; payload starts after the 128-byte header and 16-byte table.
  flip_bit(path, 144 + 100);
  CHECK(store.verify(path, &back, &error) == 1);
  CHECK(store.read(path, 0, 10, false).status == 500);
  CHECK(store.containers().size() == 1);
  CHECK(store.remove(path) && !store.exists(path));
  CHECK(store.read(path, 0, 10, false).status == 404);
  const std::string unpublished = path + ".tmp-abcdef";
  std::fclose(std::fopen(unpublished.c_str(), "wb"));
  CHECK(!tw::Store(dir).exists(unpublished));
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
}

void test_damaged_replica() {
  char pattern[] = "/tmp/tidechunk-damage-XXXXXX";
  char* dir = mkdtemp(pattern);
  CHECK(dir != nullptr);
  if (dir == nullptr) return;
  tw::Inventory inventory;
  tw::NodeInfo self;
  self.id = "local";
  self.data_dir = dir;
  tw::ChunkServer server(inventory, self);
  const std::string path = tw::Store(dir).replica_path(42, 0);
  tw::Request upload;
  upload.method = "PUT";
  upload.path = "/v1/chunks/42/0";
  upload.body = "replica";
  upload.headers = {{"x-tide-object-size", std::to_string(upload.body.size())},
                    {"x-tide-crc32c", tw::crc_hex(tw::crc32c(upload.body))}};
  CHECK(server.handle(upload).status == 201);
  CHECK(server.handle(upload).status == 200);
  tw::Request discard;
  discard.method = "POST";
  discard.path = "/internal/v1/discard";
  discard.body = "{\"object_id\":\"42\",\"kind\":\"replica\",\"chunk_index\":0}";
  discard.headers = {{"x-tide-meta-epoch", "1"}};
  CHECK(server.handle(discard).status == 409);
  // The header names the cycle, so only metadata may replace a replica that lost it.
  flip_bit(path, 16);
  CHECK(server.handle(upload).status == 500);
  tw::Request repair = upload;
  repair.headers["x-tide-meta-epoch"] = "1";
  repair.headers["x-tide-replica-cycle"] = "0";
  CHECK(server.handle(repair).status == 201);
  tw::Request read;
  read.method = "GET";
  read.path = upload.path;
  CHECK(server.handle(read).body == upload.body);
  flip_bit(path, 16);
  CHECK(server.handle(discard).status == 204);
  CHECK(server.handle(read).status == 410);
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
}

void test_background_restart() {
  char pattern[] = "/tmp/tidechunk-counters-XXXXXX";
  char* dir = mkdtemp(pattern);
  CHECK(dir != nullptr);
  if (dir == nullptr) return;
  tw::Inventory inventory;
  tw::NodeInfo self;
  self.id = "local";
  self.data_dir = dir;
  tw::Request put;
  put.method = "PUT";
  put.path = "/v1/chunks/42/0";
  put.body = "replica";
  put.headers = {{"x-tide-object-size", std::to_string(put.body.size())},
                 {"x-tide-crc32c", tw::crc_hex(tw::crc32c(put.body))},
                 {"x-tide-background-class", "repair"}, {"x-tide-meta-epoch", "1"},
                 {"x-tide-replica-cycle", "0"}, {"x-tide-forwarded", "1"}};
  size_t reply_size = 0;
  {
    tw::ChunkServer server(inventory, self);
    auto reply = server.handle_peer(put);
    CHECK(reply.status == 201);
    reply_size = reply.body.size();
  }
  {
    tw::ChunkServer restarted(inventory, self);
    tw::Request metrics;
    metrics.method = "GET";
    metrics.path = "/metrics";
    auto check_counts = [&](size_t copies) {
      auto text = restarted.handle(metrics).body;
      auto contains = [&](const std::string& direction, size_t count) {
        return text.find("tidewater_background_bytes_total{node=\"local\",direction=\"" + direction +
                         "\",class=\"repair\"} " + std::to_string(count) + "\n") != std::string::npos;
      };
      CHECK(contains("in", copies * put.body.size()));
      CHECK(contains("out", copies * reply_size));
    };
    check_counts(1);
    put.path = "/v1/chunks/43/0";
    CHECK(restarted.handle_peer(put).status == 201);
    check_counts(2);
  }
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
}

void test_json() {
  tw::json::Value v;
  std::string error;
  CHECK(tw::json::parse("{\"a\":\"18446744073709551615\",\"b\":[1,2,{\"c\":null}],\"d\":\"\\u00e9\"}", &v, &error));
  CHECK(v.u64("a") == 18446744073709551615ull);
  CHECK(v.get("b") != nullptr && v.get("b")->items.size() == 3);
  CHECK(v.str("d") == "\xc3\xa9");
  CHECK(!tw::json::parse("{\"a\":1} x", &v, &error));
}

}  // namespace

int main() {
  test_crc32c();
  test_gf();
  test_rs_vectors();
  test_rs_roundtrip();
  test_store();
  test_damaged_replica();
  test_background_restart();
  test_json();
  if (failures != 0) {
    std::fprintf(stderr, "%d check(s) failed\n", failures);
    return 1;
  }
  std::puts("tidechunk unit tests passed");
  return 0;
}
