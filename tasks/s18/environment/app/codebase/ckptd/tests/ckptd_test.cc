// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Unit tests for ckptd building blocks. Prints one line per case; exit code 0 on success.
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <string>
#include <unistd.h>

#include "../src/bf16.h"
#include "../src/config.h"
#include "../src/crc32.h"
#include "../src/frame.h"
#include "../src/json_lite.h"
#include "../src/sha256.h"
#include "../src/store.h"

namespace {

int g_failures = 0;

void Check(bool condition, const char* name) {
  std::printf("%s %s\n", condition ? "PASS" : "FAIL", name);
  if (!condition) ++g_failures;
}

std::string Sha(const std::string& text) {
  ckptd::Sha256 hash;
  hash.Update(text.data(), text.size());
  return hash.HexDigest();
}

void TestSha256() {
  Check(Sha("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "sha256_empty");
  Check(Sha("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "sha256_abc");
  std::string million(1000000, 'a');
  ckptd::Sha256 split;
  split.Update(million.data(), 333333);
  split.Update(million.data() + 333333, million.size() - 333333);
  Check(split.HexDigest() == "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
        "sha256_million_a_streaming");
}

void TestCrc() {
  const char* text = "123456789";
  Check(ckptd::Crc32(text, 9) == 0xCBF43926u, "crc32_check_value");
  Check(ckptd::Crc32c(text, 9) == 0xE3069283u, "crc32c_check_value");
}

void TestBf16() {
  Check(ckptd::FloatToBf16(1.0f) == 0x3F80, "bf16_one");
  Check(ckptd::Bf16ToFloat(ckptd::FloatToBf16(-2.5f)) == -2.5f, "bf16_exact_roundtrip");
  float halfway = 0.0f;
  uint32_t bits = 0x3F808000u;  // exactly between two bfloat16 values; rounds to even
  std::memcpy(&halfway, &bits, 4);
  Check(ckptd::FloatToBf16(halfway) == 0x3F80, "bf16_ties_to_even");
}

void TestFrames() {
  ckptd::FrameHeader header;
  header.type = ckptd::kData;
  header.request_id = 0x01020304u;
  header.length = 77;
  uint8_t raw[ckptd::kFrameHeaderBytes];
  ckptd::EncodeHeader(header, raw);
  Check(raw[0] == 'O' && raw[1] == 'P' && raw[2] == 'S' && raw[3] == 'W', "frame_magic_bytes");
  ckptd::FrameHeader decoded;
  Check(ckptd::DecodeHeader(raw, &decoded) && decoded.request_id == header.request_id &&
            decoded.length == 77 && decoded.type == ckptd::kData,
        "frame_roundtrip");
}

void TestJson() {
  ckptd::Json value;
  std::string error;
  bool ok = ckptd::Json::Parse("{\"a\":[1,2,{\"b\":\"x\\u00e9\"}],\"n\":-3,\"f\":1.5}", &value, &error);
  int64_t n = 0;
  Check(ok && value.GetInt("n", &n) && n == -3, "json_parse_object");
  Check(!ckptd::Json::Parse("{\"a\":1,\"a\":2}", &value, &error), "json_rejects_duplicate_keys");
  Check(!ckptd::Json::Parse("[1,]", &value, &error), "json_rejects_trailing_comma");
  ckptd::Json::Parse("{\"k\":[true,null,\"q\\\"\"]}", &value, &error);
  Check(value.Serialize() == "{\"k\":[true,null,\"q\\\"\"]}", "json_serialize_roundtrip");
}

void TestHeaderLayout() {
  Check(sizeof(ckptd::V1Header) == 56, "v1_header_size");
  Check(offsetof(ckptd::V1Header, index_bytes) == 12 && offsetof(ckptd::V1Header, payload_bytes) == 16 &&
            offsetof(ckptd::V1Header, created_unix_ms) == 40 && offsetof(ckptd::V1Header, index_crc32) == 48,
        "v1_header_offsets");
}

void TestStoreRoundTrip() {
  char pattern[] = "/tmp/ckptd-test-XXXXXX";
  char* root = ::mkdtemp(pattern);
  if (root == nullptr) {
    Check(false, "store_tmpdir");
    return;
  }
  ckptd::Config config;
  config.root = root;
  ckptd::Store store(config);
  ckptd::Json request;
  std::string error;
  std::string begin =
      "{\"job_id\":\"j-test\",\"attempt_id\":\"a1\",\"step\":19,\"world_size\":4,\"payload_bytes\":8,"
      "\"meta\":\"{}\",\"tensors\":[{\"name\":\"model/w\",\"dtype\":\"float32\",\"shape\":[2],"
      "\"offset\":0,\"bytes\":8}]}";
  ckptd::Transaction txn;
  bool ok = ckptd::Json::Parse(begin, &request, &error) && store.Begin(request, 7, &txn, &error);
  const uint8_t payload[8] = {0, 0, 128, 63, 0, 0, 0, 64};
  ok = ok && store.Append(&txn, payload, sizeof(payload), &error);
  ckptd::Sha256 hash;
  hash.Update(payload, sizeof(payload));
  ckptd::CommitResult result;
  ok = ok && store.Commit(&txn, hash.HexDigest(), &result, &error);
  Check(ok && result.path == std::string(root) + "/j-test/step-19", "store_commit_path");
  std::string manifest = result.path + "/manifest.json";
  Check(::access(manifest.c_str(), R_OK) == 0, "store_writes_manifest");
}

}  // namespace

int main() {
  TestSha256();
  TestCrc();
  TestBf16();
  TestFrames();
  TestJson();
  TestHeaderLayout();
  TestStoreRoundTrip();
  std::printf("%d failure(s)\n", g_failures);
  return g_failures == 0 ? 0 : 1;
}
