// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// LMP/1 client: tagged values and request/response exchange with latmeta.
#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

#include "../../common/wire.h"

namespace lattice {

struct Value {
    enum Kind : uint8_t { Uint = 0x01, Int = 0x02, Bytes = 0x03, List = 0x04, Nil = 0x05 };
    Kind kind = Nil;
    uint64_t u = 0;
    int64_t i = 0;
    std::string s;
    std::vector<Value> items;

    static Value U(uint64_t v) {
        Value x;
        x.kind = Uint;
        x.u = v;
        return x;
    }
    static Value I(int64_t v) {
        Value x;
        x.kind = Int;
        x.i = v;
        return x;
    }
    static Value B(const std::string& v) {
        Value x;
        x.kind = Bytes;
        x.s = v;
        return x;
    }
    static Value L(std::vector<Value> v) {
        Value x;
        x.kind = List;
        x.items = std::move(v);
        return x;
    }
    uint64_t as_u() const { return kind == Int ? static_cast<uint64_t>(i) : u; }
    int64_t as_i() const { return kind == Uint ? static_cast<int64_t>(u) : i; }
    const std::string& as_s() const { return s; }
    size_t size() const { return items.size(); }
    const Value& operator[](size_t k) const;
};

void encode_value(const Value& v, std::string& out);
bool decode_value(Reader& r, Value& out, int depth);

// LMP status codes (meta/internal/ns/types.go).
enum Status : int {
    kStOK = 0,
    kStNoEnt = 1,
    kStExists = 2,
    kStNotDir = 3,
    kStIsDir = 4,
    kStInval = 5,
    kStNotEmpty = 6,
    kStBusy = 7,
    kStStale = 8,
    kStIO = 9,
    kStRetry = 10,
    kStConflict = 11,
    kStNameTooLong = 12,
    kStPerm = 13,
    kStLoop = 14,
    kStInternal = 15,
    kStNoSession = 16,
    kStNoSpace = 17,
    kStTransport = 1000,  // client side: no metadata server answered
};

enum Op : uint16_t {
    kOpSessionOpen = 1,
    kOpSessionRenew = 2,
    kOpSessionClose = 3,
    kOpLookup = 10,
    kOpGetAttr = 11,
    kOpReadDir = 12,
    kOpCreate = 13,
    kOpMkdir = 14,
    kOpUnlink = 15,
    kOpRmdir = 16,
    kOpRename = 17,
    kOpLink = 18,
    kOpOpen = 20,
    kOpClose = 21,
    kOpCommit = 22,
    kOpAlloc = 23,
    kOpTruncate = 24,
    kOpLayout = 25,
    kOpStatFS = 30,
};

class MetaClient {
public:
    explicit MetaClient(std::vector<std::string> servers);
    ~MetaClient();
    MetaClient(const MetaClient&) = delete;
    MetaClient& operator=(const MetaClient&) = delete;

    // Sends one request. A request that gets no answer within the attempt
    // timeout is re-sent to the next server, up to kAttempts times.
    int call(uint16_t op, const std::vector<Value>& args, Value& result);

    static constexpr int kAttempts = 3;
    static constexpr int64_t kAttemptTimeoutMs = 2000;

private:
    int attempt(size_t server, uint16_t op, const std::string& payload, Value& result, int64_t deadline);
    int take(size_t server, int64_t deadline);
    void give(size_t server, int fd);

    std::vector<std::string> servers_;
    std::mutex mu_;
    std::vector<std::vector<int>> idle_;
    size_t preferred_ = 0;
    uint64_t next_id_ = 1;
};

}  // namespace lattice
