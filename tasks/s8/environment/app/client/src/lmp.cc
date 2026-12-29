// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "lmp.h"

#include <unistd.h>

#include <chrono>
#include <thread>

#include "../../common/net.h"

namespace lattice {

const Value& Value::operator[](size_t k) const {
    static const Value nil;
    return k < items.size() ? items[k] : nil;
}

void encode_value(const Value& v, std::string& out) {
    put_u8(out, static_cast<uint8_t>(v.kind));
    switch (v.kind) {
        case Value::Uint:
            put_u64(out, v.u);
            break;
        case Value::Int:
            put_u64(out, static_cast<uint64_t>(v.i));
            break;
        case Value::Bytes:
            put_bytes32(out, v.s);
            break;
        case Value::List:
            put_u32(out, static_cast<uint32_t>(v.items.size()));
            for (const auto& item : v.items) encode_value(item, out);
            break;
        case Value::Nil:
            break;
    }
}

bool decode_value(Reader& r, Value& out, int depth) {
    uint8_t tag = 0;
    if (depth > 8 || !r.u8(tag)) return false;
    out = Value();
    switch (tag) {
        case Value::Uint: {
            out.kind = Value::Uint;
            return r.u64(out.u);
        }
        case Value::Int: {
            uint64_t raw = 0;
            if (!r.u64(raw)) return false;
            out.kind = Value::Int;
            out.i = static_cast<int64_t>(raw);
            return true;
        }
        case Value::Bytes:
            out.kind = Value::Bytes;
            return r.bytes32(out.s);
        case Value::List: {
            uint32_t n = 0;
            if (!r.u32(n) || n > r.remaining()) return false;
            out.kind = Value::List;
            out.items.resize(n);
            for (uint32_t k = 0; k < n; ++k) {
                if (!decode_value(r, out.items[k], depth + 1)) return false;
            }
            return true;
        }
        case Value::Nil:
            out.kind = Value::Nil;
            return true;
        default:
            return false;
    }
}

MetaClient::MetaClient(std::vector<std::string> servers) : servers_(std::move(servers)), idle_(servers_.size()) {}

MetaClient::~MetaClient() {
    for (auto& pool : idle_) {
        for (int fd : pool) ::close(fd);
    }
}

int MetaClient::take(size_t server, int64_t deadline) {
    {
        std::lock_guard<std::mutex> lock(mu_);
        auto& pool = idle_[server];
        if (!pool.empty()) {
            int fd = pool.back();
            pool.pop_back();
            return fd;
        }
    }
    return dial(servers_[server], deadline);
}

void MetaClient::give(size_t server, int fd) {
    std::lock_guard<std::mutex> lock(mu_);
    if (idle_[server].size() < 8) {
        idle_[server].push_back(fd);
    } else {
        ::close(fd);
    }
}

int MetaClient::attempt(size_t server, uint16_t op, const std::string& payload, Value& result, int64_t deadline) {
    int fd = take(server, deadline);
    if (fd < 0) return kStTransport;
    uint64_t id = 0;
    {
        std::lock_guard<std::mutex> lock(mu_);
        id = next_id_++;
    }
    std::string request;
    put_u16(request, op);
    put_u64(request, id);
    request += payload;
    std::string response;
    if (!send_frame(fd, request, deadline) || !recv_frame(fd, response, 64u << 20, deadline)) {
        ::close(fd);
        return kStTransport;
    }
    Reader r(response);
    uint16_t rop = 0, status = 0;
    uint64_t rid = 0;
    Value value;
    if (!r.u16(rop) || !r.u64(rid) || !r.u16(status) || rop != (op | 0x8000) || rid != id ||
        !decode_value(r, value, 0) || r.remaining() != 0) {
        ::close(fd);
        return kStTransport;
    }
    give(server, fd);
    result = std::move(value);
    return status;
}

int MetaClient::call(uint16_t op, const std::vector<Value>& args, Value& result) {
    if (servers_.empty()) return kStTransport;
    std::string payload;
    encode_value(Value::L(args), payload);
    size_t start = 0;
    {
        std::lock_guard<std::mutex> lock(mu_);
        start = preferred_;
    }
    int status = kStTransport;
    for (int n = 0; n < kAttempts; ++n) {
        size_t server = (start + static_cast<size_t>(n)) % servers_.size();
        status = attempt(server, op, payload, result, now_ms() + kAttemptTimeoutMs);
        if (status == kStTransport) continue;
        if (status == kStRetry) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        std::lock_guard<std::mutex> lock(mu_);
        preferred_ = server;
        return status;
    }
    return status;
}

}  // namespace lattice
