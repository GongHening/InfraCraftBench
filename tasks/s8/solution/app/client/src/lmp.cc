// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "lmp.h"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <stdexcept>
#include <sys/random.h>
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

namespace {
thread_local int64_t operation_deadline = 0;
}

OperationBudget::OperationBudget(int64_t timeout_ms) : previous_(operation_deadline) {
    operation_deadline = timeout_ms > 0 ? now_ms() + timeout_ms : 0;
}

OperationBudget::~OperationBudget() { operation_deadline = previous_; }

int64_t OperationBudget::bound(int64_t timeout_ms) {
    int64_t deadline = now_ms() + timeout_ms;
    return operation_deadline > 0 ? std::min(deadline, operation_deadline) : deadline;
}

MetaClient::MetaClient(std::vector<std::string> servers, int64_t deadline_ms)
    : deadline_ms_(deadline_ms), servers_(std::move(servers)), idle_(servers_.size()) {
    unsigned char nonce[16];
    size_t done = 0;
    while (done < sizeof(nonce)) {
        ssize_t got = getrandom(nonce + done, sizeof(nonce) - done, 0);
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) throw std::runtime_error("getrandom failed");
        done += static_cast<size_t>(got);
    }
    primary_probe_interval_ = 5000 + 8 * nonce[0];
    const char* hex = "0123456789abcdef";
    for (auto byte : nonce) {
        client_nonce_ += hex[byte >> 4];
        client_nonce_ += hex[byte & 15];
    }
}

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
    const int64_t deadline = OperationBudget::bound(deadline_ms_);
    size_t server;
    size_t fallback = servers_.size();
    uint64_t request;
    {
        std::lock_guard<std::mutex> lock(mu_);
        server = preferred_;
        const auto now = now_ms();
        if (server != 0 && probe_primary_ && now >= next_primary_probe_) {
            fallback = server;
            server = 0;
            next_primary_probe_ = now + primary_probe_interval_;
        }
        request = next_id_++;
    }
    std::vector<Value> fields = args;
    fields.push_back(Value::B("v2-" + client_nonce_ + "-" + std::to_string(request)));
    fields.push_back(Value::U(0));
    bool followed_hint = false;
    bool unreachable = false;
    int busy = 0;
    while (now_ms() < deadline) {
        auto now = now_ms();
        auto attempt_deadline = std::min(deadline, now + (fallback < servers_.size() ? 80 : 1200));
        if (attempt_deadline <= now) break;
        fields.back() = Value::U(attempt_deadline - now);
        std::string payload;
        encode_value(Value::L(fields), payload);
        int status = attempt(server, op, payload, result, attempt_deadline);
        if (status != kStTransport && status != kStRetry && status != kStConflict) {
            std::lock_guard<std::mutex> lock(mu_);
            // A server reached through a coordinator hint is where the namespace
            // is advancing; stay there. Probe the first server again only after
            // leaving it because it could not be reached.
            if (preferred_ != server) {
                probe_primary_ = server != 0 && unreachable && !followed_hint;
                next_primary_probe_ = now_ms() + primary_probe_interval_;
            }
            preferred_ = server;
            return status;
        }
        if (status == kStRetry && !followed_hint && result.size() == 1) {
            const auto hinted = std::find(servers_.begin(), servers_.end(), result[0].as_s());
            if (hinted != servers_.end() && static_cast<size_t>(hinted - servers_.begin()) != server) {
                server = static_cast<size_t>(hinted - servers_.begin());
                fallback = servers_.size();
                followed_hint = true;
                continue;
            }
        }
        if (fallback < servers_.size()) {
            server = fallback;
            fallback = servers_.size();
            continue;
        }
        // A busy or contended server normally stays the target: another server
        // would become a competing namespace coordinator. Move on when the server
        // cannot be reached or keeps refusing without naming the coordinator.
        if (status == kStTransport || ++busy >= 3) {
            unreachable = unreachable || status == kStTransport;
            busy = 0;
            server = (server + 1) % servers_.size();
        }
        int64_t left = deadline - now_ms();
        if (left > 0) std::this_thread::sleep_for(std::chrono::milliseconds(std::min<int64_t>(20, left)));
    }
    return kStTransport;
}

}  // namespace lattice
