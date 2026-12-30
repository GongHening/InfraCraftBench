// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// chunkd: one Lattice FS chunk server.
//
//   chunkd --id chunk-1 --listen HOST:PORT --http HOST:PORT --volume DIR
//
// WRITE and SEAL enter at the head of a three-server chain and are forwarded hop by hop.
// SEAL verifies length and CRC-32C and fsyncs. Both succeed only after every member has done its part.

#include <signal.h>
#include <sys/socket.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "../common/http_lite.h"
#include "../common/net.h"
#include "../common/wire.h"
#include "protocol.h"
#include "store.h"

namespace lattice {
namespace {

struct Options {
    std::string id;
    std::string listen;
    std::string http;
    std::string volume;
};

struct Counters {
    std::mutex mu;
    std::map<std::pair<std::string, std::string>, uint64_t> requests;
    void add(const char* op, uint8_t status) {
        static const char* names[] = {"OK", "NOT_FOUND", "BAD_REQUEST", "IO_ERROR", "CHAIN_ERROR", "SEALED"};
        std::string code = status < 6 ? names[status] : "UNKNOWN";
        std::lock_guard<std::mutex> lock(mu);
        requests[{op, code}]++;
    }
};

Options g_opts;
Store* g_store = nullptr;
Counters g_counters;
std::atomic<uint64_t> g_forward_failures{0};

// A request passed on to the next member of the chain. The constructor sends it and finish() waits for the answer of
// the remaining chain. The caller stores or seals its own replica in between, so that all members work at the same time.
class Handoff {
public:
    Handoff(const std::string& addr, uint8_t op, const std::string& body, int64_t timeout_ms)
        : op_(op), deadline_(now_ms() + timeout_ms), fd_(dial(addr, deadline_)) {
        std::string request;
        put_u8(request, op);
        put_u64(request, 1);
        request += body;
        sent_ = fd_ >= 0 && send_frame(fd_, request, deadline_);
    }
    ~Handoff() {
        if (fd_ >= 0) ::close(fd_);
    }
    Handoff(const Handoff&) = delete;
    Handoff& operator=(const Handoff&) = delete;

    uint8_t finish() {
        std::string response;
        if (sent_ && recv_frame(fd_, response, lcp::kMaxFrame, deadline_) && response.size() >= 10 &&
            static_cast<uint8_t>(response[0]) == (op_ | 0x80) && static_cast<uint8_t>(response[9]) == lcp::kOk) {
            return lcp::kOk;
        }
        g_forward_failures++;
        return lcp::kChainError;
    }

private:
    uint8_t op_;
    int64_t deadline_;
    int fd_;
    bool sent_ = false;
};

bool parse_chain(Reader& r, uint8_t& pos, std::vector<std::string>& chain) {
    uint8_t len = 0;
    if (!r.u8(pos) || !r.u8(len) || len == 0 || len > 8 || pos >= len) return false;
    chain.clear();
    for (uint8_t i = 0; i < len; ++i) {
        std::string addr;
        if (!r.str16(addr)) return false;
        chain.push_back(addr);
    }
    return true;
}

void encode_chain(std::string& b, uint8_t pos, const std::vector<std::string>& chain) {
    put_u8(b, pos);
    put_u8(b, static_cast<uint8_t>(chain.size()));
    for (const auto& addr : chain) put_str16(b, addr);
}

uint8_t handle_write(Reader& r, std::string& out) {
    std::string id, data;
    uint64_t offset = 0;
    uint8_t pos = 0;
    std::vector<std::string> chain;
    if (!r.raw(lcp::kIdLen, id) || !r.u64(offset) || !parse_chain(r, pos, chain) || !r.bytes32(data)) return lcp::kBadRequest;
    std::optional<Handoff> rest;
    if (pos + 1u < chain.size()) {
        std::string body = id;
        put_u64(body, offset);
        encode_chain(body, static_cast<uint8_t>(pos + 1), chain);
        put_bytes32(body, data);
        rest.emplace(chain[pos + 1], lcp::kWrite, body, 10000);
    }
    uint64_t new_len = 0;
    uint8_t st = g_store->write(id, offset, data, new_len);
    if (st == lcp::kOk && rest) st = rest->finish();
    if (st == lcp::kOk) put_u64(out, new_len);
    return st;
}

uint8_t handle_seal(Reader& r) {
    std::string id;
    uint64_t len = 0;
    uint32_t crc = 0;
    uint8_t pos = 0;
    std::vector<std::string> chain;
    if (!r.raw(lcp::kIdLen, id) || !r.u64(len) || !r.u32(crc) || !parse_chain(r, pos, chain)) return lcp::kBadRequest;
    std::optional<Handoff> rest;
    if (pos + 1u < chain.size()) {
        std::string body = id;
        put_u64(body, len);
        put_u32(body, crc);
        encode_chain(body, static_cast<uint8_t>(pos + 1), chain);
        rest.emplace(chain[pos + 1], lcp::kSeal, body, 15000);
    }
    uint8_t st = g_store->seal(id, len, crc);
    if (st == lcp::kOk && rest) st = rest->finish();
    return st;
}

uint8_t handle(uint8_t op, Reader& r, std::string& out, const char*& name) {
    switch (op) {
        case lcp::kWrite:
            name = "write";
            return handle_write(r, out);
        case lcp::kSeal:
            name = "seal";
            return handle_seal(r);
        case lcp::kRead: {
            name = "read";
            std::string id, data;
            uint64_t offset = 0;
            uint32_t count = 0;
            if (!r.raw(lcp::kIdLen, id) || !r.u64(offset) || !r.u32(count) || count > lcp::kChunkSize) return lcp::kBadRequest;
            uint8_t st = g_store->read(id, offset, count, data);
            if (st == lcp::kOk) put_bytes32(out, data);
            return st;
        }
        case lcp::kStat: {
            name = "stat";
            std::string id;
            ReplicaMeta meta;
            if (!r.raw(lcp::kIdLen, id)) return lcp::kBadRequest;
            uint8_t st = g_store->stat(id, meta);
            if (st == lcp::kOk) {
                put_u64(out, meta.len);
                put_u32(out, meta.crc);
                put_u8(out, meta.sealed ? 1 : 0);
                put_u64(out, meta.mtime_ms);
            }
            return st;
        }
        case lcp::kList: {
            name = "list";
            uint32_t limit = 0;
            uint8_t n = 0;
            std::string after;
            if (!r.u32(limit) || !r.u8(n) || !r.raw(n, after)) return lcp::kBadRequest;
            if (limit == 0 || limit > 10000) limit = 10000;
            std::vector<std::pair<std::string, ReplicaMeta>> rows;
            bool more = false;
            uint8_t status = g_store->list(after, limit, rows, more);
            if (status != lcp::kOk) return status;
            put_u32(out, static_cast<uint32_t>(rows.size()));
            for (const auto& row : rows) {
                out += row.first;
                put_u64(out, row.second.len);
                put_u8(out, row.second.sealed ? 1 : 0);
                put_u64(out, row.second.mtime_ms);
            }
            put_u8(out, more ? 1 : 0);
            return lcp::kOk;
        }
        case lcp::kInspect: {
            name = "stat";
            std::string id;
            uint8_t deep = 0;
            uint64_t len = 0;
            uint32_t crc = 0;
            if (!r.raw(lcp::kIdLen, id) || !r.u8(deep) || deep > 1) return lcp::kBadRequest;
            uint8_t status = g_store->inspect(id, deep != 0, len, crc);
            if (status == lcp::kOk) {
                put_u64(out, len);
                put_u32(out, crc);
            }
            return status;
        }
        case lcp::kDelete: {
            name = "delete";
            std::string id;
            uint64_t freed = 0;
            if (!r.raw(lcp::kIdLen, id)) return lcp::kBadRequest;
            uint8_t st = g_store->remove(id, freed);
            if (st == lcp::kOk) put_u64(out, freed);
            return st;
        }
        default:
            name = "unknown";
            return lcp::kBadRequest;
    }
}

void serve_conn(int fd) {
    for (;;) {
        std::string frame;
        // Idle connections are kept for up to ten minutes.
        if (!recv_frame(fd, frame, lcp::kMaxFrame, now_ms() + 600000)) break;
        if (frame.size() < 9) break;
        uint8_t op = static_cast<uint8_t>(frame[0]);
        Reader header(frame.data() + 1, 8);
        uint64_t id = 0;
        header.u64(id);
        Reader body(frame.data() + 9, frame.size() - 9);
        std::string out;
        const char* name = "unknown";
        uint8_t st = handle(op, body, out, name);
        g_counters.add(name, st);
        std::string resp;
        put_u8(resp, static_cast<uint8_t>(op | 0x80));
        put_u64(resp, id);
        put_u8(resp, st);
        if (st == lcp::kOk) resp += out;
        if (!send_frame(fd, resp, now_ms() + 30000)) break;
    }
    ::close(fd);
}

HttpReply http_handler(const std::string& path) {
    HttpReply reply;
    if (path == "/healthz") {
        reply.content_type = "application/json";
        reply.body = "{\"ready\": true}";
    } else if (path == "/status") {
        reply.content_type = "application/json";
        reply.body = "{\"id\": \"" + g_opts.id + "\", \"role\": \"chunk\", \"volume\": \"" + g_opts.volume + "\"}";
    } else if (path == "/capacity") {
        struct statvfs volume {};
        if (statvfs(g_opts.volume.c_str(), &volume) != 0) {
            reply.code = 503;
        } else {
            reply.content_type = "application/json";
            reply.body = "{\"capacity_bytes\":" +
                std::to_string(static_cast<uint64_t>(volume.f_blocks) * volume.f_frsize) +
                ",\"physical_used_bytes\":" + std::to_string(g_store->volume_bytes()) + "}";
        }
    } else if (path == "/metrics") {
        reply.content_type = "text/plain; version=0.0.4";
        uint64_t open_r = 0, sealed_r = 0;
        g_store->counts(open_r, sealed_r);
        std::string node = "node=\"" + g_opts.id + "\"";
        std::string& b = reply.body;
        b += "# TYPE lattice_chunk_volume_bytes gauge\n";
        b += "lattice_chunk_volume_bytes{" + node + "} " + std::to_string(g_store->volume_bytes()) + "\n";
        b += "# TYPE lattice_chunk_replicas gauge\n";
        b += "lattice_chunk_replicas{" + node + ",state=\"open\"} " + std::to_string(open_r) + "\n";
        b += "lattice_chunk_replicas{" + node + ",state=\"sealed\"} " + std::to_string(sealed_r) + "\n";
        b += "# TYPE lattice_chunk_forward_failures_total counter\n";
        b += "lattice_chunk_forward_failures_total{" + node + "} " + std::to_string(g_forward_failures.load()) + "\n";
        b += "# TYPE lattice_chunk_requests_total counter\n";
        std::lock_guard<std::mutex> lock(g_counters.mu);
        for (const char* op : {"write", "seal", "read", "stat", "list", "delete"}) {
            g_counters.requests.try_emplace({op, "OK"}, 0);
        }
        for (const auto& kv : g_counters.requests) {
            b += "lattice_chunk_requests_total{" + node + ",op=\"" + kv.first.first + "\",code=\"" + kv.first.second + "\"} " +
                 std::to_string(kv.second) + "\n";
        }
    } else {
        reply.code = 404;
        reply.body = "not found\n";
    }
    return reply;
}

int usage() {
    std::fprintf(stderr, "usage: chunkd --id ID --listen HOST:PORT --http HOST:PORT --volume DIR\n");
    return 2;
}

}  // namespace
}  // namespace lattice

int main(int argc, char** argv) {
    using namespace lattice;
    signal(SIGPIPE, SIG_IGN);
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&](std::string& dst) {
            if (i + 1 >= argc) return false;
            dst = argv[++i];
            return true;
        };
        bool ok = true;
        if (arg == "--id") ok = next(g_opts.id);
        else if (arg == "--listen") ok = next(g_opts.listen);
        else if (arg == "--http") ok = next(g_opts.http);
        else if (arg == "--volume") ok = next(g_opts.volume);
        else ok = false;
        if (!ok) return usage();
    }
    if (g_opts.id.empty() || g_opts.listen.empty() || g_opts.http.empty() || g_opts.volume.empty()) return usage();
    static Store store(g_opts.volume);
    std::string error;
    if (!store.open(error)) {
        std::fprintf(stderr, "chunkd: %s\n", error.c_str());
        return 1;
    }
    g_store = &store;
    int lfd = listen_on(g_opts.listen);
    if (lfd < 0) {
        std::fprintf(stderr, "chunkd: cannot listen on %s: %s\n", g_opts.listen.c_str(), std::strerror(-lfd));
        return 1;
    }
    if (!start_http(g_opts.http, http_handler)) {
        std::fprintf(stderr, "chunkd: cannot serve http on %s\n", g_opts.http.c_str());
        return 1;
    }
    std::fprintf(stderr, "chunkd %s: serving %s, volume %s\n", g_opts.id.c_str(), g_opts.listen.c_str(), g_opts.volume.c_str());
    for (;;) {
        int fd = accept(lfd, nullptr, nullptr);
        if (fd < 0) continue;
        std::thread(serve_conn, fd).detach();
    }
}
