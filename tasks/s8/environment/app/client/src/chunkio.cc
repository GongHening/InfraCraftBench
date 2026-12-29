// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "chunkio.h"

#include <unistd.h>

#include "../../chunk/protocol.h"
#include "../../common/net.h"
#include "../../common/wire.h"

namespace lattice {
namespace {

void encode_chain(std::string& body, const std::vector<ChainMember>& chain) {
    put_u8(body, 0);
    put_u8(body, static_cast<uint8_t>(chain.size()));
    for (const auto& member : chain) put_str16(body, member.addr);
}

}  // namespace

int ChunkClient::exchange(const std::string& addr, uint8_t op, const std::string& body, std::string& out, int64_t deadline) {
    int fd = dial(addr, deadline);
    if (fd < 0) return -1;
    std::string request;
    put_u8(request, op);
    put_u64(request, 7);
    request += body;
    std::string response;
    bool ok = send_frame(fd, request, deadline) && recv_frame(fd, response, lcp::kMaxFrame, deadline);
    ::close(fd);
    if (!ok || response.size() < 10 || static_cast<uint8_t>(response[0]) != (op | 0x80)) return -1;
    out = response.substr(10);
    return static_cast<uint8_t>(response[9]);
}

int ChunkClient::write(const std::vector<ChainMember>& chain, const std::string& id, uint64_t offset,
                       const std::string& data, int64_t deadline) {
    if (chain.empty()) return lcp::kBadRequest;
    std::string body = id;
    put_u64(body, offset);
    encode_chain(body, chain);
    put_bytes32(body, data);
    std::string out;
    return exchange(chain.front().addr, lcp::kWrite, body, out, deadline);
}

int ChunkClient::seal(const std::vector<ChainMember>& chain, const std::string& id, uint64_t len, uint32_t crc,
                      int64_t deadline) {
    if (chain.empty()) return lcp::kBadRequest;
    std::string body = id;
    put_u64(body, len);
    put_u32(body, crc);
    encode_chain(body, chain);
    std::string out;
    return exchange(chain.front().addr, lcp::kSeal, body, out, deadline);
}

int ChunkClient::read(const std::string& addr, const std::string& id, uint64_t offset, uint32_t count,
                      std::string& out, int64_t deadline) {
    std::string body = id;
    put_u64(body, offset);
    put_u32(body, count);
    std::string reply;
    int st = exchange(addr, lcp::kRead, body, reply, deadline);
    if (st != lcp::kOk) return st;
    Reader r(reply);
    if (!r.bytes32(out)) return -1;
    return lcp::kOk;
}

}  // namespace lattice
