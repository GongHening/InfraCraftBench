// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// LCP/1 client used by liblattice to write chains and read replicas.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace lattice {

struct ChainMember {
    std::string node;
    std::string addr;
};

class ChunkClient {
public:
    // Each returns an LCP status (chunk/protocol.h) or -1 when the server could not be reached.
    int write(const std::vector<ChainMember>& chain, const std::string& id, uint64_t offset, const std::string& data,
              int64_t deadline);
    int seal(const std::vector<ChainMember>& chain, const std::string& id, uint64_t len, uint32_t crc, int64_t deadline);
    int read(const std::string& addr, const std::string& id, uint64_t offset, uint32_t count, std::string& out,
             int64_t deadline);

private:
    int exchange(const std::string& addr, uint8_t op, const std::string& body, std::string& out, int64_t deadline);
};

}  // namespace lattice
