// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Replica files on one chunk volume: V/chunks/<hh>/<id> plus a "<id>.meta" sidecar.
#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

namespace lattice {

struct ReplicaMeta {
    uint64_t len = 0;
    uint32_t crc = 0;
    bool sealed = false;
    uint64_t mtime_ms = 0;
};

class Store {
public:
    explicit Store(std::string volume);
    // Scans replica files and rebuilds the in-memory index.
    bool open(std::string& error);

    uint8_t write(const std::string& id, uint64_t offset, const std::string& data, uint64_t& new_len);
    uint8_t seal(const std::string& id, uint64_t len, uint32_t crc);
    uint8_t read(const std::string& id, uint64_t offset, uint32_t count, std::string& out);
    uint8_t stat(const std::string& id, ReplicaMeta& meta);
    uint8_t inspect(const std::string& id, bool deep, uint64_t& len, uint32_t& crc);
    // Deletes a replica with its sidecar. Freed is the number of bytes that the volume got back.
    uint8_t remove(const std::string& id, uint64_t& freed);
    uint8_t list(const std::string& after, uint32_t limit, std::vector<std::pair<std::string, ReplicaMeta>>& out, bool& more);

    // Sum of regular file lengths throughout the volume.
    uint64_t volume_bytes();
    void counts(uint64_t& open_replicas, uint64_t& sealed_replicas);

    static bool valid_id(const std::string& id);

private:
    std::string data_path(const std::string& id) const;
    std::string meta_path(const std::string& id) const;
    bool read_inventory(std::map<std::string, ReplicaMeta>& inventory) const;
    std::mutex& bucket(const std::string& id);
    bool save_meta(const std::string& id, const ReplicaMeta& meta);

    std::string volume_;
    std::mutex mu_;
    std::array<std::mutex, 256> buckets_;
    std::map<std::string, ReplicaMeta> index_;
};

}  // namespace lattice
