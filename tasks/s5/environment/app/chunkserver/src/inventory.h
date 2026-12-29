// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace tw {

struct NodeInfo {
  std::string id;
  std::string role;
  std::string rack;
  std::string url;
  std::string peer_url;
  std::string data_dir;
};

struct Inventory {
  std::string cluster_id;
  std::string alert_url;
  std::map<std::string, int64_t> config;
  std::vector<NodeInfo> nodes;

  const NodeInfo* find(const std::string& id) const;
  std::vector<NodeInfo> with_role(const std::string& role) const;
  int64_t setting(const std::string& key, int64_t fallback) const;
};

bool load_inventory(const std::string& path, Inventory* out, std::string* error);

}  // namespace tw
