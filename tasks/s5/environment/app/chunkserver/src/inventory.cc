// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "inventory.h"

#include <fstream>
#include <sstream>

#include "json.h"

namespace tw {

const NodeInfo* Inventory::find(const std::string& id) const {
  for (const NodeInfo& n : nodes)
    if (n.id == id) return &n;
  return nullptr;
}

std::vector<NodeInfo> Inventory::with_role(const std::string& role) const {
  std::vector<NodeInfo> out;
  for (const NodeInfo& n : nodes)
    if (n.role == role) out.push_back(n);
  return out;
}

int64_t Inventory::setting(const std::string& key, int64_t fallback) const {
  auto it = config.find(key);
  return it == config.end() ? fallback : it->second;
}

bool load_inventory(const std::string& path, Inventory* out, std::string* error) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    *error = "cannot open " + path;
    return false;
  }
  std::stringstream ss;
  ss << in.rdbuf();
  json::Value root;
  if (!json::parse(ss.str(), &root, error)) return false;
  out->cluster_id = root.str("cluster_id");
  out->alert_url = root.str("alert_url");
  if (const json::Value* cfg = root.get("config")) {
    for (size_t i = 0; i < cfg->keys.size(); ++i) {
      const std::string& text = cfg->values[i].text;
      if (cfg->values[i].type != json::Type::Number || text.empty()) continue;
      try {
        out->config[cfg->keys[i]] = std::stoll(text);
      } catch (...) {
        // Non-integer settings are not used by tidechunk.
      }
    }
  }
  const json::Value* nodes = root.get("nodes");
  if (nodes == nullptr || nodes->type != json::Type::Array) {
    *error = "inventory has no nodes array";
    return false;
  }
  for (const json::Value& n : nodes->items) {
    NodeInfo info;
    info.id = n.str("id");
    info.role = n.str("role");
    info.rack = n.str("rack");
    info.url = n.str("url");
    info.peer_url = n.str("peer_url");
    info.data_dir = n.str("data_dir");
    if (info.id.empty() || info.url.empty()) {
      *error = "inventory node without id or url";
      return false;
    }
    out->nodes.push_back(info);
  }
  return true;
}

}  // namespace tw
