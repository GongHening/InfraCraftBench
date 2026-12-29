// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Minimal JSON reader for inventories and command bodies. Numbers keep their source
// text so 64-bit values never pass through a double.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace tw {
namespace json {

enum class Type { Null, Bool, Number, String, Array, Object };

struct Value {
  Type type = Type::Null;
  bool boolean = false;
  std::string text;  // string contents or the literal digits of a number
  std::vector<Value> items;
  std::vector<std::string> keys;
  std::vector<Value> values;

  const Value* get(const std::string& key) const;
  std::string str(const std::string& key, const std::string& fallback = "") const;
  // Accepts a JSON number or a decimal string.
  uint64_t u64(const std::string& key, uint64_t fallback = 0) const;
  bool has(const std::string& key) const { return get(key) != nullptr; }
};

bool parse(const std::string& input, Value* out, std::string* error);
std::string quote(const std::string& s);
bool parse_u64(const std::string& text, uint64_t* out);

}  // namespace json
}  // namespace tw
