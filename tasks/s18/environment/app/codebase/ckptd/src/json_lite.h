// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Minimal JSON DOM for ckptd control messages. Not a general-purpose library.
#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace ckptd {

class Json {
 public:
  enum class Kind { kNull, kBool, kNumber, kString, kArray, kObject };

  Kind kind = Kind::kNull;
  bool boolean = false;
  bool is_integer = false;
  int64_t integer = 0;
  double number = 0.0;
  std::string text;
  std::vector<Json> items;
  std::vector<std::pair<std::string, Json>> fields;

  static bool Parse(const std::string& input, Json* out, std::string* error);
  static Json String(const std::string& value);
  static Json Integer(int64_t value);
  static Json Array();
  static Json Object();

  const Json* Find(const std::string& key) const;
  bool GetString(const std::string& key, std::string* out) const;
  bool GetInt(const std::string& key, int64_t* out) const;
  void Set(const std::string& key, Json value);
  std::string Serialize() const;
};

std::string QuoteJson(const std::string& value);

}  // namespace ckptd
