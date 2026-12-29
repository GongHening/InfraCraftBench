// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "json_lite.h"

#include <cerrno>
#include <cmath>
#include <cstdio>
#include <cstdlib>

namespace ckptd {
namespace {

constexpr int kMaxDepth = 64;

class Parser {
 public:
  explicit Parser(const std::string& input) : input_(input) {}

  bool Run(Json* out, std::string* error) {
    SkipSpace();
    if (!Value(out, 0)) {
      *error = error_.empty() ? "invalid JSON" : error_;
      return false;
    }
    SkipSpace();
    if (pos_ != input_.size()) {
      *error = "trailing characters after JSON value";
      return false;
    }
    return true;
  }

 private:
  void SkipSpace() {
    while (pos_ < input_.size() && (input_[pos_] == ' ' || input_[pos_] == '\n' ||
                                    input_[pos_] == '\r' || input_[pos_] == '\t')) {
      ++pos_;
    }
  }

  bool Fail(const char* message) {
    if (error_.empty()) error_ = message;
    return false;
  }

  bool Literal(const char* word) {
    std::size_t length = 0;
    while (word[length] != '\0') ++length;
    if (input_.compare(pos_, length, word) != 0) return Fail("unexpected literal");
    pos_ += length;
    return true;
  }

  bool Value(Json* out, int depth) {
    if (depth > kMaxDepth) return Fail("JSON nesting too deep");
    if (pos_ >= input_.size()) return Fail("unexpected end of JSON");
    char c = input_[pos_];
    if (c == '{') return ObjectValue(out, depth);
    if (c == '[') return ArrayValue(out, depth);
    if (c == '"') {
      out->kind = Json::Kind::kString;
      return StringValue(&out->text);
    }
    if (c == 't') {
      out->kind = Json::Kind::kBool;
      out->boolean = true;
      return Literal("true");
    }
    if (c == 'f') {
      out->kind = Json::Kind::kBool;
      out->boolean = false;
      return Literal("false");
    }
    if (c == 'n') {
      out->kind = Json::Kind::kNull;
      return Literal("null");
    }
    return NumberValue(out);
  }

  bool ObjectValue(Json* out, int depth) {
    out->kind = Json::Kind::kObject;
    ++pos_;
    SkipSpace();
    if (pos_ < input_.size() && input_[pos_] == '}') {
      ++pos_;
      return true;
    }
    while (true) {
      SkipSpace();
      if (pos_ >= input_.size() || input_[pos_] != '"') return Fail("object key expected");
      std::string key;
      if (!StringValue(&key)) return false;
      if (out->Find(key) != nullptr) return Fail("duplicate object key");
      SkipSpace();
      if (pos_ >= input_.size() || input_[pos_] != ':') return Fail("':' expected");
      ++pos_;
      SkipSpace();
      Json value;
      if (!Value(&value, depth + 1)) return false;
      out->fields.emplace_back(std::move(key), std::move(value));
      SkipSpace();
      if (pos_ < input_.size() && input_[pos_] == ',') {
        ++pos_;
        continue;
      }
      if (pos_ < input_.size() && input_[pos_] == '}') {
        ++pos_;
        return true;
      }
      return Fail("',' or '}' expected");
    }
  }

  bool ArrayValue(Json* out, int depth) {
    out->kind = Json::Kind::kArray;
    ++pos_;
    SkipSpace();
    if (pos_ < input_.size() && input_[pos_] == ']') {
      ++pos_;
      return true;
    }
    while (true) {
      SkipSpace();
      Json value;
      if (!Value(&value, depth + 1)) return false;
      out->items.push_back(std::move(value));
      SkipSpace();
      if (pos_ < input_.size() && input_[pos_] == ',') {
        ++pos_;
        continue;
      }
      if (pos_ < input_.size() && input_[pos_] == ']') {
        ++pos_;
        return true;
      }
      return Fail("',' or ']' expected");
    }
  }

  static void AppendUtf8(uint32_t code, std::string* out) {
    if (code < 0x80) {
      out->push_back(static_cast<char>(code));
    } else if (code < 0x800) {
      out->push_back(static_cast<char>(0xC0 | (code >> 6)));
      out->push_back(static_cast<char>(0x80 | (code & 0x3F)));
    } else if (code < 0x10000) {
      out->push_back(static_cast<char>(0xE0 | (code >> 12)));
      out->push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
      out->push_back(static_cast<char>(0x80 | (code & 0x3F)));
    } else {
      out->push_back(static_cast<char>(0xF0 | (code >> 18)));
      out->push_back(static_cast<char>(0x80 | ((code >> 12) & 0x3F)));
      out->push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
      out->push_back(static_cast<char>(0x80 | (code & 0x3F)));
    }
  }

  bool Hex4(uint32_t* out) {
    if (pos_ + 4 > input_.size()) return Fail("short unicode escape");
    uint32_t value = 0;
    for (int i = 0; i < 4; ++i) {
      char c = input_[pos_++];
      value <<= 4;
      if (c >= '0' && c <= '9') value |= static_cast<uint32_t>(c - '0');
      else if (c >= 'a' && c <= 'f') value |= static_cast<uint32_t>(c - 'a' + 10);
      else if (c >= 'A' && c <= 'F') value |= static_cast<uint32_t>(c - 'A' + 10);
      else return Fail("bad unicode escape");
    }
    *out = value;
    return true;
  }

  bool StringValue(std::string* out) {
    ++pos_;  // opening quote
    out->clear();
    while (pos_ < input_.size()) {
      char c = input_[pos_++];
      if (c == '"') return true;
      if (static_cast<unsigned char>(c) < 0x20) return Fail("control character in string");
      if (c != '\\') {
        out->push_back(c);
        continue;
      }
      if (pos_ >= input_.size()) return Fail("dangling escape");
      char e = input_[pos_++];
      switch (e) {
        case '"': out->push_back('"'); break;
        case '\\': out->push_back('\\'); break;
        case '/': out->push_back('/'); break;
        case 'b': out->push_back('\b'); break;
        case 'f': out->push_back('\f'); break;
        case 'n': out->push_back('\n'); break;
        case 'r': out->push_back('\r'); break;
        case 't': out->push_back('\t'); break;
        case 'u': {
          uint32_t code = 0;
          if (!Hex4(&code)) return false;
          if (code >= 0xD800 && code <= 0xDBFF) {
            uint32_t low = 0;
            if (pos_ + 2 > input_.size() || input_[pos_] != '\\' || input_[pos_ + 1] != 'u') {
              return Fail("unpaired surrogate");
            }
            pos_ += 2;
            if (!Hex4(&low) || low < 0xDC00 || low > 0xDFFF) return Fail("bad surrogate pair");
            code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
          } else if (code >= 0xDC00 && code <= 0xDFFF) {
            return Fail("unpaired surrogate");
          }
          AppendUtf8(code, out);
          break;
        }
        default:
          return Fail("unknown escape");
      }
    }
    return Fail("unterminated string");
  }

  bool NumberValue(Json* out) {
    std::size_t start = pos_;
    bool fractional = false;
    if (input_[pos_] == '-') ++pos_;
    if (pos_ >= input_.size() || input_[pos_] < '0' || input_[pos_] > '9') return Fail("bad number");
    while (pos_ < input_.size()) {
      char c = input_[pos_];
      if (c >= '0' && c <= '9') {
        ++pos_;
      } else if (c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-') {
        fractional = true;
        ++pos_;
      } else {
        break;
      }
    }
    std::string token = input_.substr(start, pos_ - start);
    out->kind = Json::Kind::kNumber;
    errno = 0;
    char* end = nullptr;
    out->number = std::strtod(token.c_str(), &end);
    if (end == nullptr || *end != '\0' || !std::isfinite(out->number)) return Fail("bad number");
    if (!fractional) {
      errno = 0;
      long long value = std::strtoll(token.c_str(), &end, 10);
      if (errno == 0 && end != nullptr && *end == '\0') {
        out->is_integer = true;
        out->integer = static_cast<int64_t>(value);
      }
    }
    return true;
  }

  const std::string& input_;
  std::size_t pos_ = 0;
  std::string error_;
};

}  // namespace

bool Json::Parse(const std::string& input, Json* out, std::string* error) {
  *out = Json();
  return Parser(input).Run(out, error);
}

Json Json::String(const std::string& value) {
  Json json;
  json.kind = Kind::kString;
  json.text = value;
  return json;
}

Json Json::Integer(int64_t value) {
  Json json;
  json.kind = Kind::kNumber;
  json.is_integer = true;
  json.integer = value;
  json.number = static_cast<double>(value);
  return json;
}

Json Json::Array() {
  Json json;
  json.kind = Kind::kArray;
  return json;
}

Json Json::Object() {
  Json json;
  json.kind = Kind::kObject;
  return json;
}

const Json* Json::Find(const std::string& key) const {
  for (const auto& field : fields) {
    if (field.first == key) return &field.second;
  }
  return nullptr;
}

bool Json::GetString(const std::string& key, std::string* out) const {
  const Json* value = Find(key);
  if (value == nullptr || value->kind != Kind::kString) return false;
  *out = value->text;
  return true;
}

bool Json::GetInt(const std::string& key, int64_t* out) const {
  const Json* value = Find(key);
  if (value == nullptr || value->kind != Kind::kNumber || !value->is_integer) return false;
  *out = value->integer;
  return true;
}

void Json::Set(const std::string& key, Json value) {
  for (auto& field : fields) {
    if (field.first == key) {
      field.second = std::move(value);
      return;
    }
  }
  fields.emplace_back(key, std::move(value));
}

std::string QuoteJson(const std::string& value) {
  std::string out = "\"";
  for (unsigned char c : value) {
    switch (c) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (c < 0x20) {
          char buffer[8];
          std::snprintf(buffer, sizeof(buffer), "\\u%04x", c);
          out += buffer;
        } else {
          out.push_back(static_cast<char>(c));
        }
    }
  }
  out.push_back('"');
  return out;
}

std::string Json::Serialize() const {
  switch (kind) {
    case Kind::kNull:
      return "null";
    case Kind::kBool:
      return boolean ? "true" : "false";
    case Kind::kNumber: {
      if (is_integer) return std::to_string(integer);
      char buffer[40];
      std::snprintf(buffer, sizeof(buffer), "%.17g", number);
      return buffer;
    }
    case Kind::kString:
      return QuoteJson(text);
    case Kind::kArray: {
      std::string out = "[";
      for (std::size_t i = 0; i < items.size(); ++i) {
        if (i) out += ",";
        out += items[i].Serialize();
      }
      return out + "]";
    }
    case Kind::kObject: {
      std::string out = "{";
      for (std::size_t i = 0; i < fields.size(); ++i) {
        if (i) out += ",";
        out += QuoteJson(fields[i].first) + ":" + fields[i].second.Serialize();
      }
      return out + "}";
    }
  }
  return "null";
}

}  // namespace ckptd
