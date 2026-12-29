// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Minimal HTTP/1.1 JSON poster used to talk to the local heron-agent.
#pragma once

#include <string>

namespace heron {

struct Endpoint {
  std::string host;
  int port = 80;
  std::string path = "/";
};

bool ParseUrl(const std::string& url, Endpoint* endpoint);

class Reporter {
 public:
  explicit Reporter(Endpoint endpoint, int timeout_ms = 2000);

  // POSTs a JSON document; returns the HTTP status or -1 on transport errors.
  int Post(const std::string& json) const;

 private:
  Endpoint endpoint_;
  int timeout_ms_;
};

std::string EscapeJson(const std::string& text);

}  // namespace heron
