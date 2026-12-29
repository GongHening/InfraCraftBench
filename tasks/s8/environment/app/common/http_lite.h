// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Minimal HTTP/1.1 GET responder for /healthz, /status and /metrics.
#pragma once

#include <functional>
#include <string>

namespace lattice {

struct HttpReply {
    int code = 200;
    std::string content_type = "text/plain";
    std::string body;
};

// Starts a detached thread serving GET requests; returns false if the bind fails.
bool start_http(const std::string& hostport, std::function<HttpReply(const std::string& path)> handler);

}  // namespace lattice
