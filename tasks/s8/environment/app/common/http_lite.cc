// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "http_lite.h"

#include <sys/socket.h>
#include <unistd.h>

#include <thread>

#include "net.h"

namespace lattice {
namespace {

const char* reason(int code) {
    switch (code) {
        case 200: return "OK";
        case 404: return "Not Found";
        case 503: return "Service Unavailable";
        default: return "Error";
    }
}

void serve_one(int fd, const std::function<HttpReply(const std::string&)>& handler) {
    std::string request;
    char buf[2048];
    int64_t deadline = now_ms() + 5000;
    while (request.find("\r\n\r\n") == std::string::npos && request.size() < 16384 && now_ms() < deadline) {
        ssize_t r = recv(fd, buf, sizeof buf, 0);
        if (r <= 0) break;
        request.append(buf, static_cast<size_t>(r));
    }
    std::string path = "/";
    size_t sp1 = request.find(' ');
    if (sp1 != std::string::npos) {
        size_t sp2 = request.find(' ', sp1 + 1);
        if (sp2 != std::string::npos) path = request.substr(sp1 + 1, sp2 - sp1 - 1);
    }
    size_t q = path.find('?');
    if (q != std::string::npos) path.resize(q);
    HttpReply reply = handler(path);
    std::string out = "HTTP/1.1 " + std::to_string(reply.code) + " " + reason(reply.code) + "\r\n";
    out += "Content-Type: " + reply.content_type + "\r\n";
    out += "Content-Length: " + std::to_string(reply.body.size()) + "\r\n";
    out += "Connection: close\r\n\r\n";
    out += reply.body;
    write_all(fd, out.data(), out.size(), now_ms() + 5000);
    close(fd);
}

}  // namespace

bool start_http(const std::string& hostport, std::function<HttpReply(const std::string& path)> handler) {
    int lfd = listen_on(hostport);
    if (lfd < 0) return false;
    std::thread([lfd, handler]() {
        for (;;) {
            int fd = accept(lfd, nullptr, nullptr);
            if (fd < 0) continue;
            std::thread(serve_one, fd, handler).detach();
        }
    }).detach();
    return true;
}

}  // namespace lattice
