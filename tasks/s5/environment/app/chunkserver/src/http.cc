// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "http.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <thread>

namespace tw {
namespace {

constexpr size_t kMaxHeaderBytes = 64 * 1024;
constexpr size_t kMaxBodyBytes = 8 * 1024 * 1024;
constexpr size_t kMaxResponseBytes = 64 * 1024 * 1024;

std::string lower(std::string s) {
  for (char& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

std::string trim(const std::string& s) {
  size_t a = 0, b = s.size();
  while (a < b && (s[a] == ' ' || s[a] == '\t')) ++a;
  while (b > a && (s[b - 1] == ' ' || s[b - 1] == '\t')) --b;
  return s.substr(a, b - a);
}

const char* reason(int status) {
  switch (status) {
    case 200: return "OK";
    case 201: return "Created";
    case 202: return "Accepted";
    case 204: return "No Content";
    case 400: return "Bad Request";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 409: return "Conflict";
    case 410: return "Gone";
    case 413: return "Payload Too Large";
    case 416: return "Range Not Satisfiable";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 502: return "Bad Gateway";
    case 503: return "Service Unavailable";
    default: return "Status";
  }
}

bool send_all(int fd, const char* data, size_t len) {
  while (len > 0) {
    ssize_t n = ::send(fd, data, len, MSG_NOSIGNAL);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return false;
    data += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

void set_timeouts(int fd, int timeout_ms) {
  timeval tv{};
  tv.tv_sec = timeout_ms / 1000;
  tv.tv_usec = (timeout_ms % 1000) * 1000;
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

// Parses "Name: value" lines between `begin` and `end` (exclusive) into lowercase keys.
void parse_headers(const std::string& raw, size_t begin, size_t end, std::map<std::string, std::string>* out) {
  size_t at = begin;
  while (at < end) {
    size_t eol = raw.find("\r\n", at);
    if (eol == std::string::npos || eol > end) eol = end;
    std::string line = raw.substr(at, eol - at);
    size_t colon = line.find(':');
    if (colon != std::string::npos) (*out)[lower(trim(line.substr(0, colon)))] = trim(line.substr(colon + 1));
    at = eol + 2;
  }
}

bool parse_size(const std::string& text, size_t* out) {
  if (text.empty() || text.size() > 18) return false;
  size_t v = 0;
  for (char c : text) {
    if (c < '0' || c > '9') return false;
    v = v * 10 + static_cast<size_t>(c - '0');
  }
  *out = v;
  return true;
}

bool connect_with_timeout(int fd, const sockaddr* addr, socklen_t len, int timeout_ms) {
  int flags = ::fcntl(fd, F_GETFL, 0);
  ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  int rc = ::connect(fd, addr, len);
  if (rc != 0) {
    if (errno != EINPROGRESS) return false;
    pollfd p{};
    p.fd = fd;
    p.events = POLLOUT;
    if (::poll(&p, 1, timeout_ms) != 1) return false;
    int err = 0;
    socklen_t elen = sizeof err;
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0 || err != 0) return false;
  }
  ::fcntl(fd, F_SETFL, flags);
  return true;
}

}  // namespace

std::string Request::header(const std::string& name) const {
  auto it = headers.find(lower(name));
  return it == headers.end() ? std::string() : it->second;
}

bool Request::param(const std::string& name, std::string* value) const {
  for (const std::string& part : split(query, '&')) {
    size_t eq = part.find('=');
    std::string key = percent_decode(part.substr(0, eq));
    if (key == name) {
      *value = eq == std::string::npos ? std::string() : percent_decode(part.substr(eq + 1));
      return true;
    }
  }
  return false;
}

std::string ClientResponse::header(const std::string& name) const {
  auto it = headers.find(lower(name));
  return it == headers.end() ? std::string() : it->second;
}

Response Response::json(int status, const std::string& body) {
  Response r;
  r.status = status;
  r.headers.emplace_back("Content-Type", "application/json");
  r.body = body;
  return r;
}

Response Response::error(int status, const std::string& code, const std::string& message, bool retryable,
                         bool definite) {
  std::string body = "{\"code\":\"" + code + "\",\"message\":\"";
  for (char c : message) body += (c == '"' || c == '\\') ? '\'' : c;
  body += std::string("\",\"retryable\":") + (retryable ? "true" : "false") + ",\"definite\":" +
          (definite ? "true" : "false") + "}";
  return json(status, body);
}

std::vector<std::string> split(const std::string& text, char sep) {
  std::vector<std::string> out;
  if (text.empty()) return out;
  size_t at = 0;
  while (true) {
    size_t next = text.find(sep, at);
    out.push_back(text.substr(at, next == std::string::npos ? std::string::npos : next - at));
    if (next == std::string::npos) break;
    at = next + 1;
  }
  return out;
}

std::string percent_decode(const std::string& text) {
  std::string out;
  for (size_t i = 0; i < text.size(); ++i) {
    if (text[i] == '%' && i + 2 < text.size() && std::isxdigit(static_cast<unsigned char>(text[i + 1])) &&
        std::isxdigit(static_cast<unsigned char>(text[i + 2]))) {
      out.push_back(static_cast<char>(std::stoi(text.substr(i + 1, 2), nullptr, 16)));
      i += 2;
    } else {
      out.push_back(text[i]);
    }
  }
  return out;
}

bool split_url(const std::string& url, std::string* host, int* port, std::string* path) {
  const std::string scheme = "http://";
  if (url.compare(0, scheme.size(), scheme) != 0) return false;
  size_t start = scheme.size();
  size_t slash = url.find('/', start);
  std::string authority = url.substr(start, slash == std::string::npos ? std::string::npos : slash - start);
  *path = slash == std::string::npos ? "" : url.substr(slash);
  size_t colon = authority.rfind(':');
  if (colon == std::string::npos) {
    *host = authority;
    *port = 80;
    return !host->empty();
  }
  *host = authority.substr(0, colon);
  try {
    *port = std::stoi(authority.substr(colon + 1));
  } catch (...) {
    return false;
  }
  return !host->empty() && *port > 0 && *port < 65536;
}

HttpServer::HttpServer(int port, Handler handler, int max_connections)
    : port_(port), handler_(std::move(handler)), max_connections_(max_connections) {}

bool HttpServer::listen(std::string* error) {
  listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd_ < 0) {
    *error = std::strerror(errno);
    return false;
  }
  int one = 1;
  ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(static_cast<uint16_t>(port_));
  if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 || ::listen(listen_fd_, 256) != 0) {
    *error = std::strerror(errno);
    return false;
  }
  return true;
}

void HttpServer::serve() {
  while (true) {
    int fd = ::accept(listen_fd_, nullptr, nullptr);
    if (fd < 0) {
      if (errno == EINTR || errno == ECONNABORTED || errno == EMFILE) continue;
      return;
    }
    if (active_.load() >= max_connections_) {
      Response busy = Response::error(503, "UNAVAILABLE", "too many connections", true, true);
      std::string head = "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: " +
                         std::to_string(busy.body.size()) + "\r\nConnection: close\r\n\r\n";
      send_all(fd, head.data(), head.size());
      send_all(fd, busy.body.data(), busy.body.size());
      ::close(fd);
      continue;
    }
    ++active_;
    std::thread([this, fd]() {
      handle(fd);
      ::close(fd);
      --active_;
    }).detach();
  }
}

void HttpServer::handle(int fd) {
  set_timeouts(fd, 30000);
  std::string buf;
  char tmp[65536];
  size_t header_end = std::string::npos;
  while (header_end == std::string::npos) {
    if (buf.size() > kMaxHeaderBytes) return;
    ssize_t n = ::recv(fd, tmp, sizeof tmp, 0);
    if (n <= 0) return;
    buf.append(tmp, static_cast<size_t>(n));
    size_t pos = buf.find("\r\n\r\n");
    if (pos != std::string::npos) header_end = pos + 4;
  }
  Request req;
  size_t line_end = buf.find("\r\n");
  std::vector<std::string> parts = split(buf.substr(0, line_end), ' ');
  if (parts.size() != 3) return;
  req.method = parts[0];
  req.target = parts[1];
  size_t q = req.target.find('?');
  req.path = req.target.substr(0, q);
  req.query = q == std::string::npos ? "" : req.target.substr(q + 1);
  parse_headers(buf, line_end + 2, header_end - 4, &req.headers);
  Response resp;
  size_t length = 0;
  std::string declared = req.header("content-length");
  if (!req.header("transfer-encoding").empty()) {
    resp = Response::error(400, "INVALID_ARGUMENT", "chunked bodies are not supported", false, true);
  } else if (!declared.empty() && (!parse_size(declared, &length) || length > kMaxBodyBytes)) {
    resp = Response::error(413, "INVALID_ARGUMENT", "body too large", false, true);
  } else {
    req.body = buf.substr(header_end);
    while (req.body.size() < length) {
      ssize_t n = ::recv(fd, tmp, sizeof tmp, 0);
      if (n <= 0) return;
      req.body.append(tmp, static_cast<size_t>(n));
    }
    req.body.resize(length);
    resp = handler_(req);
  }
  std::string head = "HTTP/1.1 " + std::to_string(resp.status) + " " + reason(resp.status) + "\r\n";
  for (const auto& h : resp.headers) head += h.first + ": " + h.second + "\r\n";
  head += "Content-Length: " + std::to_string(resp.body.size()) + "\r\nConnection: close\r\n\r\n";
  if (send_all(fd, head.data(), head.size())) send_all(fd, resp.body.data(), resp.body.size());
  ::shutdown(fd, SHUT_WR);
}

ClientResponse http_call(const std::string& method, const std::string& url, const HeaderList& headers,
                         const std::string& body, int timeout_ms) {
  ClientResponse r;
  std::string host, path;
  int port = 0;
  if (!split_url(url, &host, &port, &path)) {
    r.error = "bad url " + url;
    return r;
  }
  if (path.empty()) path = "/";
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  if (::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0 || res == nullptr) {
    r.error = "cannot resolve " + host;
    return r;
  }
  int fd = -1;
  for (addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
    fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) continue;
    if (connect_with_timeout(fd, ai->ai_addr, ai->ai_addrlen, timeout_ms)) break;
    ::close(fd);
    fd = -1;
  }
  ::freeaddrinfo(res);
  if (fd < 0) {
    r.error = "connect failed: " + url;
    return r;
  }
  set_timeouts(fd, timeout_ms);
  std::string head = method + " " + path + " HTTP/1.1\r\nHost: " + host + ":" + std::to_string(port) +
                     "\r\nContent-Length: " + std::to_string(body.size()) + "\r\nConnection: close\r\n";
  for (const auto& h : headers) head += h.first + ": " + h.second + "\r\n";
  head += "\r\n";
  if (!send_all(fd, head.data(), head.size()) || !send_all(fd, body.data(), body.size())) {
    ::close(fd);
    r.error = "send failed";
    return r;
  }
  std::string buf;
  char tmp[65536];
  size_t header_end = std::string::npos;
  size_t expected = std::string::npos;
  while (true) {
    if (header_end != std::string::npos && expected != std::string::npos && buf.size() >= header_end + expected) break;
    ssize_t n = ::recv(fd, tmp, sizeof tmp, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) {
      ::close(fd);
      r.error = "receive timeout or error";
      return r;
    }
    if (n == 0) break;
    buf.append(tmp, static_cast<size_t>(n));
    if (buf.size() > kMaxResponseBytes) break;
    if (header_end == std::string::npos) {
      size_t pos = buf.find("\r\n\r\n");
      if (pos != std::string::npos) {
        header_end = pos + 4;
        std::map<std::string, std::string> hs;
        parse_headers(buf, buf.find("\r\n") + 2, pos, &hs);
        size_t len = 0;
        auto it = hs.find("content-length");
        if (it != hs.end() && parse_size(it->second, &len)) expected = len;
      }
    }
  }
  ::close(fd);
  if (header_end == std::string::npos) {
    r.error = "truncated response";
    return r;
  }
  size_t line_end = buf.find("\r\n");
  std::vector<std::string> status = split(buf.substr(0, line_end), ' ');
  if (status.size() < 2) {
    r.error = "malformed status line";
    return r;
  }
  try {
    r.status = std::stoi(status[1]);
  } catch (...) {
    r.error = "malformed status code";
    return r;
  }
  parse_headers(buf, line_end + 2, header_end - 4, &r.headers);
  r.body = buf.substr(header_end);
  if (expected != std::string::npos) {
    if (r.body.size() < expected) {
      r.status = 0;
      r.error = "truncated body";
      return r;
    }
    r.body.resize(expected);
  }
  return r;
}

}  // namespace tw
