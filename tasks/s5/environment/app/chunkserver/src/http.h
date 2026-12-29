// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Small blocking HTTP/1.1 server and client. One request per connection.
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <utility>
#include <vector>

namespace tw {

using HeaderList = std::vector<std::pair<std::string, std::string>>;

struct Request {
  std::string method;
  std::string target;
  std::string path;  // still percent-encoded
  std::string query;
  std::map<std::string, std::string> headers;  // lowercase names
  std::string body;

  std::string header(const std::string& name) const;
  bool param(const std::string& name, std::string* value) const;
};

struct Response {
  int status = 200;
  HeaderList headers;
  std::string body;

  static Response json(int status, const std::string& body);
  static Response error(int status, const std::string& code, const std::string& message, bool retryable,
                        bool definite);
};

using Handler = std::function<Response(const Request&)>;

class HttpServer {
 public:
  HttpServer(int port, Handler handler, int max_connections);
  bool listen(std::string* error);
  void serve();

 private:
  void handle(int fd);

  int port_;
  Handler handler_;
  int max_connections_;
  int listen_fd_ = -1;
  std::atomic<int> active_{0};
};

struct ClientResponse {
  int status = 0;  // 0 means the request did not complete
  std::map<std::string, std::string> headers;
  std::string body;
  std::string error;

  std::string header(const std::string& name) const;
};

ClientResponse http_call(const std::string& method, const std::string& url, const HeaderList& headers,
                         const std::string& body, int timeout_ms);

bool split_url(const std::string& url, std::string* host, int* port, std::string* path);
std::string percent_decode(const std::string& text);
std::vector<std::string> split(const std::string& text, char sep);

}  // namespace tw
