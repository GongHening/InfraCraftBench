// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "server.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <memory>
#include <sys/socket.h>
#include <sys/un.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "frame.h"
#include "json_lite.h"
#include "metrics.h"

namespace ckptd {
namespace {

std::string ErrorJson(const std::string& message) {
  return "{\"error\":" + QuoteJson(message) + "}";
}

std::string Dirname(const std::string& path) {
  std::size_t slash = path.rfind('/');
  return slash == std::string::npos ? "." : path.substr(0, slash);
}

}  // namespace

bool Server::Listen(std::string* error) {
  if (!MakeDirs(Dirname(config_.socket_path), error)) return false;
  ::unlink(config_.socket_path.c_str());
  listener_ = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (listener_ < 0) {
    *error = std::string("socket: ") + std::strerror(errno);
    return false;
  }
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  if (config_.socket_path.size() >= sizeof(address.sun_path)) {
    *error = "socket path too long";
    return false;
  }
  std::memcpy(address.sun_path, config_.socket_path.c_str(), config_.socket_path.size() + 1);
  if (::bind(listener_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 ||
      ::listen(listener_, 64) != 0) {
    *error = std::string("bind ") + config_.socket_path + ": " + std::strerror(errno);
    return false;
  }
  return true;
}

void Server::Run() {
  while (!stopping_.load()) {
    int client = ::accept(listener_, nullptr, nullptr);
    if (client < 0) {
      if (errno == EINTR) continue;
      if (stopping_.load()) break;
      std::perror("ckptd accept");
      continue;
    }
    std::thread([this, client] { Handle(client); }).detach();
  }
}

void Server::Stop() {
  stopping_.store(true);
  if (listener_ >= 0) {
    ::shutdown(listener_, SHUT_RDWR);
    ::close(listener_);
    listener_ = -1;
  }
}

void Server::Handle(int fd) {
  Counters& counters = GlobalCounters();
  std::unique_ptr<Transaction> txn;
  std::vector<uint8_t> buffer;
  while (true) {
    uint8_t raw[kFrameHeaderBytes];
    FrameHeader header;
    if (!ReadExact(fd, raw, sizeof(raw)) || !DecodeHeader(raw, &header)) break;
    uint32_t limit = header.type == kData ? kMaxDataPayload : kMaxControlPayload;
    if (header.length > limit) {
      SendFrame(fd, kError, header.request_id, ErrorJson("frame too large"));
      break;
    }
    buffer.resize(header.length);
    if (header.length > 0 && !ReadExact(fd, buffer.data(), header.length)) break;
    std::string error;
    switch (header.type) {
      case kPing:
        SendFrame(fd, kPong, header.request_id, "{}");
        break;
      case kStats:
        SendFrame(fd, kAck, header.request_id, "{\"metrics\":" + QuoteJson(RenderMetrics()) + "}");
        break;
      case kBegin: {
        Json request;
        std::string text(buffer.begin(), buffer.end());
        txn = std::make_unique<Transaction>();
        if (!Json::Parse(text, &request, &error) || !store_.Begin(request, header.request_id, txn.get(), &error)) {
          txn.reset();
          SendFrame(fd, kError, header.request_id, ErrorJson(error));
          break;
        }
        counters.active_transfers.fetch_add(1);
        SendFrame(fd, kAck, header.request_id, "{}");
        break;
      }
      case kData:
        if (!txn || txn->request_id != header.request_id) {
          SendFrame(fd, kError, header.request_id, ErrorJson("DATA without BEGIN"));
          break;
        }
        if (!store_.Append(txn.get(), buffer.data(), buffer.size(), &error)) {
          SendFrame(fd, kError, header.request_id, ErrorJson(error));
          counters.active_transfers.fetch_sub(1);
          txn.reset();
        }
        break;
      case kEnd: {
        if (!txn || txn->request_id != header.request_id) {
          SendFrame(fd, kError, header.request_id, ErrorJson("END without BEGIN"));
          break;
        }
        Json request;
        std::string expected;
        std::string text(buffer.begin(), buffer.end());
        CommitResult result;
        bool ok = Json::Parse(text, &request, &error) && request.GetString("sha256", &expected) &&
                  store_.Commit(txn.get(), expected, &result, &error);
        counters.active_transfers.fetch_sub(1);
        if (ok) {
          counters.bytes_written.fetch_add(result.bytes);
          counters.checkpoints_written.fetch_add(1);
          counters.last_write_ms.store(result.elapsed_ms);
          SendFrame(fd, kAck, header.request_id,
                    "{\"path\":" + QuoteJson(result.path) + ",\"bytes\":" + std::to_string(result.bytes) +
                        ",\"sha256\":\"" + result.sha256 + "\"}");
        } else {
          counters.write_errors.fetch_add(1);
          if (error.empty()) error = "END requires sha256";
          SendFrame(fd, kError, header.request_id, ErrorJson(error));
        }
        txn.reset();
        break;
      }
      case kAbort:
        if (txn) counters.active_transfers.fetch_sub(1);
        txn.reset();
        SendFrame(fd, kAck, header.request_id, "{}");
        break;
      default:
        SendFrame(fd, kError, header.request_id, ErrorJson("unknown frame type"));
        break;
    }
  }
  if (txn) counters.active_transfers.fetch_sub(1);
  ::close(fd);
}

}  // namespace ckptd
