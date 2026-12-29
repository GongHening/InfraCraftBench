// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Juniper checkpoint transport v0. Local POSIX shared memory -> TCP -> disk + BlobStore.
// This service acknowledges durable files. Directory existence was historically
// treated as a checkpoint commit by the controller; there is no transaction here.
#include <arpa/inet.h>
#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fcntl.h>
#include <iostream>
#include <netdb.h>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <thread>
#include <unistd.h>
#include <vector>
#include <curl/curl.h>

namespace fs = std::filesystem;
struct FD {
    int value;
    explicit FD(int v = -1): value(v) { if (v < 0) throw std::runtime_error("open/socket failed"); }
    ~FD() { close(value); }
    FD(const FD&) = delete;
    FD& operator=(const FD&) = delete;
};
std::string env(const char* name, const char* fallback) {
    const char* value = std::getenv(name); return value ? value : fallback;
}
void exact_read(int fd, void* p, size_t n) {
    auto* bytes = static_cast<char*>(p);
    while (n) { ssize_t count = read(fd, bytes, n); if (count < 0 && errno == EINTR) continue;
        if (count <= 0) throw std::runtime_error("short read"); bytes += count; n -= size_t(count); }
}
void exact_write(int fd, const void* p, size_t n) {
    auto* bytes = static_cast<const char*>(p);
    while (n) { ssize_t count = write(fd, bytes, n); if (count < 0 && errno == EINTR) continue;
        if (count <= 0) throw std::runtime_error("short write"); bytes += count; n -= size_t(count); }
}
uint64_t little(const uint8_t* p, size_t n) {
    uint64_t value = 0; for (size_t i = 0; i < n; ++i) value |= uint64_t(p[i]) << (8 * i); return value;
}
void reply(int fd, uint32_t code) {
    uint8_t result[4]; for (int i = 0; i < 4; ++i) result[i] = uint8_t(code >> (8 * i)); exact_write(fd, result, 4);
}
struct Request { uint8_t raw[20]; std::string key; uint64_t bytes; uint16_t operation; };
Request request(int fd) {
    Request r{}; exact_read(fd, r.raw, 20);
    if (memcmp(r.raw, "S3IO", 4) || little(r.raw + 4, 2) != 1) throw std::runtime_error("wire version");
    r.operation = little(r.raw + 6, 2); uint32_t length = little(r.raw + 8, 4); r.bytes = little(r.raw + 12, 8);
    if (!length || length > 4096 || r.bytes > (uint64_t(8) << 30) || r.operation != 1) throw std::runtime_error("wire bounds");
    r.key.resize(length); exact_read(fd, r.key.data(), length);
    fs::path path(r.key);
    if (path.is_absolute() || r.key.find('\0') != std::string::npos) throw std::runtime_error("key");
    for (const auto& part: path) if (part == "." || part == ".." || part.empty()) throw std::runtime_error("key traversal");
    return r;
}
int connect_tcp(const std::string& endpoint) {
    size_t colon = endpoint.rfind(':'); if (colon == std::string::npos) throw std::runtime_error("endpoint");
    addrinfo hints{}, *found = nullptr; hints.ai_socktype = SOCK_STREAM; hints.ai_family = AF_INET;
    if (getaddrinfo(endpoint.substr(0, colon).c_str(), endpoint.substr(colon + 1).c_str(), &hints, &found)) throw std::runtime_error("resolve");
    int result = -1;
    for (auto* entry = found; entry; entry = entry->ai_next) {
        int fd = socket(entry->ai_family, SOCK_STREAM, 0);
        if (fd >= 0 && connect(fd, entry->ai_addr, entry->ai_addrlen) == 0) { result = fd; break; }
        if (fd >= 0) close(fd);
    }
    freeaddrinfo(found); if (result < 0) throw std::runtime_error("connect"); return result;
}
void blob_put(const fs::path& source, const std::string& key, uint64_t size) {
    std::string endpoint = env("IDD_BLOBSTORE_URL", "");
    if (endpoint.empty()) throw std::runtime_error("BlobStore endpoint missing");
    CURL* handle = curl_easy_init(); if (!handle) throw std::runtime_error("curl init");
    FILE* stream = fopen(source.c_str(), "rb"); if (!stream) { curl_easy_cleanup(handle); throw std::runtime_error("blob source"); }
    std::string url = endpoint + "/objects/" + key;
    std::string authorization = "Authorization: Bearer " + env("IDD_BLOBSTORE_TOKEN", "");
    curl_slist* headers = curl_slist_append(nullptr, authorization.c_str());
    headers = curl_slist_append(headers, "Expect:");
    curl_easy_setopt(handle, CURLOPT_URL, url.c_str()); curl_easy_setopt(handle, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(handle, CURLOPT_UPLOAD, 1L); curl_easy_setopt(handle, CURLOPT_READDATA, stream);
    curl_easy_setopt(handle, CURLOPT_INFILESIZE_LARGE, curl_off_t(size));
    curl_easy_setopt(handle, CURLOPT_CONNECTTIMEOUT, 10L); curl_easy_setopt(handle, CURLOPT_TIMEOUT, 180L);
    curl_easy_setopt(handle, CURLOPT_NOSIGNAL, 1L);
    CURLcode result = curl_easy_perform(handle); long status = 0; curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &status);
    fclose(stream); curl_slist_free_all(headers); curl_easy_cleanup(handle);
    if (result != CURLE_OK || status < 200 || status >= 300) throw std::runtime_error("BlobStore PUT failed");
}
void serve_file(int connection) {
    auto r = request(connection);
    fs::path root = env("IDD_CKPT_ROOT", "/shared/ckpt"), target = root / r.key;
    fs::create_directories(target.parent_path());
    // Legacy in-place writes are intentionally visible before the final fsync.
    FD output(open(target.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600));
    std::vector<char> buffer(1024 * 1024);
    for (uint64_t offset = 0; offset < r.bytes;) {
        size_t amount = std::min<uint64_t>(buffer.size(), r.bytes - offset);
        exact_read(connection, buffer.data(), amount); exact_write(output.value, buffer.data(), amount); offset += amount;
    }
    if (fsync(output.value)) throw std::runtime_error("file fsync");
    FD directory(open(target.parent_path().c_str(), O_DIRECTORY | O_RDONLY));
    if (fsync(directory.value)) throw std::runtime_error("directory fsync");
    blob_put(target, r.key, r.bytes);
    reply(connection, 0);
}
void agent_file(int connection) {
    char marker = 0; char ancillary[CMSG_SPACE(sizeof(int))]{};
    iovec data{&marker, 1}; msghdr message{};
    message.msg_iov = &data; message.msg_iovlen = 1; message.msg_control = ancillary; message.msg_controllen = sizeof(ancillary);
    if (recvmsg(connection, &message, MSG_CMSG_CLOEXEC) != 1 || marker != 'F' || (message.msg_flags & MSG_CTRUNC)) throw std::runtime_error("fd marker");
    auto* control = CMSG_FIRSTHDR(&message);
    if (!control || control->cmsg_level != SOL_SOCKET || control->cmsg_type != SCM_RIGHTS || control->cmsg_len != CMSG_LEN(sizeof(int))) throw std::runtime_error("fd missing");
    int passed; memcpy(&passed, CMSG_DATA(control), sizeof(passed)); FD input(passed);
    auto r = request(connection); struct stat info{};
    if (fstat(input.value, &info) || uint64_t(info.st_size) != r.bytes) throw std::runtime_error("shared buffer size");
    FD remote(connect_tcp(env("IDTRAIN_IO_ADDRESS", "127.0.0.1:9100")));
    exact_write(remote.value, r.raw, 20); exact_write(remote.value, r.key.data(), r.key.size());
    // Map bounded windows. The sender retains ownership until the ACK; this
    // avoids a second whole-state copy inside the C++ forwarding process.
    const size_t window = 4 * 1024 * 1024;
    for (uint64_t offset = 0; offset < r.bytes;) {
        size_t amount = std::min<uint64_t>(window, r.bytes - offset);
        void* mapped = mmap(nullptr, amount, PROT_READ, MAP_SHARED, input.value, off_t(offset));
        if (mapped == MAP_FAILED) throw std::runtime_error("shared memory mmap");
        try { exact_write(remote.value, mapped, amount); } catch (...) { munmap(mapped, amount); throw; }
        munmap(mapped, amount); offset += amount;
    }
    uint8_t result[4]; exact_read(remote.value, result, 4); exact_write(connection, result, 4);
}
int main(int argc, char** argv) {
    try {
        signal(SIGPIPE, SIG_IGN); curl_global_init(CURL_GLOBAL_DEFAULT);
        bool agent = argc == 2 && std::string(argv[1]) == "agent";
        FD listener(socket(agent ? AF_UNIX : AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
        if (agent) {
            std::string path = env("IDTRAIN_IO_SOCKET", "/data/checkpoint-agent.sock");
            if (path.size() >= sizeof(((sockaddr_un*)nullptr)->sun_path)) throw std::runtime_error("socket path");
            sockaddr_un address{}; address.sun_family = AF_UNIX; strcpy(address.sun_path, path.c_str()); unlink(path.c_str());
            if (bind(listener.value, reinterpret_cast<sockaddr*>(&address), sizeof(address))) throw std::runtime_error("bind unix");
        } else {
            int reuse = 1; setsockopt(listener.value, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
            sockaddr_in address{}; address.sin_family = AF_INET; address.sin_addr.s_addr = INADDR_ANY;
            address.sin_port = htons(std::stoi(env("IDTRAIN_IO_PORT", "9100")));
            if (bind(listener.value, reinterpret_cast<sockaddr*>(&address), sizeof(address))) throw std::runtime_error("bind tcp");
        }
        if (listen(listener.value, 64)) throw std::runtime_error("listen");
        for (;;) {
            int connection = accept4(listener.value, nullptr, nullptr, SOCK_CLOEXEC);
            if (connection < 0) { if (errno == EINTR) continue; throw std::runtime_error("accept"); }
            std::thread([connection, agent] {
                FD owned(connection);
                try { if (agent) agent_file(connection); else serve_file(connection); }
                catch (const std::exception& error) { std::cerr << error.what() << '\n'; try { reply(connection, EIO); } catch (...) {} }
            }).detach();
        }
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
