// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#include "beacon.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>
#include <utility>

namespace heron {

BeaconReader::BeaconReader(std::string path) : path_(std::move(path)) {}

BeaconReader::~BeaconReader() { Unmap(); }

bool BeaconReader::Map() {
  if (map_ != nullptr) {
    return true;
  }
  const int fd = ::open(path_.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return false;
  }
  struct stat st;
  if (::fstat(fd, &st) != 0 || st.st_size < static_cast<off_t>(kBeaconFileSize)) {
    ::close(fd);
    return false;
  }
  void* map = ::mmap(nullptr, kBeaconFileSize, PROT_READ, MAP_SHARED, fd, 0);
  if (map == MAP_FAILED) {
    ::close(fd);
    return false;
  }
  fd_ = fd;
  map_ = map;
  return true;
}

void BeaconReader::Unmap() {
  if (map_ != nullptr) {
    ::munmap(map_, kBeaconFileSize);
    map_ = nullptr;
  }
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

BeaconSample BeaconReader::Read() {
  BeaconSample sample;
  if (!Map()) {
    return sample;
  }
  unsigned char copy[kBeaconFileSize];
  std::memcpy(copy, map_, kBeaconFileSize);
  if (!DecodeBeacon(copy, sizeof(copy), &sample)) {
    // A new stage process recreates the file; map it again on the next poll.
    Unmap();
  }
  return sample;
}

void EncodeBeacon(const BeaconRecord& record, unsigned char* out, std::size_t size) {
  std::memset(out, 0, size);
  std::memcpy(out, &record, sizeof(record) < size ? sizeof(record) : size);
}

bool DecodeBeacon(const unsigned char* data, std::size_t size, BeaconSample* sample) {
  if (size < sizeof(BeaconRecord)) {
    return false;
  }
  BeaconRecord record;
  std::memcpy(&record, data, sizeof(record));
  if (std::memcmp(record.magic, "HBCN", 4) != 0 || record.version != kBeaconVersion) {
    return false;
  }
  sample->present = true;
  sample->stage = record.stage;
  sample->pid = record.pid;
  sample->step = record.step;
  sample->heartbeat_ns = record.heartbeat_ns;
  sample->progress_ns = record.progress_ns;
  return true;
}

}  // namespace heron
