// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Reed-Solomon prototype for ec-migrate. Systematic: fragments 0..5 are the data,
// 6..8 are parity rows evaluated as powers of (column + 1).
#include "rs.h"

#include <utility>

#include "gf256.h"

namespace tw {
namespace rs {

uint8_t coefficient(int row, int col) {
  uint8_t x = static_cast<uint8_t>(col + 1);
  uint8_t r = 1;
  for (int k = 0; k < row; ++k) r = gf::mul(r, x);
  return r;
}

void encode(const std::vector<std::string>& data, std::vector<std::string>* parity) {
  size_t len = data.empty() ? 0 : data[0].size();
  parity->assign(kParity, std::string(len, '\0'));
  for (int row = 0; row < kParity; ++row) {
    uint8_t* dst = reinterpret_cast<uint8_t*>(&(*parity)[row][0]);
    for (int col = 0; col < kData && col < static_cast<int>(data.size()); ++col) {
      if (len == 0) break;
      gf::mul_add(coefficient(row, col), reinterpret_cast<const uint8_t*>(data[col].data()), dst, len);
    }
  }
}

namespace {

using Matrix = std::vector<std::vector<uint8_t>>;

bool invert(Matrix m, Matrix* out) {
  const size_t n = m.size();
  Matrix id(n, std::vector<uint8_t>(n, 0));
  for (size_t i = 0; i < n; ++i) id[i][i] = 1;
  for (size_t col = 0; col < n; ++col) {
    size_t pivot = col;
    while (pivot < n && m[pivot][col] == 0) ++pivot;
    if (pivot == n) return false;
    std::swap(m[pivot], m[col]);
    std::swap(id[pivot], id[col]);
    uint8_t scale = gf::inv(m[col][col]);
    for (size_t j = 0; j < n; ++j) {
      m[col][j] = gf::mul(m[col][j], scale);
      id[col][j] = gf::mul(id[col][j], scale);
    }
    for (size_t r = 0; r < n; ++r) {
      if (r == col || m[r][col] == 0) continue;
      uint8_t f = m[r][col];
      for (size_t j = 0; j < n; ++j) {
        m[r][j] ^= gf::mul(f, m[col][j]);
        id[r][j] ^= gf::mul(f, id[col][j]);
      }
    }
  }
  *out = id;
  return true;
}

}  // namespace

bool reconstruct(std::vector<std::string>* frags, const std::vector<bool>& present, std::string* error) {
  std::vector<int> rows;
  size_t len = 0;
  for (int i = 0; i < kTotal && static_cast<int>(rows.size()) < kData; ++i) {
    if (present[i]) {
      rows.push_back(i);
      len = (*frags)[i].size();
    }
  }
  if (static_cast<int>(rows.size()) < kData) {
    *error = "fewer than six fragments available";
    return false;
  }
  Matrix a(kData, std::vector<uint8_t>(kData, 0));
  for (int r = 0; r < kData; ++r) {
    int idx = rows[r];
    for (int c = 0; c < kData; ++c) a[r][c] = idx < kData ? (idx == c ? 1 : 0) : coefficient(idx - kData, c);
  }
  Matrix ainv;
  if (!invert(a, &ainv)) {
    *error = "decoding matrix is singular";
    return false;
  }
  std::vector<std::string> data(kData, std::string(len, '\0'));
  for (int c = 0; c < kData; ++c) {
    if (present[c]) {
      data[c] = (*frags)[c];
      continue;
    }
    uint8_t* dst = reinterpret_cast<uint8_t*>(&data[c][0]);
    for (int r = 0; r < kData && len > 0; ++r) {
      gf::mul_add(ainv[c][r], reinterpret_cast<const uint8_t*>((*frags)[rows[r]].data()), dst, len);
    }
  }
  std::vector<std::string> parity;
  encode(data, &parity);
  for (int i = 0; i < kTotal; ++i) {
    if (!present[i]) (*frags)[i] = i < kData ? data[i] : parity[i - kData];
  }
  return true;
}

}  // namespace rs
}  // namespace tw
