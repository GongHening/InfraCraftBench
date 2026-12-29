// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace tw {
namespace rs {

constexpr int kData = 6;
constexpr int kParity = 3;
constexpr int kTotal = kData + kParity;

// Coefficient of data column `col` in parity row `row`.
uint8_t coefficient(int row, int col);

// Stored data positions may end in a short last chunk. Parity has the first chunk's length.
void encode(const std::vector<std::string>& data, std::vector<std::string>* parity);

// frags holds kTotal entries of equal length where present[i] is true. Missing entries
// are rebuilt in place. Returns false when fewer than kData fragments are present.
bool reconstruct(std::vector<std::string>* frags, const std::vector<bool>& present, std::string* error);

}  // namespace rs
}  // namespace tw
