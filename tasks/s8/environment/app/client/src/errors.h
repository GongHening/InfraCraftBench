// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#pragma once

namespace lattice {

// Maps an LMP status to a positive errno for the C ABI.
int status_errno(int status);

}  // namespace lattice
