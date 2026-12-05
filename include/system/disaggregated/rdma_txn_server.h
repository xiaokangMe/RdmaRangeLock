#pragma once
#include <cstddef>
#include <cstdint>

namespace rrl::system::disaggregated {
int run_rdma_txn_server(std::uint16_t port, std::size_t slots);
}
