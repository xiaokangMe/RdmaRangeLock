#pragma once
#include <cstdint>
#include <string>

namespace rrl::system::disaggregated {
int run_rdma_data_server(const std::string& config_path, std::uint16_t port_override);
}
