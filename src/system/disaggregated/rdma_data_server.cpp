#include "system/disaggregated/rdma_data_server.h"
#include "txn/shared_dataset.h"
#include "common/config_parse.h"
#include "rdma/rdma_transport.h"
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>

namespace rrl::system::disaggregated {
int run_rdma_data_server(const std::string& config_path, std::uint16_t port_override) {
    std::uint16_t port = 19878;
    rrl::WorkloadConfig workload;
    rrl::RdmaTreeConfig tree;
    rrl::load_shared_dataset_config(config_path, workload, tree, port);
    if (port_override) port = port_override;
    auto seed = rrl::make_shared_seed(rrl::WorkloadTrace::generate(workload));
    rrl::RdmaTreeMemory memory(tree, seed);
    rrl::RdmaListener listener(port);
    if (!listener.valid()) throw std::runtime_error("data listener failed");
    std::cout << "RDMA shared data server listening on port " << port
              << ",seed_records=" << seed.size() << ",bytes=" << memory.bytes()
              << ",seed_fingerprint=" << rrl::tree_seed_fingerprint(seed) << std::endl;
    for (;;) {
        auto connection = std::make_unique<rrl::RdmaConnection>();
        if (!connection->accept_server(listener, memory.data(), memory.bytes())) {
            if (connection->rejected_handshake()) continue;
            throw std::runtime_error("data server accept failed");
        }
        std::thread([connection = std::move(connection)]() mutable {
            connection->wait_for_disconnect();
        }).detach();
    }
}
}
