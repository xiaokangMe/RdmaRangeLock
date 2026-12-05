#include "system/disaggregated/rolex_server.h"
#include "storage/index/rolex_rdma.h"
#include "txn/shared_dataset.h"
#include "common/config_parse.h"
#include "rdma/rdma_transport.h"
#include <algorithm>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>

namespace rrl::system::disaggregated {
int run_rolex_server(const std::string& config_path, std::uint16_t port_override) {
    std::uint16_t port = 19879;
    rrl::WorkloadConfig workload;
    rrl::RdmaTreeConfig tree;
    rrl::load_shared_dataset_config(config_path, workload, tree, port);
    if (port_override) port = port_override;
    auto seed = rrl::make_shared_seed(rrl::WorkloadTrace::generate(workload));
    rolex::remote::RemoteRolexConfig config;
    config.leaf_capacity = std::max<std::size_t>(4096, (seed.size() + 63) / 64 * 2 + 1024);
    rolex::remote::RemoteRolexMemory memory(config, seed);
    rrl::RdmaListener listener(port);
    if (!listener.valid()) throw std::runtime_error("ROLEX listener failed");
    std::cout << "remote ROLEX server listening port=" << port
              << ",seed_records=" << seed.size() << ",leaf_capacity=" << config.leaf_capacity
              << ",bytes=" << memory.bytes() << ",seed_fingerprint="
              << rolex::remote::seed_fingerprint(seed) << std::endl;
    for (;;) {
        auto connection = std::make_unique<rrl::RdmaConnection>();
        if (!connection->accept_server(listener, memory.data(), memory.bytes())) {
            if (connection->rejected_handshake()) continue;
            throw std::runtime_error("ROLEX accept failed");
        }
        std::thread([connection = std::move(connection)]() mutable {
            connection->wait_for_disconnect();
        }).detach();
    }
}
}
