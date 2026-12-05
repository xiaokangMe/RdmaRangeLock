#include "system/disaggregated/rdma_txn_server.h"
#include "concurrency_control/lock_manager/native_policy.h"

namespace rrl::system::disaggregated {
int run_rdma_txn_server(std::uint16_t port, std::size_t slots) {
    return rrl::run_native_txn_server(port, slots);
}
}
