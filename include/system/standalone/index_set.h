#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "storage/index/btree.h"
#include "concurrency_control/griffin/griffin.h"
#include "storage/index/rolex.h"
#include "storage/index/rolex_rdma.h"
#include "system/standalone/config.h"
#include "txn/shared_dataset.h"

namespace rrl::system::standalone {

class StandaloneIndexSet {
public:
    StandaloneIndexSet(const std::string& name, std::size_t order,
                       const WorkloadConfig& workload, const PolicyRunConfig& policy,
                       const IntegrationOptions& integration,
                       const WorkloadTrace& trace, const std::string& rdma_host,
                       std::uint16_t data_port, std::size_t tree_timeout_ms);

    BTreeIndex& index() { return *index_; }
    BTreeGriffin& griffin() { return griffin_; }
    BTreeRdma& rdma_index() { return remote_index_; }
    rolex::remote::RolexRdmaIndex& remote_rolex_index() { return remote_rolex_index_; }
#ifdef RRL_ENABLE_ROLEX
    rolex::port::RolexIndex& rolex_index() { return rolex_index_; }
#endif

    bool validate(const std::string& name) const;
    std::uint64_t data_rdma_operations(const std::string& name) const;
    std::uint64_t data_read_bytes(const std::string& name) const;
    std::uint64_t data_write_bytes(const std::string& name) const;
    std::uint64_t data_latch_wait_ns(const std::string& name) const;
    void reset_index_diagnostics(const std::string& name);

private:
    std::unique_ptr<BTreeIndex> native_rolex_;
    BTreeSingle v1_;
    BTreeLatch v2_;
    BTreeBlink blink_;
    BTreeGriffin griffin_;
#ifdef RRL_ENABLE_ROLEX
    rolex::port::RolexIndex rolex_index_;
#endif
    BTreeRdma remote_index_;
    rolex::remote::RolexRdmaIndex remote_rolex_index_;
    BTreeIndex* index_{nullptr};
};

}  // namespace rrl::system::standalone
