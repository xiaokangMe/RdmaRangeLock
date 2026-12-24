#include "system/standalone/index_set.h"

#include "txn/shared_dataset.h"
#include "storage/index/rolex_one_sided.h"

#include <algorithm>
#include <stdexcept>

namespace rrl {
std::unique_ptr<BTreeIndex> make_native_rolex(const TreeSeed&, size_t);
}
namespace rrl::system::standalone {

StandaloneIndexSet::StandaloneIndexSet(
    const std::string& name, std::size_t order, const WorkloadConfig& workload,
    const PolicyRunConfig& policy, const IntegrationOptions& integration,
    const WorkloadTrace& trace, const std::string& rdma_host,
    std::uint16_t data_port, std::size_t tree_timeout_ms)
    : griffin_(integration.griffin_queue, integration.griffin_sync_limit)
#ifdef RRL_ENABLE_ROLEX
      , rolex_index_(integration.rolex_epsilon, 64, integration.rolex_hugepages != 0,
                     integration.rolex_segment_keys, integration.rolex_arena_leaves)
#endif
{
    if (name == "v1") {
        if (v1_.init(order) != RCOK) throw std::invalid_argument("v1 init failed");
        index_ = &v1_;
    } else if (name == "griffin") {
        if(policy.griffin_ppl)griffin_.enable_ppl(workload.threads,policy.ppl_legacy_batch);
        if(policy.bw_rescan)griffin_.enable_rescan_baseline();
        if (griffin_.init(order) != RCOK) throw std::invalid_argument("griffin init failed");
        index_ = &griffin_;
    } else if (name == "rolex-upstream") {
#ifdef RRL_ROLEX_UPSTREAM
        native_rolex_ = make_native_rolex(make_shared_seed(trace),integration.rolex_arena_leaves);
        index_ = native_rolex_.get();
#else
        throw std::invalid_argument("configure RRL_ROLEX_UPSTREAM to use rolex-upstream");
#endif
    } else if (name == "rolex") {
#ifdef RRL_ENABLE_ROLEX
        if (rolex_index_.init(order) != RCOK) throw std::invalid_argument("rolex init failed");
        index_ = &rolex_index_;
#else
        throw std::invalid_argument("index rolex requires CMake RRL_ENABLE_ROLEX=ON (GPL-3.0)");
#endif
    } else if (name == "blink") {
        if (blink_.init(order) != RCOK) throw std::invalid_argument("blink init failed");
        index_ = &blink_;
    } else if (name == "rolex-one-sided") {
#ifdef RRL_ROLEX_UPSTREAM
        auto remote=std::make_unique<rolex::onesided::RolexRdmaIndex>();
        auto contexts=std::min(workload.threads*policy.coroutines,workload.transaction_count);
        remote->connect(rdma_host,data_port,contexts,
                        rolex::remote::seed_fingerprint(make_shared_seed(trace)),tree_timeout_ms);
        native_rolex_=std::move(remote);
        index_=native_rolex_.get();
#else
        throw std::invalid_argument("configure RRL_ROLEX_UPSTREAM for rolex-one-sided");
#endif
    } else if (name == "rolex-rdma") {
        const auto seed = make_shared_seed(trace);
        if (!data_port) throw std::invalid_argument("index rolex-rdma requires data_port");
        const auto contexts = std::min(workload.threads * policy.coroutines,
                                       workload.transaction_count);
        if (!remote_rolex_index_.connect(
                rdma_host, data_port, contexts, rolex::remote::seed_fingerprint(seed),
                tree_timeout_ms) ||
            remote_rolex_index_.init(order) != RCOK)
            throw std::runtime_error("remote ROLEX RDMA connect/configuration mismatch");
        index_ = &remote_rolex_index_;
    } else if (name == "rdma") {
        const auto seed = make_shared_seed(trace);
        if (!remote_index_.connect(rdma_host, data_port,
                                   std::min(workload.threads * policy.coroutines,
                                            workload.transaction_count),
                                   tree_seed_fingerprint(seed), tree_timeout_ms) ||
            remote_index_.init(order) != RCOK)
            throw std::runtime_error("shared RDMA data connect/configuration mismatch");
        index_ = &remote_index_;
    } else {
        if (v2_.init(order) != RCOK) throw std::invalid_argument("v2 init failed");
        index_ = &v2_;
    }
}

bool StandaloneIndexSet::validate(const std::string& name) const {
    if (name == "rdma") return remote_index_.healthy() && remote_index_.validate();
#ifdef RRL_ROLEX_UPSTREAM
    if (name == "rolex-one-sided")
        return index_->healthy() && static_cast<rolex::onesided::RolexRdmaIndex*>(index_)->validate();
#endif
    if (name == "rolex-rdma")
        return remote_rolex_index_.healthy() && remote_rolex_index_.validate();
    if (name == "rolex-upstream") {
        auto rows = index_->scan_range(KeyRangeEnt::unbounded());
        return rows.size()==index_->size() &&
            std::adjacent_find(rows.begin(),rows.end(),[](auto a,auto b){return a.key>=b.key;})==rows.end();
    }
    if (name == "v1") return v1_.validate();
    if (name == "blink") return blink_.validate();
    if (name == "griffin") return griffin_.validate();
#ifdef RRL_ENABLE_ROLEX
    if (name == "rolex") return rolex_index_.validate();
#endif
    return v2_.validate();
}

std::uint64_t StandaloneIndexSet::data_rdma_operations(const std::string& name) const {
#ifdef RRL_ROLEX_UPSTREAM
    if (name=="rolex-one-sided") return static_cast<rolex::onesided::RolexRdmaIndex*>(index_)->rdma_operations();
#endif
    return name == "rolex-rdma" ? remote_rolex_index_.rdma_operations()
                                : remote_index_.rdma_operations();
}
std::uint64_t StandaloneIndexSet::data_read_bytes(const std::string& name) const {
#ifdef RRL_ROLEX_UPSTREAM
    if (name=="rolex-one-sided") return static_cast<rolex::onesided::RolexRdmaIndex*>(index_)->read_bytes();
#endif
    return name == "rolex-rdma" ? remote_rolex_index_.read_bytes()
                                : remote_index_.read_bytes();
}
std::uint64_t StandaloneIndexSet::data_write_bytes(const std::string& name) const {
#ifdef RRL_ROLEX_UPSTREAM
    if (name=="rolex-one-sided") return static_cast<rolex::onesided::RolexRdmaIndex*>(index_)->write_bytes();
#endif
    return name == "rolex-rdma" ? remote_rolex_index_.write_bytes()
                                : remote_index_.write_bytes();
}
std::uint64_t StandaloneIndexSet::data_latch_wait_ns(const std::string& name) const {
    return name == "rolex-rdma" ? 0 : remote_index_.latch_wait_ns();
}
void StandaloneIndexSet::reset_index_diagnostics(const std::string& name) {
    if (name == "griffin") griffin_.reset_diagnostics();
#ifdef RRL_ENABLE_ROLEX
    if (name == "rolex") rolex_index_.reset_diagnostics();
#endif
}

}  // namespace rrl::system::standalone
