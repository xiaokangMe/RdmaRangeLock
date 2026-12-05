#pragma once

#include <cstddef>

namespace rrl {
class WorkloadTrace;
struct WorkloadConfig;
struct PolicyRunConfig;

// Adapters for algorithms whose page-level concurrency control owns its own
// B+ tree implementation. The top-level workload runner supplies the same
// generated trace and benchmark configuration used by the other protocols.
int run_aries_kvl_adapter(const WorkloadTrace&, const WorkloadConfig&,
                          const PolicyRunConfig&, std::size_t order);
int run_leaf_range_kvl_adapter(const WorkloadTrace&, const WorkloadConfig&,
                               const PolicyRunConfig&, std::size_t order);
}  // namespace rrl
