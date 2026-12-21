#pragma once

#include <cstddef>
#include <string>

namespace rrl {
class BTreeIndex;
class WorkloadTrace;
class OfficialYcsbEStream;
struct WorkloadConfig;
struct PolicyRunConfig;

int run_aries_kvl_adapter(BTreeIndex&, const std::string& index_name,
                          const WorkloadTrace&, const WorkloadConfig&,
                          const PolicyRunConfig&, std::size_t order, OfficialYcsbEStream* stream);
int run_leaf_range_kvl_adapter(const WorkloadTrace&, const WorkloadConfig&,
                               const PolicyRunConfig&, std::size_t order,
                               bool double_range, OfficialYcsbEStream* stream, bool middle = false, bool spin_keys = false, bool adaptive = false, bool latch_only = false, bool gap = false);
}  // namespace rrl
