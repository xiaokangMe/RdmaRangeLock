#pragma once

#include <cstdint>
#include <unordered_map>

#include "storage/index/btree.h"
#include "workload/workload.h"

namespace rrl {

using SeedValues = std::unordered_map<idx_key_t, std::uint64_t>;

bool seed_index(BTreeIndex&, const WorkloadTrace&, SeedValues&);

}  // namespace rrl
