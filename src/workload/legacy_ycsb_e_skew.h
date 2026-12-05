#pragma once

#include <cstddef>
#include <functional>
#include <random>

#include "workload/workload.h"

namespace rrl::workload_detail {

void generate_legacy_ycsb_e_skew(
    TransactionTrace& transaction,
    const WorkloadConfig& config,
    std::mt19937_64& random,
    const std::function<idx_key_t(std::mt19937_64&)>& next_key,
    std::size_t transaction_number,
    std::size_t& max_key);

}  // namespace rrl::workload_detail
