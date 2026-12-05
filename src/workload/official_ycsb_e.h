#pragma once
#include <cstddef>
#include <random>
#include <vector>
#include "workload/workload.h"
namespace rrl::workload_detail {
class OfficialYcsbEKeyChooser {
public:
    explicit OfficialYcsbEKeyChooser(const WorkloadConfig& config);
    idx_key_t next(std::mt19937_64& random, idx_key_t acknowledged_max);
private:
    idx_key_t keyspace_size_{0};
    double theta_{0.99}, zetan_{0}, eta_{0}, alpha_{0}, zeta2theta_{0};
};
void generate_official_ycsb_e(
    TransactionTrace& transaction, const WorkloadConfig& config,
    std::mt19937_64& random, OfficialYcsbEKeyChooser& key_chooser,
    idx_key_t& next_insert_key, idx_key_t& acknowledged_max,
    std::vector<idx_key_t>& initial_physical_keys,
    std::vector<idx_key_t>& inserted_physical_keys,
    std::size_t transaction_number, std::size_t& max_key);
}  // namespace rrl::workload_detail
