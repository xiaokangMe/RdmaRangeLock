#pragma once
#include <cstddef>
#include <random>
#include <set>
#include <vector>
#include "workload/workload.h"
namespace rrl::workload_detail {
class OfficialYcsbEKeyChooser {
public:
    explicit OfficialYcsbEKeyChooser(const WorkloadConfig& config);
    // Zipf draws use a fixed modulus. Once its entire domain is committed,
    // later publications cannot change the draw or cause a rejection.
    bool fixed_domain(idx_key_t prefix) const { return theta_!=0.0 && prefix>=zipf_modulus_; }
    idx_key_t next(std::mt19937_64& random, idx_key_t acknowledged_max,
                   idx_key_t contiguous_key_count,
                   const std::set<idx_key_t>& committed_out_of_order);
private:
    double theta_{0.99}, zetan_{0}, eta_{0}, alpha_{0}, zeta2theta_{0};
    // Fixed scrambled-zipfian modulus: YCSB fixes the generator keyspace for the
    // whole run so the hot keys never move (CoreWorkload comment on expectednewkeys).
    idx_key_t zipf_modulus_{0};
};
void generate_official_ycsb_e(
    TransactionTrace& transaction, const WorkloadConfig& config,
    std::mt19937_64& random, OfficialYcsbEKeyChooser& key_chooser,
    idx_key_t next_insert_key, idx_key_t acknowledged_max,
    const std::vector<idx_key_t>& initial_physical_keys,
    const std::set<idx_key_t>& inserted_physical_keys,
    const std::set<idx_key_t>& committed_logical_keys,
    std::size_t transaction_number, std::size_t& max_key, bool count_scan=false);
}  // namespace rrl::workload_detail
