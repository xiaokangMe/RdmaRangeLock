#pragma once

#include <cstddef>
#include "workload/insert_placement.h"
#include <chrono>
#include <memory>
#include <cstdint>
#include <string>
#include <vector>

#include "common/types.h"

namespace rrl {

// Append new kinds: preserve values used by existing workload configurations.
// YcsbE follows the official YCSB-E operation and key semantics.
// YcsbESkew is a separate historical stress profile.

enum class WorkloadKind : std::uint8_t { YcsbA, YcsbB, YcsbE, TpccPayment, TpccNewOrder, YcsbESkew };
constexpr bool is_ycsb_e(WorkloadKind kind) {
    return kind == WorkloadKind::YcsbE || kind == WorkloadKind::YcsbESkew;
}
enum class OperationKind : std::uint8_t { Read, Update, Insert, Delete, RangeRead };

struct WorkloadConfig {
    WorkloadKind kind{WorkloadKind::YcsbA};
    // Set by WorkloadTrace::generate. Manual from_transactions fixtures retain
    // their caller-supplied key encoding unless they inherit a generated trace.
    bool official_ycsb_e_keys{false};
    size_t key_count{10000};
    size_t transaction_count{10000};
    // Deneva REQ_PER_QUERY: requests, independent of scan length/TPC-C steps.
    size_t operations_per_transaction{10};
    // Disable only for repeated-key regression workloads / historical traces.
    bool ycsb_unique_keys{true};
    // Enables Deneva duplicate inserts for the separate YCSB-E-skew trace.
    bool deneva_ycsb_insert{false};
    // Official YCSB-E maxscanlength defaults to 100.
    size_t range_length{100};
    size_t threads{1};
    // When non-zero the run_* drivers keep executing transactions until the
    // wall-clock deadline instead of exhausting the generated trace, so the
    // measurement window is a duration rather than a transaction count.
    size_t duration_seconds{0};
    size_t hierarchy_bucket_width{64};
    bool hierarchy_diagnostics{false};
    size_t tpcc_items_per_order{5};
    double zipf_theta{0.99};
    // Official CoreWorkload proportions; YCSB-E uses 0/0/0.95/0.05.
    double read_proportion{0.0}, update_proportion{0.0};
    double scan_proportion{0.95}, insert_proportion{0.05};
    // Insert placement policy; every executor consumes the same request stream,
    // so this is the only switch that decides where a new record goes.
    InsertPlacement insert_placement{InsertPlacement::HashedSequence};
    // auto uses scrambled Zipf for official E; E-skew defaults to hotspot.
    std::string request_distribution{"auto"};
    double hotspot_data_fraction{0.2};
    double hotspot_opn_fraction{0.8};
    uint64_t seed{7};
};

constexpr idx_key_t kDenevaKeyScale = 10000;
inline bool deneva_insert_trace(const WorkloadConfig& c) {
    return c.kind == WorkloadKind::YcsbESkew && c.deneva_ycsb_insert;
}
inline idx_key_t workload_key_scale(const WorkloadConfig& c) {
    return deneva_insert_trace(c) ? kDenevaKeyScale : 1;
}
constexpr bool official_ycsb_e(WorkloadKind kind) {
    return kind == WorkloadKind::YcsbE;
}
inline bool official_ycsb_e(const WorkloadConfig& config) {
    return official_ycsb_e(config.kind) && config.official_ycsb_e_keys;
}
constexpr size_t workload_operations_per_transaction(const WorkloadConfig& config) {
    return official_ycsb_e(config.kind) ? 1 : config.operations_per_transaction;
}
inline idx_key_t ycsb_hash_key(idx_key_t value) {
    constexpr std::uint64_t offset_basis = 0xcbf29ce484222325ULL;
    constexpr std::uint64_t prime = 1099511628211ULL;
    std::uint64_t hash = offset_basis;
    for (unsigned byte = 0; byte < 8; ++byte) {
        hash ^= value & 0xffULL;
        hash *= prime;
        value >>= 8;
    }
    return (hash & (1ULL << 63)) ? (0ULL - hash) : hash;
}
// Convert the hash used in "user" + decimal-key names into its exact
// lexicographic rank. The B+ tree stores unsigned integers, while YCSB scans
// string keys in lexical order.
namespace workload_detail {
// Count decimal strings preceding a user key in the domain [0, 2^63).
// For a d-digit sibling prefix, suffixes shorter than 19-d all fit.
// Only the final level needs clipping against the exclusive upper bound.
inline idx_key_t decimal_key_rank(idx_key_t hashed) {
    if (!hashed) return 0;
    constexpr idx_key_t end = idx_key_t{1} << 63;
    const auto text = std::to_string(hashed);
    idx_key_t scale = 1000000000000000000ULL;
    idx_key_t order = text.size(); // zero plus all proper nonempty prefixes
    idx_key_t prefix = 0;
    for (std::size_t i = 0; i < text.size(); ++i, scale /= 10) {
        const idx_key_t first = prefix * 10 + (i == 0);
        prefix = prefix * 10 + (text[i] - '0');
        order += (prefix - first) * ((scale - 1) / 9);
        const auto lower = first * scale;
        const auto upper = prefix * scale;
        if (lower < end) order += (upper < end ? upper : end) - lower;
    }
    return order;
}
} // namespace workload_detail

inline idx_key_t ycsb_string_order_key(idx_key_t logical_key) {
    return workload_detail::decimal_key_rank(ycsb_hash_key(logical_key));
}
inline idx_key_t workload_seed_key(const WorkloadConfig& c, std::size_t rank) {
    if (official_ycsb_e(c)) return ycsb_string_order_key(rank);
    return rank * workload_key_scale(c);
}
inline std::size_t workload_bucket_width(const WorkloadConfig& c) {
    return c.hierarchy_bucket_width * workload_key_scale(c);
}

struct Operation { OperationKind kind{OperationKind::Read}; idx_key_t key{0}; idx_key_t end_key{0}; uint64_t value{0}; };
struct TransactionTrace { txnid_t txn_id{0}; std::vector<Operation> operations;
    // Single-operation stream only. Zero selects explicit key bounds.
    std::size_t scan_count{0};
    idx_key_t insert_anchor{0}; // pre-reservation physical key for streaming inserts
};

class WorkloadTrace {
public:
    // YCSB-E generation follows the official scan/insert profile.
    static WorkloadTrace generate(const WorkloadConfig&);
    static WorkloadTrace from_transactions(const WorkloadConfig&, std::vector<TransactionTrace>);
    const std::vector<TransactionTrace>& transactions() const { return transactions_; }
    size_t max_key() const { return max_key_; }
    const WorkloadConfig& config() const { return config_; }
    static const char* key_distribution(const WorkloadConfig&);
    static WorkloadKind parse_kind(const std::string&);
    static const char* name(WorkloadKind);
private:
    WorkloadConfig config_{};
    std::vector<TransactionTrace> transactions_;
    size_t max_key_{0};
};

// Runtime official YCSB-E source. Insert key allocation advances only after
// the caller reports that the transaction committed.
class OfficialYcsbEStream {
public:
    explicit OfficialYcsbEStream(const WorkloadConfig&, std::size_t worker_count, bool count_scan=false, bool spin_keys=false);
    ~OfficialYcsbEStream();
    OfficialYcsbEStream(OfficialYcsbEStream&&) noexcept;
    OfficialYcsbEStream& operator=(OfficialYcsbEStream&&) noexcept;
    OfficialYcsbEStream(const OfficialYcsbEStream&) = delete;
    OfficialYcsbEStream& operator=(const OfficialYcsbEStream&) = delete;
    bool next(std::size_t worker, TransactionTrace&, std::chrono::steady_clock::time_point deadline);
    void complete(std::size_t worker, const TransactionTrace&, bool committed);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace rrl
