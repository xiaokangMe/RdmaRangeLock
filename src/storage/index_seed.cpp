#include "storage/index_seed.h"

#include <unordered_set>

namespace rrl {

bool seed_index(BTreeIndex& index, const WorkloadTrace& trace, SeedValues& seed) {
    if (deneva_insert_trace(trace.config()) || official_ycsb_e(trace.config())) {
        for (size_t k = 0; k < trace.config().key_count; ++k) {
            const auto encoded = workload_seed_key(trace.config(), k);
            auto [it, added] = seed.emplace(encoded, k);
            (void)added;
            if (index.insert(encoded, &it->second) != RCOK) return false;
        }
        return true;
    }
    std::unordered_set<idx_key_t> insert_keys;
    for (const auto& txn : trace.transactions())
        for (const auto& op : txn.operations)
            if (op.kind == OperationKind::Insert) insert_keys.insert(op.key);
    for (size_t k = 0; k < trace.config().key_count; ++k) {
        if (insert_keys.find(k) != insert_keys.end()) continue;
        auto [it, inserted] = seed.emplace(k, k);
        (void)inserted;
        if (index.insert(k, &it->second) != RCOK) return false;
    }
    for (const auto& txn : trace.transactions())
        for (const auto& op : txn.operations) {
            if (op.kind == OperationKind::Insert || op.kind == OperationKind::Delete) continue;
            auto [it, inserted] = seed.emplace(op.key, op.key);
            if (inserted && index.insert(op.key, &it->second) != RCOK) return false;
        }
    return true;
}


}  // namespace rrl
