#include "legacy_ycsb_e_skew.h"

#include <algorithm>
#include <stdexcept>
#include <unordered_set>

namespace rrl::workload_detail {

// Historical skew profile retained for old experiments. It is not YCSB-E.
void generate_legacy_ycsb_e_skew(
    TransactionTrace& transaction,
    const WorkloadConfig& config,
    std::mt19937_64& random,
    const std::function<idx_key_t(std::mt19937_64&)>& next_key,
    size_t transaction_number,
    size_t& max_key) {
    std::bernoulli_distribution insert(.05);
    std::unordered_set<idx_key_t> selected;
    transaction.operations.reserve(config.operations_per_transaction);
    size_t rejected = 0;
    for (size_t operation_number = 0;
         operation_number < config.operations_per_transaction;) {
        const idx_key_t key = next_key(random);
        if (config.ycsb_unique_keys && !selected.insert(key).second) {
            if (++rejected >= 1048576)
                throw std::invalid_argument(
                    "YCSB unique-key sampling exhausted; reduce skew or request count");
            continue;
        }

        Operation operation;
        operation.value = (uint64_t(transaction_number) << 32) | operation_number;
        if (!insert(random)) {
            operation.kind = OperationKind::RangeRead;
            operation.key = key;
            operation.end_key =
                std::min<idx_key_t>(config.key_count, key + config.range_length);
            max_key = std::max(max_key, static_cast<size_t>(operation.end_key));
        } else {
            operation.kind = OperationKind::Insert;
            operation.key = config.ycsb_unique_keys
                ? key
                : (config.key_count == 0 ? 0 : std::min<idx_key_t>(
                    config.key_count - 1,
                    key + std::max<size_t>(1, config.range_length / 2) +
                        (operation_number % std::max<size_t>(1, config.range_length))));
        }

        if (deneva_insert_trace(config)) {
            operation.key *= kDenevaKeyScale;
            if (operation.kind == OperationKind::Insert)
                operation.key += random() % kDenevaKeyScale;
            else
                operation.end_key *= kDenevaKeyScale;
            max_key = std::max(max_key, static_cast<size_t>(operation.end_key));
        }

        max_key = std::max(max_key, static_cast<size_t>(operation.key));
        transaction.operations.push_back(operation);
        ++operation_number;
    }
}

}  // namespace rrl::workload_detail
