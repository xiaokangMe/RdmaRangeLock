#pragma once

#include <cstddef>
#include <cstdint>
#include <unordered_map>

#include "storage/index/btree.h"
#include "concurrency_control/lock_manager/lock_manager.h"
#include "storage/index_seed.h"
#include "txn/policy_workload.h"
#include "txn/window_metrics.h"
#include "workload/workload.h"

namespace rrl {

struct RunStats {
    uint64_t transactions{0}, committed{0}, aborted{0}, operations{0};
    // Terminal counts are window-only, never accumulated across retries.
    WindowMetrics window{};
    uint64_t validation_aborts{},lock_grants{};
    uint64_t late_commits{0}, late_aborts{0};
    uint64_t reads{0}, updates{0}, inserts{0}, deletes{0};
    uint64_t range_reads{0}, rows_found{0}, rows_scanned{0}, rows_rechecked{0};
    uint64_t observe_calls{0}, scan_calls{0}, tree_access_ns{0}, insert_ns{0};
    uint64_t lock_acquires{0}, lock_conflicts{0}, lock_capacity_aborts{0}, lock_gate_aborts{0};
    uint64_t checksum{0}, elapsed_ns{0}, rdma_timeouts{0}, rdma_completion_errors{0}, rdma_operations{0};
    uint64_t lock_errors{0}, index_errors{0}, lock_release_failures{0}, failed_transactions{0};
    PolicyStats policy{};
    bool failed() const { return lock_errors || index_errors || lock_release_failures; }
    double throughput() const;
    double attempt_throughput() const;
};

RunStats run_workload(BTreeIndex&, const WorkloadTrace&, size_t threads = 1);
RunStats run_record_2pl(BTreeIndex&, LockManager&, const WorkloadTrace&, size_t threads = 1);
RunStats run_gap_lock(BTreeIndex&, LockManager&, const WorkloadTrace&, size_t threads = 1);
RunStats run_next_key_lock(BTreeIndex&, IRangeLockManager&, const WorkloadTrace&, size_t threads = 1);
RunStats run_hierarchical_lock(BTreeIndex&, IRangeLockManager&, const WorkloadTrace&, size_t threads = 1);

}  // namespace rrl
