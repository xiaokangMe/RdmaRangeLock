#pragma once
#include "txn/workload.h"
namespace rrl {
// Standalone record-only executor; shared trace/index/metrics, specialized locks.
RunStats run_compact_record_workload(BTreeIndex&, const WorkloadTrace&, const PolicyRunConfig&);
RunStats run_compact_precision_workload(BTreeIndex&, const WorkloadTrace&, const PolicyRunConfig&);
RunStats run_compact_exact_workload(BTreeIndex&, const WorkloadTrace&, const PolicyRunConfig&);
RunStats run_compact_key_workload(BTreeIndex&, const WorkloadTrace&, const PolicyRunConfig&);
RunStats run_compact_hierarchy_workload(BTreeIndex&, const WorkloadTrace&, const PolicyRunConfig&);
// Strict leaf 2PL: scans hold real leaf S to commit; point writes hold leaf
// IX/X plus per-key atom X. Leaf identities are hashed into a fixed table.
RunStats run_compact_leaf_workload(BTreeIndex&, const WorkloadTrace&, const PolicyRunConfig&);
}
