#pragma once
#include "concurrency_control/lock_manager/wait_policy.h"
#include "common/latency_histogram.h"
#include <functional>
namespace rrl {
class LocalNativePolicyState;
class OfficialYcsbEStream;
enum class PolicyProtocol { Record, Gap, NextKey, Hierarchy, Predicate, None, ExactRange, PriorKey, Precision, Griffin, LometKrl, GraefeModes, LeafRange, AriesKvl };
struct PolicyRunConfig {
    std::string griffin_paper;
    bool bw_rescan=false,griffin_ppl=false;
    unsigned griffin_pause_ms=0;
    // Local record-only backend; auto keeps generic for unsupported geometry.
    std::string retry_backoff{"adaptive"};
    std::string record_lock_table{"auto"};
    std::string precision_lock_table{"auto"};
    bool precision_latency{true},precision_statistics{true};
    std::string exact_lock_table{"auto"};
    bool exact_latency{true},exact_statistics{true};
    std::string key_lock_table{"auto"};
    // Opt-in flat named-key table for Lomet/Graefe read/update locks.
    bool named_fast_locks{false};
    bool stream_key_slots{true};
    bool stream_batch{true}, stream_filter{true};
    bool kvl_instant{true}, ppl_legacy_batch{false};
    bool key_latency{true},key_statistics{true};
    std::string hierarchy_lock_table{"auto"};
    bool hierarchy_latency{true},hierarchy_statistics{true};
    bool hierarchy_implicit_root{false},hierarchy_implicit_root_explicit{false};
    bool hierarchy_padded{false},hierarchy_padded_explicit{false};
    bool record_latency{true};
    bool record_statistics{true};
    WaitPolicy wait_policy{WaitPolicy::NoWait};
    PolicyProtocol protocol{PolicyProtocol::Hierarchy};
    std::uint64_t max_attempts{1000}, wait_timeout_ms{5000};
    std::size_t lock_budget{16384};
    std::size_t rdma_lock_slots_per_shard{0}; // 0 accepts server-advertised geometry
    bool leaf_hierarchy{false},dag_hierarchy{false},separator_hierarchy{false};
    std::size_t hierarchy_index_paths{2},hierarchy_read_path{0};
    // Zero keeps static preplanning. Conversion releases only redundant
    // physical representation after equivalent logical protection exists.
    std::size_t hierarchy_escalation_threshold{0},hierarchy_deescalate_after{0};
    // Deneva-style per-record object metadata. This is an explicit native
    // path for rdma-record-2pl; range protocols keep the range-table fallback.
    bool native_object_locks{false};
    // Explicit source compatibility; default strict keeps transactional locks.
    bool deneva_insert_behavior{false};
    std::string coordinator_host;
    std::string histogram_path;
    std::uint16_t coordinator_port{0};
    // Deneva-style passive transaction table; zero keeps the compatibility path.
    std::uint16_t txn_state_port{0};
    // False runs work directly on OS threads, without scheduler/stacks.
    bool use_coroutines{true};
    std::size_t coroutines{1}, coroutine_stack_bytes{262144}, warmup_seconds{0};
    // Called after all warm-up attempts drain, before measured workers resume.
    std::function<void()> measurement_begin;
    LocalNativePolicyState* shared_local_state{nullptr};
    bool index_preloaded{false};
    // Kimura pilot: one metadata observation, plan/lock, one revalidation,
    // and one data scan. The historical path keeps an additional candidate
    // scan before locking.
    bool kimura_single_cursor{false};
    OfficialYcsbEStream* official_ycsb_e_stream{nullptr};
};
struct PolicyStats {
    std::uint64_t hierarchy_lease_bytes{0},hierarchy_plan_bytes{0},hierarchy_cas_retries{0};
    std::uint64_t hierarchy_lock_bytes{0},hierarchy_state_bytes{0};
    std::uint64_t precision_lock_bytes{0},precision_plan_bytes{0},precision_state_bytes{0},precision_held_bytes{0};
    std::uint64_t retry_backoff_count{0},retry_backoff_ns{0};
    std::uint64_t committed_read_only{0},committed_with_writes{0};
    std::uint64_t exact_plan_bytes{0};
    std::uint64_t record_lock_bytes{0},record_directory_bytes{0},record_state_bytes{0},record_held_bytes{0};
    bool enabled{false};
    std::uint64_t escalation_attempts{0},escalations{0},escalation_failures{0};
    std::uint64_t deescalation_attempts{0},deescalations{0},deescalation_failures{0};
    std::uint64_t warmup_committed{0},warmup_aborted{0},warmup_elapsed_ns{0};
    std::uint64_t coroutine_switches{0},state_rdma_operations{0};
    std::uint64_t deneva_early_inserts{0},deneva_early_unlocks{0},deneva_split_aborts{0},deneva_partial_write_aborts{0};
    std::uint64_t paper_insert_c{},paper_insert_r{},paper_scan_c{},paper_scan_r{};
    std::uint64_t index_pending_aborts{0};
    std::uint64_t active_workers{0},workers_without_commit{0},worker_min_committed{0},worker_max_committed{0};
    std::uint64_t logical_started{0},unfinished{0},logical_failed{0},retries{0},max_retries{0};
    std::uint64_t completed_retries{0},unfinished_retries{0};
    std::uint64_t wound_aborts{0},deadline_aborts{0},retry_exhausted{0};
    LatencySummary successful_attempt,logical_completion,lock_wait,lock_call,release;
};
class BTreeIndex;
class WorkloadTrace;
struct RunStats;
RunStats run_policy_workload(BTreeIndex&,IRangeLockManager&,const WorkloadTrace&,const PolicyRunConfig&);
} // namespace rrl
