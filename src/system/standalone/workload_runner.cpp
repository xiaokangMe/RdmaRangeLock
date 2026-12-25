#include "system/client_server/verbs_rpc.h"
#include "system/standalone/workload_runner.h"
#include "txn/workload.h"
#include <cstdlib>
#include "concurrency_control/lock_manager/stream_key_locks.h"
#include "system/standalone/kvl_adapter.h"
#include "txn/record_workload.h"
#include "concurrency_control/lock_manager/record_lock_table.h"
#include "concurrency_control/lock_manager/hierarchy_lock_table.h"
#include "system/standalone/index_set.h"
// ROLEX declarations are dependency-free; definitions are linked only when enabled.
#include "concurrency_control/citron/stream.h"
#include "concurrency_control/lock_manager/remote_lock_manager.h"
#include "concurrency_control/lock_manager/object_lock_manager.h"
#include "../../concurrency_control/hierarchy/leaf_hierarchy.h"
#include "../../concurrency_control/hierarchy/dag_hierarchy.h"
#include "common/config_parse.h"
#include "system/standalone/config.h"

#include <algorithm>
#include <cstdint>
#include <chrono>
#include <limits>
#include <memory>
#include <initializer_list>
#include <iostream>
#include <iomanip>
#include <set>
#include <stdexcept>
#include <arpa/inet.h>
#include <string>

using namespace rrl;
using namespace rrl::system::standalone;

static int run(int argc, char** argv) {
    auto options = parse_standalone_options(argc, argv);
    auto& config = options.workload;
    auto& extra = options.integration;
    auto& policy = options.policy;
    auto& measured = options.measured;
    auto& lock_only = options.lock_only;
    auto& order = options.order;
    auto& index_name = options.index_name;
    auto& cc = options.cc;
    auto& rdma_host = options.rdma_host;
    auto& rdma_port = options.rdma_port;
    auto& data_port = options.data_port;
    auto& tree_timeout = options.tree_timeout;

    auto& rdma_connections = options.rdma_connections;
    auto& csv = options.csv;
    auto& bucket_auto = options.bucket_auto;
    auto& hot_schedule = options.hot_schedule;
    auto& scheduled_hot_key = options.scheduled_hot_key;
    auto& scheduled_hot_transactions = options.scheduled_hot_transactions;
    const bool classic_key = cc == "next-key" || cc == "gap-lock" || cc == "prior-key";
    const bool composite_key = cc == "lomet-krl" || cc == "graefe-modes";
    const bool kvl=cc=="aries-kvl";
    const bool key_range_protocol = classic_key || composite_key || kvl;
    // The compact real-leaf executor treats every duplicate Insert as an
    // insertion for split protection, so Deneva appends keep their leaf X.
    const bool compact_leaf_trace=cc=="hierarchical" && policy.leaf_hierarchy &&
        policy.hierarchy_lock_table!="generic" && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port &&
        !policy.dag_hierarchy && !policy.separator_hierarchy && !policy.deneva_insert_behavior &&
        config.threads*policy.coroutines<=HierarchyLockTable::max_contexts;
    if(deneva_insert_trace(config) && ((policy.leaf_hierarchy && !compact_leaf_trace) ||
        policy.dag_hierarchy || policy.separator_hierarchy ||
        policy.native_object_locks || policy.deneva_insert_behavior))
        throw std::invalid_argument("Deneva duplicate Insert supports local record/range/fixed-bucket protocols; physical hierarchy requires explicit legacy-upsert");
    if(deneva_insert_trace(config) && index_name!="v2")
        throw std::invalid_argument("Deneva duplicate Insert currently requires local v2; use explicit legacy-upsert for other backends");
    auto trace = policy.griffin_paper.empty()?WorkloadTrace::generate(config):
        WorkloadTrace::from_transactions(config,std::vector<TransactionTrace>(config.threads,TransactionTrace{0,{Operation{}}}));
    const bool native_count_scan=index_name=="rolex-upstream" || index_name=="rolex-one-sided";
    const char* fraction=std::getenv("RRL_YCSBE_SCAN_1_64");
    const char* scan_semantics=fraction && std::string(fraction)=="1" ? "one-64th-space" :
        native_count_scan ? "start-key-record-count" : "sorted-key-count-limited";
    std::unique_ptr<OfficialYcsbEStream> official_stream;
    const char* spin_setting=std::getenv("RRL_LOCAL_YCSBE_SPIN_KEYS");
    const bool spin_keys=spin_setting && std::string(spin_setting)=="1" &&
        (index_name=="v2" || index_name=="griffin") && !policy.shared_local_state && !policy.txn_state_port &&
        policy.coordinator_host.empty() && !policy.use_coroutines;
    if(measured && official_ycsb_e(config.kind))
        official_stream=std::make_unique<OfficialYcsbEStream>(config,config.threads*policy.coroutines,
            native_count_scan,spin_keys);
    std::unique_ptr<rrl::RemoteRequests> rpc_session;
    if(const char* peer=std::getenv("RRL_VERBS_CLIENT")) {
        if(!official_stream || !spin_keys || policy.coroutines!=1)
            throw std::invalid_argument("RPC requires local threaded streaming execution");
        rpc_session=rrl::rpc::serve(config,policy.warmup_seconds!=0,
                                    fraction && std::string(fraction)=="1",peer);
    }
    policy.official_ycsb_e_stream=official_stream.get();
    const bool deneva_single =
        cc == "deneva-single-range-lock" ||
        cc == "deneva-single-leaf-range-kvl" ||
        cc == "leaf-range-kvl";
    const bool deneva_double =
        cc == "deneva-double-range-lock" ||
        cc == "deneva-double-leaf-range-kvl";
    const bool deneva_middle = cc == "deneva-middle-range-lock";
    const bool gap = cc == "deneva-adaptive-gap";
    const bool adaptive = gap || cc == "deneva-adaptive-range-lock";
    const bool latch_only = cc == "deneva-lock-free";
    if (deneva_single || deneva_double || deneva_middle || adaptive || latch_only)
        return run_leaf_range_kvl_adapter(trace, config, policy, order, deneva_double, official_stream.get(), deneva_middle, spin_keys, adaptive, latch_only, gap);
    if(hot_schedule) {
        std::unordered_map<idx_key_t,std::size_t> write_frequency;
        for(const auto& txn:trace.transactions())for(const auto& op:txn.operations)
            if(op.kind==OperationKind::Update || op.kind==OperationKind::Insert || op.kind==OperationKind::Delete)
                ++write_frequency[op.key];
        if(write_frequency.empty())throw std::invalid_argument("hot-schedule requires write operations");
        for(const auto& entry:write_frequency)
            if(entry.second>scheduled_hot_transactions) {
                scheduled_hot_key=entry.first;scheduled_hot_transactions=entry.second;
            }
        const auto& original=trace.transactions();
        std::vector<std::vector<TransactionTrace>> queues(config.threads);
        std::size_t cold_cursor=1;
        for(const auto& txn:original) {
            bool touches_hot=false;
            for(const auto& op:txn.operations)if(op.key==scheduled_hot_key){touches_hot=true;break;}
            if(touches_hot)queues[0].push_back(txn);
            else {
                const auto worker=1+(cold_cursor++%(config.threads-1));
                queues[worker].push_back(txn);
            }
        }
        std::vector<TransactionTrace> ordered;ordered.reserve(original.size());
        std::size_t longest=0;
        for(const auto& queue:queues)longest=std::max(longest,queue.size());
        for(std::size_t slot=0;slot<longest;++slot)for(auto& queue:queues)
            if(slot<queue.size())ordered.push_back(std::move(queue[slot]));
        trace=WorkloadTrace::from_transactions(trace.config(),std::move(ordered));
    }
    if (cc == "aries-kvl" && index_name != "v2")
        throw std::invalid_argument("ARIES/KVL shared-index execution requires --index v2");
    StandaloneIndexSet indexes(index_name, order, config, policy, extra, trace,
                                rdma_host, data_port, tree_timeout);
    BTreeIndex* index = &indexes.index();
    const auto record_contexts=std::min(config.threads*policy.coroutines,trace.transactions().size());
    const bool streamed_ycsb_e=official_stream!=nullptr;
    const bool stream_slots = streamed_ycsb_e && (composite_key || kvl) && policy.named_fast_locks &&
        policy.stream_key_slots && index_name=="v2" && !policy.shared_local_state &&
        policy.coordinator_host.empty() && !policy.txn_state_port && record_contexts &&
        policy.wait_policy==WaitPolicy::NoWait;
    if(kvl && policy.key_lock_table=="compact") throw std::invalid_argument("KVL does not support compact locks");
    if (kvl && !stream_slots)
        return run_aries_kvl_adapter(*index, index_name, trace, config, policy, order,
                                     official_stream.get());
    auto& griffin = indexes.griffin();
    auto& remote_index = indexes.rdma_index();
    auto& remote_rolex_index = indexes.remote_rolex_index();
#ifdef RRL_ENABLE_ROLEX
    auto& rolex_index = indexes.rolex_index();
#endif
    auto data_ops_value = [&] { return indexes.data_rdma_operations(index_name); };
    auto data_reads_value = [&] { return indexes.data_read_bytes(index_name); };
    auto data_writes_value = [&] { return indexes.data_write_bytes(index_name); };
    auto data_ops_start = data_ops_value();
    auto data_reads_start = data_reads_value();
    auto data_writes_start = data_writes_value();
    auto data_wait_start = indexes.data_latch_wait_ns(index_name);
    auto snapshot_data = [&] {
        indexes.reset_index_diagnostics(index_name);
        data_ops_start = data_ops_value();
        data_reads_start = data_reads_value();
        data_writes_start = data_writes_value();
        data_wait_start = indexes.data_latch_wait_ns(index_name);
    };
    policy.measurement_begin=snapshot_data;
    RunStats stats;
    RemoteLockManager::Diagnostics rdma_diag{};
    citron::CitronLockManager::Diagnostics citron_diag{};
    const bool citron_native=options.citron_variant=="citron-native";
    const bool citron_stream=cc=="citron" && streamed_ycsb_e;
    const auto citron_height=extra.citron_tree_height ? extra.citron_tree_height :
        (citron_stream ? 11 : (cc=="citron" || cc=="rdma-citron") ? derive_citron_tree_height(trace.max_key()) : 0);
    auto citron_final_height=citron_height;
    unsigned citron_key_shift=0;
    rolex::port::RolexDiagnostics rolex_diag{};
    // 0 on every non-RDMA protocol: no connection was opened for this run.
    std::size_t active_connections = 0;
    RdmaFailureInfo rdma_failure{};
    std::int64_t rdma_failure_shard = -1;
    const bool compact_supported=!streamed_ycsb_e && cc=="record-2pl" && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        record_contexts && record_contexts<=RecordLockTable::max_contexts;
    const bool compact_record=compact_supported && policy.record_lock_table!="generic";
    const bool compact_key_supported=!streamed_ycsb_e && (classic_key || cc=="graefe-modes") && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        record_contexts && record_contexts<=RecordLockTable::max_contexts;
    const bool compact_key=compact_key_supported && policy.key_lock_table!="generic";
    if(policy.precision_lock_table!="auto" && cc!="precision-lock")
        throw std::invalid_argument("precision-lock-table is for local precision-lock only");
    StreamKeyLocks::Rejections before_reject{},rejected{};
    auto execute_slots=[&](StreamKeyLocks& locks){
        const auto previous=policy.measurement_begin;
        policy.measurement_begin=[&]{
            if(previous)previous();
            before_reject=locks.rejections();
        };
        auto result=run_policy_workload(*index,locks,trace,policy);
        policy.measurement_begin=previous;
        rejected=locks.rejections();
        rejected.scan_writer-=before_reject.scan_writer;
        rejected.writer_scan-=before_reject.writer_scan;
        rejected.writer_writer-=before_reject.writer_writer;
        return result;
    };
    const bool serial_precision = policy.precision_lock_table=="stream-serial";
    const bool precision_slots = serial_precision || policy.precision_lock_table=="stream-slots";
    if (precision_slots && (!streamed_ycsb_e || !record_contexts || index_name!="v2" ||
        policy.shared_local_state || policy.txn_state_port || !policy.coordinator_host.empty() ||
        policy.wait_policy!=WaitPolicy::NoWait || policy.use_coroutines || policy.coroutines!=1))
        throw std::invalid_argument("Precision stream slots require local v2 YCSB-E, no-wait and one thread per context");
    const bool compact_precision_supported=!streamed_ycsb_e && cc=="precision-lock" && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        !policy.hierarchy_escalation_threshold && !policy.hierarchy_deescalate_after && !policy.deneva_insert_behavior &&
        record_contexts && record_contexts<=63;
    const bool compact_precision=compact_precision_supported && policy.precision_lock_table!="generic";
    if(policy.precision_lock_table=="compact" && !compact_precision_supported)
        throw std::invalid_argument("compact precision requires local fixed trace/state and at most 63 contexts");
    if((!policy.precision_latency || !policy.precision_statistics) && !compact_precision)
        throw std::invalid_argument("precision metrics controls require compact precision");
    const bool compact_exact_supported=!streamed_ycsb_e && cc=="exact-range" && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        !policy.hierarchy_escalation_threshold && !policy.hierarchy_deescalate_after && !policy.deneva_insert_behavior &&
        record_contexts && record_contexts<=63;
    const bool compact_exact=compact_exact_supported && policy.exact_lock_table!="generic";
    if(policy.exact_lock_table=="compact" && !compact_exact_supported)
        throw std::invalid_argument("compact exact-range requires local fixed trace/state and at most 63 contexts");
    if((!policy.exact_latency || !policy.exact_statistics) && !compact_exact)
        throw std::invalid_argument("exact metrics controls require compact exact-range");
    const bool compact_hierarchy_supported=!streamed_ycsb_e && cc=="hierarchical" && !config.hierarchy_diagnostics && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        !policy.hierarchy_escalation_threshold && !policy.hierarchy_deescalate_after && !policy.deneva_insert_behavior &&
        record_contexts && record_contexts<=64;
    const bool compact_hierarchy=compact_hierarchy_supported && policy.hierarchy_lock_table!="generic";
    // Real-leaf strict 2PL uses per-attempt plans because page identities move.
    // Only the local in-process authority is supported; RDMA keeps its object path.
    const bool compact_leaf_supported=!streamed_ycsb_e && cc=="hierarchical" && !config.hierarchy_diagnostics && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.deneva_insert_behavior &&
        !policy.hierarchy_escalation_threshold && !policy.hierarchy_deescalate_after &&
        record_contexts && record_contexts<=HierarchyLockTable::max_contexts;
    const bool compact_leaf=compact_leaf_supported && policy.hierarchy_lock_table!="generic";
    if(policy.hierarchy_lock_table=="compact" && !compact_hierarchy_supported && !compact_leaf_supported)
        throw std::invalid_argument("compact hierarchy requires local fixed buckets, static modes and at most 64 contexts");
    if((!policy.hierarchy_latency || !policy.hierarchy_statistics ||
        (policy.hierarchy_implicit_root_explicit && policy.hierarchy_implicit_root) ||
        (policy.hierarchy_padded_explicit && policy.hierarchy_padded)) && !compact_hierarchy && !compact_leaf)
        throw std::invalid_argument("hierarchy optimization controls require compact hierarchy");
    if(policy.key_lock_table=="compact" && !compact_key_supported)
        throw std::invalid_argument("compact key locks require local data/state and at most 64 contexts");
    if(policy.record_lock_table=="compact" && !compact_supported)
        throw std::invalid_argument("compact records require local data/state and at most 64 active contexts");
    if((!policy.record_latency || !policy.record_statistics) && !compact_record)
        throw std::invalid_argument("record metrics controls require compact record execution");
    if((!policy.key_latency || !policy.key_statistics) && !compact_key)
        throw std::invalid_argument("key metrics controls require compact key execution");
    if (measured) {
        const auto plain = cc.rfind("rdma-",0) == 0 ? cc.substr(5) : cc;
        policy.protocol = kvl ? PolicyProtocol::AriesKvl : plain == "none" ? PolicyProtocol::None : plain == "record-2pl" ? PolicyProtocol::Record : plain == "gap-lock" ? PolicyProtocol::Gap :
            plain == "next-key" ? PolicyProtocol::NextKey : plain == "prior-key" ? PolicyProtocol::PriorKey : plain == "lomet-krl" ? PolicyProtocol::LometKrl :
            plain == "graefe-modes" ? PolicyProtocol::GraefeModes : plain == "predicate" ? PolicyProtocol::Predicate :
            plain == "exact-range" ? PolicyProtocol::ExactRange : plain == "precision-lock" ? PolicyProtocol::Precision :
            (plain == "griffin" || plain == "griffin-pl") ? PolicyProtocol::Griffin : plain == "citron" ? PolicyProtocol::Predicate : PolicyProtocol::Hierarchy;
        if(compact_record) {
            policy.measurement_begin=[&]{snapshot_data();};
            stats=run_compact_record_workload(*index,trace,policy);
        } else if(compact_key) {
            policy.measurement_begin=[&]{snapshot_data();};
            stats=run_compact_key_workload(*index,trace,policy);
        } else if(compact_precision) {
            stats=run_compact_precision_workload(*index,trace,policy);
        } else if(compact_exact) {
            stats=run_compact_exact_workload(*index,trace,policy);
        } else if(compact_leaf) {
            policy.protocol=PolicyProtocol::LeafRange;
            // Large dense atom array: padding would multiply its footprint.
            policy.hierarchy_padded=false;
            policy.measurement_begin=[&]{snapshot_data();};
            stats=run_compact_leaf_workload(*index,trace,policy);
        } else if(compact_hierarchy) {
            stats=run_compact_hierarchy_workload(*index,trace,policy);
        } else if (cc == "citron" || cc == "rdma-citron") {
            if (policy.wait_policy != WaitPolicy::NoWait)
                throw std::invalid_argument("Citron currently supports no-wait plus transaction retry only");
            citron::LockManagerConfig citron_config;
            citron_config.server_host = cc == "rdma-citron" ? rdma_host : std::string{};
            citron_config.server_port = rdma_port;
            citron_config.tree_height = static_cast<int>(citron_height);
            if(!citron_stream && trace.max_key()>=citron::SegmentTree(citron_config.tree_height).units())
                throw std::invalid_argument("Citron tree capacity does not cover workload keys");
            citron_config.lock_budget=policy.lock_budget;
            citron_config.client.k=extra.citron_k;citron_config.client.m=extra.citron_m;
            citron_config.max_sessions = std::max<std::size_t>(1, config.threads * policy.coroutines);
            citron_config.client.t_wait_ns = extra.citron_wait_us*1000;
            citron_config.client.lock_deadline_ns = std::max<std::uint64_t>(20000000,citron_config.client.t_wait_ns);
            citron_config.client.leaf_starvation_ns = extra.citron_starvation_us*1000;
            citron_config.no_wait = !citron_native;
            auto execute_citron=[&](auto& locks) {
                std::uint64_t ops_start=0;
                policy.measurement_begin=[&]{
                    snapshot_data();
                    locks.reset_diagnostics();
                    ops_start=locks.diagnostics().rdma_operations;
                };
                stats=run_policy_workload(*index,locks,trace,policy);
                policy.measurement_begin={};
                citron_diag=locks.diagnostics();
                citron_diag.rdma_operations-=ops_start;
                stats.rdma_operations=citron_diag.rdma_operations;
                if(cc=="rdma-citron")active_connections=citron_diag.sessions;
                if(locks.get_lock_count())++stats.lock_release_failures;
            };
            if(citron_stream){
                if(index_name!="v2" || policy.coroutines!=1 || policy.txn_state_port ||
                   !policy.coordinator_host.empty())
                    throw std::invalid_argument("Citron stream requires standalone v2 and one context per thread");
                // Address resolution is fixed for this run. The input record count
                // is a sizing hint only, never a live physical key bound.
                unsigned address_height=std::max<unsigned>(11,citron_height);
                while(address_height<15 && (64ULL<<(2*address_height))<config.key_count)
                    ++address_height;
                citron::Stream locks(citron_config,address_height);
                execute_citron(locks);
                citron_final_height=locks.current_height();
                citron_key_shift=locks.key_shift();
            }else{
                citron::CitronLockManager locks(citron_config);
                execute_citron(locks);
            }
        } else if(policy.leaf_hierarchy || policy.dag_hierarchy || policy.native_object_locks) {
            ObjectLockManager locks;
            if(policy.dag_hierarchy && !locks.configure_dag(config.hierarchy_bucket_width,policy.hierarchy_index_paths))
                throw std::invalid_argument("DAG object topology");
            const auto keys=detail::object_record_keys(trace);
            const auto contexts=std::min(config.threads*policy.coroutines,config.transaction_count);
            if(cc.rfind("rdma-",0)==0) {
                if(!policy.txn_state_port)throw std::invalid_argument("RDMA leaf layout requires txn-state-port");
                if(!locks.connect(rdma_host,rdma_port,keys,contexts))throw std::runtime_error("object RDMA connect/config mismatch");
                active_connections=contexts;
            }else {
                std::size_t operations=0;for(const auto& t:trace.transactions())operations+=t.operations.size();
                if(keys.size()>(SIZE_MAX-operations-16)/2)throw std::invalid_argument("local leaf directory size");
                if(!locks.init_local(keys,policy.dag_hierarchy?detail::dag_node_capacity(trace,config.hierarchy_bucket_width,policy.hierarchy_index_paths):
                    2*(keys.size()+operations)+16,contexts,policy.lock_budget))throw std::runtime_error("local object init");
            }
            std::uint64_t start_ops=0;
            policy.measurement_begin=[&]{snapshot_data();start_ops=locks.rdma_operations();};
            stats=run_policy_workload(*index,locks,trace,policy);
            stats.rdma_operations=locks.rdma_operations()-start_ops;
            stats.rdma_timeouts=locks.rdma_timeouts();stats.rdma_completion_errors=locks.rdma_completion_errors();
        }else if (cc.rfind("rdma-",0) == 0) {
            RemoteLockManager locks;
            locks.use_coordinator_transaction_ids();
            active_connections = policy.coroutines>1 && !rdma_connections ?
                std::min(config.threads*policy.coroutines,config.transaction_count) :
                resolve_connection_count(config.threads,rdma_connections);
            locks.set_connection_count(active_connections);
            locks.set_bucket_width(workload_bucket_width(config));
            if (!locks.connect(rdma_host,rdma_port)) throw std::runtime_error("RDMA range lock connect/layout mismatch");
            if(policy.rdma_lock_slots_per_shard && locks.diagnostics().slots_per_shard!=policy.rdma_lock_slots_per_shard)
                throw std::runtime_error("RDMA range lock capacity differs from configuration");
            RemoteLockManager::Diagnostics before{};
            std::uint64_t ops_before=0;
            policy.measurement_begin=[&] {snapshot_data();locks.reset_slot_diagnostics();before=locks.diagnostics();ops_before=locks.rdma_operations();};
            stats = run_policy_workload(*index,locks,trace,policy);
            stats.rdma_timeouts=locks.rdma_timeouts(); stats.rdma_completion_errors=locks.rdma_completion_errors();
            stats.rdma_operations=locks.rdma_operations()-ops_before; rdma_diag=locks.diagnostics();
#define DELTA(f) rdma_diag.f-=before.f
            DELTA(gate_attempts);DELTA(gate_retries);DELTA(gate_aborts);DELTA(batches);
            DELTA(lock_calls);DELTA(cache_hits);DELTA(io_wait_ns);DELTA(local_gate_wait_ns);DELTA(gate_hold_ns);
            DELTA(index_build_ns);DELTA(lookup_ns);DELTA(slot_checks);DELTA(txn_wait_ns);
            DELTA(sync_calls);DELTA(sync_ns);DELTA(read_bytes);DELTA(write_bytes);
#undef DELTA
            for(std::size_t i=0;i<rdma_diag.phase_calls.size();++i) {
                rdma_diag.phase_calls[i]-=before.phase_calls[i];rdma_diag.phase_ns[i]-=before.phase_ns[i];
            }
            rdma_failure=locks.last_failure(); rdma_failure_shard=locks.last_failure_shard();
        } else {
            if (precision_slots) {
                StreamKeyLocks locks(record_contexts, LockKind::PrecisionPredicate, 1, true, serial_precision);
                stats=execute_slots(locks);
                if (locks.get_lock_count()) ++stats.lock_release_failures;
            } else if (stream_slots) {
                const auto kind = kvl ? LockKind::NextKey : policy.protocol == PolicyProtocol::LometKrl ?
                    LockKind::LometKeyRange : LockKind::GraefeKeyRange;
                StreamKeyLocks locks(record_contexts, kind,
                    std::min<std::size_t>(config.range_length, 256) + 2, policy.stream_filter);
                stats=execute_slots(locks);
                if (locks.get_lock_count()) ++stats.lock_release_failures;
            } else if (policy.named_fast_locks &&
                (policy.protocol == PolicyProtocol::LometKrl ||
                 policy.protocol == PolicyProtocol::GraefeModes)) {
                NamedFastLockManager locks;
                locks.set_bucket_width(workload_bucket_width(config));
                locks.set_named_sharding(true);
                stats = run_policy_workload(*index, locks, trace, policy);
            } else {
                LockManager locks; locks.set_bucket_width(workload_bucket_width(config));
                stats = run_policy_workload(*index,locks,trace,policy);
            }
        }
    } else if (cc == "record-2pl") {
        LockManager locks; stats = run_record_2pl(*index, locks, trace, config.threads);
    } else if (cc == "gap-lock") {
        LockManager locks; stats = run_gap_lock(*index, locks, trace, config.threads);
    } else if (cc == "next-key" || cc == "prior-key") {
        LockManager locks;
        if(cc=="next-key")stats=run_next_key_lock(*index,locks,trace,config.threads);
        else {policy.protocol=PolicyProtocol::PriorKey;policy.max_attempts=1;policy.use_coroutines=false;
              stats=run_policy_workload(*index,locks,trace,policy);}
    } else if (cc == "hierarchical") {
        LockManager locks;
        locks.set_bucket_width(workload_bucket_width(config));
        stats = run_hierarchical_lock(*index, locks, trace, config.threads);
    } else if (cc == "rdma-next-key" || cc == "rdma-prior-key" || cc == "rdma-hierarchical") {
        RemoteLockManager locks;
        active_connections = resolve_connection_count(config.threads, rdma_connections);
        locks.set_connection_count(active_connections);
        if (!locks.connect(rdma_host, rdma_port)) {
            std::cerr << "failed to connect RDMA lock server at " << rdma_host << ":" << rdma_port << "\n";
            return 2;
        }
        locks.set_bucket_width(workload_bucket_width(config));
        if (cc == "rdma-next-key") stats = run_next_key_lock(*index, locks, trace, config.threads);
        else if(cc=="rdma-prior-key") {policy.protocol=PolicyProtocol::PriorKey;policy.max_attempts=1;policy.use_coroutines=false;
            stats=run_policy_workload(*index,locks,trace,policy);}
        else stats = run_hierarchical_lock(*index, locks, trace, config.threads);
        stats.rdma_timeouts = locks.rdma_timeouts();
        stats.rdma_completion_errors = locks.rdma_completion_errors();
        stats.rdma_operations = locks.rdma_operations();
        rdma_diag = locks.diagnostics();
        rdma_failure = locks.last_failure();
        rdma_failure_shard = locks.last_failure_shard();
    } else {
        stats = run_workload(*index, trace, config.threads);
    }

    // Snapshot before validate() drains the remaining replication queue.
    const bool paper=!policy.griffin_paper.empty();
    const auto workload_label=policy.griffin_paper.empty()?std::string(WorkloadTrace::name(config.kind)):
        "griffin-paper-"+policy.griffin_paper+"-"+std::to_string(policy.griffin_pause_ms)+"ms";
    const auto cc_label=!options.citron_variant.empty()?options.citron_variant:policy.griffin_ppl?"griffin-ppl":policy.bw_rescan?"bw-rescan":cc;
    const bool griffin_lists=index_name=="griffin" &&
        policy.wait_policy==WaitPolicy::NoWait && policy.coordinator_host.empty() && !policy.txn_state_port;
    const auto griffin_diag=index_name=="griffin"?griffin.diagnostics():GriffinDiagnostics{};
    // Quiescent structure validation is outside the recorded workload window.
    const auto data_ops=data_ops_value()-data_ops_start;
    const auto data_reads=data_reads_value()-data_reads_start,data_writes=data_writes_value()-data_writes_start;
    const auto data_wait=index_name=="rolex-rdma"?std::uint64_t{0}:remote_index.latch_wait_ns()-data_wait_start;
    if (measured && !indexes.validate(index_name)) ++stats.index_errors;
#ifdef RRL_ENABLE_ROLEX
    if (index_name == "rolex") rolex_diag = rolex_index.diagnostics();
#endif

    if (measured && !csv) {
        const auto& m=stats.policy;
        std::cout << "wait_policy=" << (citron_native?"bakery":wait_policy_name(policy.wait_policy)) << ",logical_started=" << m.logical_started
            << ",logical_unfinished=" << m.unfinished << ",retries=" << m.retries
            << ",successful_attempt_p99_ns=" << m.successful_attempt.p99_ns
            << ",logical_completion_p99_ns=" << m.logical_completion.p99_ns
            << ",lock_wait_ns=" << m.lock_wait.total_ns << "\n";
    }
    if (csv) {
        std::cout << "workload,index,cc,threads,transactions,committed,aborted,operations,reads,updates,inserts,deletes,range_reads,rows_found,rows_scanned,rows_rechecked,tree_access_ns,insert_ns,lock_acquires,lock_conflicts,lock_capacity_aborts,lock_gate_aborts,elapsed_ns,rdma_timeouts,rdma_completion_errors,rdma_operations,throughput_committed_txn_s,throughput_attempt_txn_s,checksum,"
                  << "rdma_gate_attempts,rdma_gate_retries,rdma_gate_aborts,rdma_batches,"
                  << "rdma_failure_op,rdma_failure_shard,rdma_failure_wr,rdma_failure_us,rdma_failure_qp,"
                  << "rdma_gate_transport_errors,rdma_connections,"
                  << "hierarchy_bucket_width,lock_errors,index_errors,lock_release_failures,failed_transactions,rdma_failure_status,rdma_failure_tag,rdma_failure_address,rdma_failure_length,rdma_failure_sequence,rdma_count_errors,rdma_last_count_error,index_order,rdma_local_errors,rdma_profile_enabled,rdma_slot_lookup_linear,rdma_lock_calls,rdma_cache_hits,rdma_io_wait_ns,rdma_local_gate_wait_ns,rdma_gate_hold_ns,rdma_index_build_ns,rdma_lookup_ns,rdma_slot_checks,rdma_sync_calls,rdma_sync_ns,rdma_read_bytes,rdma_write_bytes,rdma_none_calls,rdma_none_ns,rdma_gate_calls,rdma_gate_ns,rdma_counts_calls,rdma_counts_ns,rdma_slots_calls,rdma_slots_ns,rdma_store_calls,rdma_store_ns,rdma_release_calls,rdma_release_ns,rdma_txn_wait_ns";
        if (measured) std::cout << ",metrics_schema,wait_policy,coordination,logical_started,logical_unfinished,logical_failed,retries,max_retries,wound_aborts,deadline_aborts,retry_exhausted,completed_retries,unfinished_retries";
        if (measured) for (const char* name : {"successful_attempt","logical_completion","lock_wait","lock_call","release"})
            for (const char* field : {"count","total_ns","p50_ns","p95_ns","p99_ns","p999_ns","max_ns"}) std::cout << "," << name << "_" << field;
        std::cout << ",data_backend,data_rdma_operations,data_read_bytes,data_write_bytes,data_latch_wait_ns,coroutines,active_contexts,warmup_seconds,warmup_committed,warmup_aborted,warmup_elapsed_ns,coroutine_switches_total,state_rdma_operations,hierarchy_layout,native_object_locks,hierarchy_behavior,isolation_semantics,deneva_early_inserts,deneva_early_unlocks,deneva_split_aborts,deneva_partial_write_aborts,execution_mode";
        std::cout << ",hierarchy_index_paths,hierarchy_read_path";
        std::cout << ",hierarchy_escalation_threshold,hierarchy_deescalate_after,escalation_attempts,escalations,escalation_failures,deescalation_attempts,deescalations,deescalation_failures";
        std::cout << ",trace_zipf_theta,trace_key_count,trace_transaction_count,configured_transaction_count,trace_operations_per_transaction,trace_range_length,trace_seed,trace_ycsb_unique_keys,trace_key_distribution,trace_scan_semantics,trace_request_distribution,trace_hotspot_data_fraction,trace_hotspot_opn_fraction,ycsb_insert_behavior,trace_key_scale,index_entries_final,trace_transaction_source,late_commits,late_aborts";
        std::cout << ",rdma_lock_slots_per_shard";
        for(std::size_t shard=0;shard<kRemoteLockShards;++shard)
            std::cout << ",rdma_lock_slot_peak_" << shard << ",rdma_lock_capacity_required_" << shard;
        std::cout << ",index_sync_pending_aborts";
        std::cout << ",griffin_queue_capacity,griffin_sync_batch_limit,griffin_queue_batches,griffin_queue_peak_batches,griffin_pending_keys,griffin_pending_peak_keys,griffin_committed_batches,griffin_membership_batches,griffin_membership_operations,griffin_value_only_batches,griffin_capacity_aborts,griffin_sync_cycles,griffin_synced_batches,griffin_tree_operations";
        for(const char* name:{"griffin_sync_work","griffin_sync_lag"})
            for(const char* field:{"count","total_ns","p50_ns","p95_ns","p99_ns","p999_ns","max_ns"})std::cout<<","<<name<<"_"<<field;
        std::cout << ",active_workers,workers_without_commit,worker_min_committed,worker_max_committed";
        std::cout << ",citron_lock_calls,citron_grants,citron_aborts,citron_errors,citron_unlock_calls,citron_unlock_failures,citron_rdma_operations,citron_sessions,citron_shared_mapped_to_exclusive,citron_tickets,citron_queued,citron_ticket_wait_ns,citron_leaf_fallbacks,citron_notify_retries,citron_range_restarts,citron_starvation_us";
        std::cout << ",rolex_segments,rolex_leaves,rolex_live_keys,rolex_splits,rolex_removals,rolex_model_exact,rolex_model_corrected,rolex_model_fallbacks,rolex_arena_bytes,rolex_build_ns,rolex_mapping";
        std::cout << ",citron_tree_height,citron_final_height,citron_growth_levels,citron_key_shift,citron_k,citron_m,citron_wait_us,citron_lock_semantics,rolex_epsilon,rolex_segment_keys,rolex_arena_leaves,rolex_hugepages";
        std::cout << ",precision_lock_table,precision_lock_bytes,precision_plan_bytes,precision_state_bytes,precision_held_capacity_bytes,precision_latency,precision_statistics";
        std::cout << ",record_lock_table,record_lock_bytes,record_directory_bytes,record_state_bytes,record_held_capacity_bytes,record_latency,record_statistics,hot_schedule,scheduled_hot_key,scheduled_hot_transactions";
        std::cout << ",exact_lock_table,exact_lock_bytes,exact_state_bytes,exact_held_capacity_bytes,exact_plan_bytes,exact_latency,exact_statistics";
        std::cout << ",key_lock_table,key_lock_bytes,key_directory_bytes,key_state_bytes,key_held_capacity_bytes,key_latency,key_statistics";
        std::cout << ",hierarchy_lock_table,hierarchy_lock_bytes,hierarchy_state_bytes,hierarchy_held_capacity_bytes,hierarchy_lease_bytes,hierarchy_plan_bytes,hierarchy_cas_retries,hierarchy_implicit_root,hierarchy_padded,hierarchy_latency,hierarchy_statistics";
        std::cout << ",retry_backoff,retry_backoff_count,retry_backoff_total_ns,committed_read_only,committed_with_writes";
        std::cout << ",stream_keys_wait";
        const bool audited=official_stream && (stream_slots || precision_slots || citron_stream || (griffin_lists && !policy.bw_rescan));
        if(audited)std::cout<<",window_schema,index_impl,stream_batch,stream_filter,kvl_instant,ppl_legacy_batch,slot_granted_components,scan_vs_writer,writer_vs_scan,writer_vs_writer,validation_aborts,final_rollbacks,committed_scans,committed_inserts,committed_scan_rows,committed_scan_ns,committed_insert_ns,aborted_attempt_ns,scan_attempts,insert_attempts,scan_rollbacks,insert_rollbacks,hot_inserts,hot_fallbacks,hot_offset_sum";
        if(paper)std::cout<<",paper_insert_c,paper_insert_r,paper_scan_c,paper_scan_r";
        std::cout << '\n';
        std::cout << workload_label << ',' << index_name << ',' << cc_label << ',' << config.threads << ','
                  << stats.transactions << ',' << stats.committed << ',' << stats.aborted << ',' << stats.operations << ','
                  << stats.reads << ',' << stats.updates << ',' << stats.inserts << ',' << stats.deletes << ','
                  << stats.range_reads << ',' << stats.rows_found << ',' << stats.rows_scanned << ',' << stats.rows_rechecked << ',' << stats.tree_access_ns << ',' << stats.insert_ns << ','
                  << stats.lock_acquires << ',' << stats.lock_conflicts << ',' << stats.lock_capacity_aborts << ',' << stats.lock_gate_aborts << ',' << stats.elapsed_ns << ','
                  << stats.rdma_timeouts << ',' << stats.rdma_completion_errors << ',' << stats.rdma_operations << ',' << stats.throughput() << ',' << stats.attempt_throughput() << ',' << stats.checksum << ','
                  << rdma_diag.gate_attempts << ',' << rdma_diag.gate_retries << ',' << rdma_diag.gate_aborts << ',' << rdma_diag.batches << ','
                  << rdma_failure.opcode << ',' << rdma_failure_shard << ',' << rdma_failure.wr_index << ',' << rdma_failure.elapsed_us << ',' << rdma_failure.qp_num << ','
                  << rdma_diag.gate_transport_errors << ','
                  << active_connections << ','
                  << config.hierarchy_bucket_width << ',' << stats.lock_errors << ',' << stats.index_errors << ','
                  << stats.lock_release_failures << ',' << stats.failed_transactions << ','
                  << rdma_failure.status << ',' << static_cast<unsigned>(rdma_failure.tag) << ','
                  << rdma_failure.remote_address << ',' << rdma_failure.length << ',' << rdma_failure.sequence << ','
                  << rdma_diag.count_errors << ',' << rdma_diag.last_count_error << ',' << order
                  << ',' << rdma_diag.local_errors
                  << ',' << rdma_diag.profile_enabled
                  << ',' << rdma_diag.slot_lookup_linear
                  << ',' << rdma_diag.lock_calls
                  << ',' << rdma_diag.cache_hits
                  << ',' << rdma_diag.io_wait_ns
                  << ',' << rdma_diag.local_gate_wait_ns
                  << ',' << rdma_diag.gate_hold_ns
                  << ',' << rdma_diag.index_build_ns
                  << ',' << rdma_diag.lookup_ns
                  << ',' << rdma_diag.slot_checks
                  << ',' << rdma_diag.sync_calls
                  << ',' << rdma_diag.sync_ns
                  << ',' << rdma_diag.read_bytes
                  << ',' << rdma_diag.write_bytes;
        for (std::size_t i = 0; i < rdma_diag.phase_calls.size(); ++i)
            std::cout << ',' << rdma_diag.phase_calls[i] << ',' << rdma_diag.phase_ns[i];
        std::cout << ',' << rdma_diag.txn_wait_ns;
        if (measured) {
            const auto& m=stats.policy;
            std::cout << ",2," << (citron_native?"bakery":wait_policy_name(policy.wait_policy)) << ',' << (compact_precision?"compact-precision-state":compact_exact?"compact-exact-state":compact_leaf?"compact-leaf-state":compact_hierarchy?"compact-hierarchy-state":compact_key?"compact-key-state":compact_record?"compact-record-state":policy.txn_state_port?"native-rdma-state":policy.coordinator_host.empty()?"native-local-state":"tcp-control+rdma-slots")
                << ',' << m.logical_started << ',' << m.unfinished << ',' << m.logical_failed << ',' << m.retries << ',' << m.max_retries
                << ',' << m.wound_aborts << ',' << m.deadline_aborts << ',' << m.retry_exhausted << ',' << m.completed_retries << ',' << m.unfinished_retries;
            for (const auto* q : {&m.successful_attempt,&m.logical_completion,&m.lock_wait,&m.lock_call,&m.release})
                std::cout << ',' << q->count << ',' << q->total_ns << ',' << q->p50_ns << ',' << q->p95_ns << ',' << q->p99_ns << ',' << q->p999_ns << ',' << q->max_ns;
        }
        std::cout << ',' << (index_name=="rdma"?"shared-rdma":index_name=="rolex-one-sided"?"rolex-one-sided":index_name=="rolex-rdma"?"remote-rolex-rdma":"local") << ',' << data_ops << ',' << data_reads
                  << ',' << data_writes << ',' << data_wait
                  << ',' << policy.coroutines << ',' << std::min(config.threads*policy.coroutines,config.transaction_count)
                  << ',' << policy.warmup_seconds << ',' << stats.policy.warmup_committed << ',' << stats.policy.warmup_aborted
                  << ',' << stats.policy.warmup_elapsed_ns << ',' << stats.policy.coroutine_switches
                  << ',' << stats.policy.state_rdma_operations << ',' << ((cc=="hierarchical" || cc=="rdma-hierarchical")?(policy.leaf_hierarchy?"leaf":policy.dag_hierarchy?"dag":policy.separator_hierarchy?"separator":"bucket"):"none")
                  << ',' << (policy.native_object_locks?1:0)
                  << ',' << (policy.deneva_insert_behavior?"deneva":"strict") << ',' << (policy.griffin_ppl?"griffin-ppl":policy.bw_rescan?"bw-rescan":griffin_lists?"griffin-lu-lp":policy.deneva_insert_behavior?"deneva-early-release":"strict-2pl")
                  << ',' << stats.policy.deneva_early_inserts << ',' << stats.policy.deneva_early_unlocks
                  << ',' << stats.policy.deneva_split_aborts << ',' << stats.policy.deneva_partial_write_aborts
                  << ',' << (measured?(policy.use_coroutines?"coroutines":"threads"):"threads");
        std::cout << ',' << (policy.dag_hierarchy?policy.hierarchy_index_paths:0) << ',' << (policy.dag_hierarchy?policy.hierarchy_read_path:0);
        std::cout << ',' << policy.hierarchy_escalation_threshold << ',' << policy.hierarchy_deescalate_after
            << ',' << stats.policy.escalation_attempts << ',' << stats.policy.escalations << ',' << stats.policy.escalation_failures
            << ',' << stats.policy.deescalation_attempts << ',' << stats.policy.deescalations << ',' << stats.policy.deescalation_failures;
        const bool ycsb = config.kind == WorkloadKind::YcsbA || config.kind == WorkloadKind::YcsbB || is_ycsb_e(config.kind);
        std::cout << ',' << std::setprecision(17) << config.zipf_theta << ',' << config.key_count
                  << ',' << (paper || official_stream ? std::string{} : std::to_string(config.transaction_count))
                  << ',' << config.transaction_count << ',' << workload_operations_per_transaction(config)
                  << ',' << config.range_length << ',' << config.seed << ',' << config.ycsb_unique_keys
                  << ',' << (paper?"uniform-40bit":ycsb?WorkloadTrace::key_distribution(config):"not-applicable")
                  << ',' << (policy.griffin_paper=="ppl-heavy"?"one-64th-space":paper?"quarter-space-limit-100":official_ycsb_e(config.kind)?scan_semantics:is_ycsb_e(config.kind)?"fixed-key-width-clipped":"not-applicable")
                  << ',' << (paper?"uniform":config.request_distribution) << ',' << config.hotspot_data_fraction << ',' << config.hotspot_opn_fraction
                  << ',' << (paper?"uniform-40bit":deneva_insert_trace(config)?"deneva":official_ycsb_e(config.kind)?(official_stream?insert_placement_name(config.insert_placement):"hashed-sequence"):"legacy-upsert") << ',' << workload_key_scale(config) << ',' << index->size()
                  << ',' << (paper?"griffin-paper-stream":official_stream ? "generated-stream" : "finite-trace") << ',' << stats.late_commits << ',' << stats.late_aborts;
        std::cout << ',' << rdma_diag.slots_per_shard;
        for(std::size_t shard=0;shard<kRemoteLockShards;++shard)
            std::cout << ',' << rdma_diag.slot_peaks[shard] << ',' << rdma_diag.capacity_required[shard];
        std::cout << ',' << stats.policy.index_pending_aborts;
        std::cout << ",0,0"
                  << ',' << griffin_diag.queue_batches << ',' << griffin_diag.queue_peak_batches
                  << ',' << griffin_diag.pending_keys << ',' << griffin_diag.pending_peak_keys
                  << ',' << griffin_diag.committed_batches << ',' << griffin_diag.membership_batches
                  << ',' << griffin_diag.membership_operations << ',' << griffin_diag.value_only_batches
                  << ',' << griffin_diag.capacity_aborts << ',' << griffin_diag.sync_cycles
                  << ',' << griffin_diag.synced_batches << ',' << griffin_diag.tree_operations;
        for(const auto& h:{griffin_diag.sync_work,griffin_diag.sync_lag})
            std::cout<<','<<h.count<<','<<h.total_ns<<','<<h.p50_ns<<','<<h.p95_ns<<','<<h.p99_ns<<','<<h.p999_ns<<','<<h.max_ns;
        std::cout << ',' << stats.policy.active_workers << ',' << stats.policy.workers_without_commit
                  << ',' << stats.policy.worker_min_committed << ',' << stats.policy.worker_max_committed;
        std::cout << ',' << citron_diag.lock_calls << ',' << citron_diag.lock_grants << ',' << citron_diag.lock_aborts
                  << ',' << citron_diag.lock_errors << ',' << citron_diag.unlock_calls << ',' << citron_diag.unlock_failures
                  << ',' << citron_diag.rdma_operations << ',' << citron_diag.sessions << ',' << citron_diag.shared_mapped_to_exclusive
                  << ',' << citron_diag.tickets << ',' << citron_diag.queued << ',' << citron_diag.ticket_ns
                  << ',' << citron_diag.fallbacks << ',' << citron_diag.notify_retries << ',' << citron_diag.restarts
                  << ',' << (citron_native?extra.citron_starvation_us:0);
        std::cout << ',' << rolex_diag.segments << ',' << rolex_diag.leaf_allocations << ',' << rolex_diag.live_keys
                  << ',' << rolex_diag.leaf_splits << ',' << rolex_diag.leaf_removals << ',' << rolex_diag.model_exact_pages
                  << ',' << rolex_diag.model_corrected_pages << ',' << rolex_diag.model_fallbacks << ',' << rolex_diag.arena_bytes
                  << ',' << rolex_diag.build_ns << ',' << rolex_diag.mapping;
        const bool citron_run=cc=="citron" || cc=="rdma-citron";
        std::cout << ',' << citron_height << ',' << citron_final_height << ',' << (citron_final_height-citron_height) << ',' << citron_key_shift
                  << ',' << (citron_run?extra.citron_k:0) << ',' << (citron_run?extra.citron_m:0)
                  << ',' << (citron_run?extra.citron_wait_us:0) << ',' << (citron_native?"local-bakery-u63-exclusive-S-as-X":citron_stream?"local-stream-u63-exclusive-S-as-X":citron_run?"exclusive-range-S-as-X":"none")
                  << ',' << (index_name=="rolex"?extra.rolex_epsilon:0) << ',' << (index_name=="rolex"?extra.rolex_segment_keys:0)
                  << ',' << (index_name=="rolex"?extra.rolex_arena_leaves:0) << ',' << (index_name=="rolex"?extra.rolex_hugepages:0);
        std::cout << ',' << (cc=="precision-lock"?(precision_slots?policy.precision_lock_table:compact_precision?"compact":"generic"):"not-applicable")
                  << ',' << stats.policy.precision_lock_bytes << ',' << stats.policy.precision_plan_bytes
                  << ',' << stats.policy.precision_state_bytes << ',' << stats.policy.precision_held_bytes
                  << ',' << (policy.precision_latency?1:0) << ',' << (policy.precision_statistics?1:0);
        std::cout << ',' << (cc=="record-2pl"?(compact_record?"compact":"generic"):"not-applicable")
                  << ',' << (compact_record?stats.policy.record_lock_bytes:0) << ',' << (compact_record?stats.policy.record_directory_bytes:0)
                  << ',' << (compact_record?stats.policy.record_state_bytes:0) << ',' << (compact_record?stats.policy.record_held_bytes:0)
                  << ',' << (compact_record?(policy.record_latency?1:0):1)
                  << ',' << (compact_record?(policy.record_statistics?1:0):1)
                  << ',' << (hot_schedule?1:0) << ',' << scheduled_hot_key << ',' << scheduled_hot_transactions;
        std::cout << ',' << (cc=="exact-range"?(compact_exact?"compact":"generic"):"not-applicable")
                  << ',' << (compact_exact?stats.policy.record_lock_bytes:0)
                  << ',' << (compact_exact?stats.policy.record_state_bytes:0)
                  << ',' << (compact_exact?stats.policy.record_held_bytes:0)
                  << ',' << (compact_exact?stats.policy.exact_plan_bytes:0)
                  << ',' << (compact_exact?(policy.exact_latency?1:0):1)
                  << ',' << (compact_exact?(policy.exact_statistics?1:0):1);
        std::cout << ',' << (key_range_protocol?(stream_slots?"stream-slots":compact_key?"compact":"generic"):"not-applicable")
                  << ',' << (compact_key?stats.policy.record_lock_bytes:0)
                  << ',' << (compact_key?stats.policy.record_directory_bytes:0)
                  << ',' << (compact_key?stats.policy.record_state_bytes:0)
                  << ',' << (compact_key?stats.policy.record_held_bytes:0)
                  << ',' << (compact_key?(policy.key_latency?1:0):1) << ',' << (compact_key?(policy.key_statistics?1:0):1);
        std::cout << ',' << (cc=="hierarchical"?(compact_leaf?"compact-leaf":compact_hierarchy?"compact":"generic"):"not-applicable")
                  << ',' << ((compact_hierarchy||compact_leaf)?stats.policy.hierarchy_lock_bytes:0)
                  << ',' << ((compact_hierarchy||compact_leaf)?stats.policy.hierarchy_state_bytes:0)
                  << ',' << ((compact_hierarchy||compact_leaf)?stats.policy.record_held_bytes:0)
                  << ',' << stats.policy.hierarchy_lease_bytes << ',' << stats.policy.hierarchy_plan_bytes
                  << ',' << stats.policy.hierarchy_cas_retries << ',' << (compact_hierarchy && policy.hierarchy_implicit_root?1:0)
                  << ',' << (compact_hierarchy && policy.hierarchy_padded?1:0)
                  << ',' << ((compact_hierarchy||compact_leaf)?(policy.hierarchy_latency?1:0):1)
                  << ',' << ((compact_hierarchy||compact_leaf)?(policy.hierarchy_statistics?1:0):1);
        std::cout << ',' << ((compact_record || compact_key || compact_exact || compact_precision || compact_hierarchy || compact_leaf ||
                      (griffin_lists && streamed_ycsb_e && !paper && !policy.griffin_ppl && !policy.bw_rescan))?policy.retry_backoff:"not-applicable")
                  << ',' << stats.policy.retry_backoff_count << ',' << stats.policy.retry_backoff_ns
                  << ',' << stats.policy.committed_read_only << ',' << stats.policy.committed_with_writes;
        std::cout << ',' << (official_stream ? (spin_keys ? "spin-both" : "blocking") : "n/a");
        if(audited){
            const auto& w=stats.window;
            if(w.committed_scans+w.committed_inserts!=stats.committed ||
               w.scan_attempts+w.insert_attempts!=stats.committed+stats.aborted)
                throw std::logic_error("inconsistent streaming window counters");
            std::cout<<",window-v2,"<<index_name<<','<<(stream_slots?(policy.stream_batch?"1":"0"):"NA")
                     <<','<<(stream_slots?(policy.stream_filter?"1":"0"):"NA")
                     <<','<<(kvl?(policy.kvl_instant?"1":"0"):"NA")
                     <<','<<(policy.griffin_ppl?(policy.ppl_legacy_batch?"1":"0"):"NA")
                     <<','<<((stream_slots||precision_slots)?std::to_string(stats.lock_grants):"NA")
                     <<','<<((stream_slots||precision_slots)?std::to_string(rejected.scan_writer):"NA")
                     <<','<<((stream_slots||precision_slots)?std::to_string(rejected.writer_scan):"NA")
                     <<','<<((stream_slots||precision_slots)?std::to_string(rejected.writer_writer):"NA")
                     <<','<<stats.validation_aborts
                     <<','<<w.final_rollbacks
                     <<','<<w.committed_scans
                     <<','<<w.committed_inserts
                     <<','<<w.committed_scan_rows
                     <<','<<w.committed_scan_ns
                     <<','<<w.committed_insert_ns
                     <<','<<w.aborted_attempt_ns
                     <<','<<w.scan_attempts
                     <<','<<w.insert_attempts
                     <<','<<w.scan_rollbacks
                     <<','<<w.insert_rollbacks
                     <<','<<w.hot_inserts
                     <<','<<w.hot_fallbacks
                     <<','<<w.hot_offset_sum;
        }
        if(paper)std::cout<<','<<stats.policy.paper_insert_c<<','<<stats.policy.paper_insert_r
                          <<','<<stats.policy.paper_scan_c<<','<<stats.policy.paper_scan_r;
        std::cout << '\n';
    } else {
        if(cc=="hierarchical")std::cout<<"hierarchy_lock_table="<<(compact_leaf?"compact-leaf":compact_hierarchy?"compact":"generic")
            <<",hierarchy_lock_bytes="<<((compact_hierarchy||compact_leaf)?stats.policy.hierarchy_lock_bytes:0)
            <<",hierarchy_lease_bytes="<<stats.policy.hierarchy_lease_bytes
            <<",hierarchy_implicit_root="<<policy.hierarchy_implicit_root<<",hierarchy_padded="<<policy.hierarchy_padded<<"\n";
        if(key_range_protocol)std::cout<<"key_lock_table="<<(stream_slots?"stream-slots":compact_key?"compact":"generic")
            <<",key_lock_bytes="<<(compact_key?stats.policy.record_lock_bytes:0)
            <<",key_directory_bytes="<<(compact_key?stats.policy.record_directory_bytes:0)
            <<",key_held_capacity_bytes="<<(compact_key?stats.policy.record_held_bytes:0)
            <<",key_latency="<<(policy.key_latency?1:0)<<",key_statistics="<<(policy.key_statistics?1:0)<<"\n";
        std::cout<<"active_workers="<<stats.policy.active_workers
                 <<",workers_without_commit="<<stats.policy.workers_without_commit
                 <<",worker_min_committed="<<stats.policy.worker_min_committed
                 <<",worker_max_committed="<<stats.policy.worker_max_committed<<"\n";
        if(cc=="record-2pl")std::cout<<"record_lock_table="<<(compact_record?"compact":"generic")
            <<",record_lock_bytes="<<stats.policy.record_lock_bytes
            <<",record_held_capacity_bytes="<<stats.policy.record_held_bytes
            <<",record_latency="<<(policy.record_latency?1:0)
            <<",record_statistics="<<(policy.record_statistics?1:0)<<"\n";
        if(index_name=="griffin")std::cout<<"griffin_queue_batches="<<griffin_diag.queue_batches
            <<",griffin_queue_peak_batches="<<griffin_diag.queue_peak_batches
            <<",griffin_pending_keys="<<griffin_diag.pending_keys
            <<",griffin_pending_peak_keys="<<griffin_diag.pending_peak_keys
            <<",griffin_sync_cycles="<<griffin_diag.sync_cycles
            <<",griffin_synced_batches="<<griffin_diag.synced_batches
            <<",griffin_tree_operations="<<griffin_diag.tree_operations
            <<",griffin_capacity_aborts="<<griffin_diag.capacity_aborts
            <<",griffin_sync_lag_p99_ns="<<griffin_diag.sync_lag.p99_ns<<"\n";
        std::cout << "index_sync_pending_aborts=" << stats.policy.index_pending_aborts << "\n";
        if (cc == "citron" || cc == "rdma-citron")
            std::cout << "citron_path=" << (citron_native?"local-bakery-u63-exclusive-S-as-X":citron_stream?"local-stream-u63-exclusive-S-as-X":"legacy") << ",citron_tree_height=" << citron_height << ",citron_final_height=" << citron_final_height << ",citron_key_shift=" << citron_key_shift << ",citron_lock_calls=" << citron_diag.lock_calls
                      << ",citron_grants=" << citron_diag.lock_grants
                      << ",citron_aborts=" << citron_diag.lock_aborts
                      << ",citron_errors=" << citron_diag.lock_errors
                      << ",citron_unlock_failures=" << citron_diag.unlock_failures
                      << ",citron_rdma_operations=" << citron_diag.rdma_operations
                      << ",citron_tickets=" << citron_diag.tickets << ",citron_queued=" << citron_diag.queued
                      << ",citron_ticket_wait_ns=" << citron_diag.ticket_ns << ",citron_leaf_fallbacks=" << citron_diag.fallbacks
                      << ",citron_notify_retries=" << citron_diag.notify_retries << ",citron_range_restarts=" << citron_diag.restarts
                      << ",citron_sessions=" << citron_diag.sessions << "\n";
        if (index_name == "rolex")
            std::cout << "rolex_segments=" << rolex_diag.segments
                      << ",rolex_leaves=" << rolex_diag.leaf_allocations
                      << ",rolex_live_keys=" << rolex_diag.live_keys
                      << ",rolex_splits=" << rolex_diag.leaf_splits
                      << ",rolex_model_fallbacks=" << rolex_diag.model_fallbacks
                      << ",rolex_build_ns=" << rolex_diag.build_ns
                      << ",rolex_mapping=" << rolex_diag.mapping << "\n";
        std::cout << "execution_mode=" << (measured?(policy.use_coroutines?"coroutines":"threads"):"threads") << "\n";
        std::cout << "data_backend=" << (index_name=="rdma"?"shared-rdma":index_name=="rolex-one-sided"?"rolex-one-sided":index_name=="rolex-rdma"?"remote-rolex-rdma":"local")
                  << ",data_rdma_operations=" << data_ops << ",data_read_bytes=" << data_reads
                  << ",data_write_bytes=" << data_writes << ",data_latch_wait_ns=" << data_wait
                  << ",hierarchy_behavior=" << (policy.deneva_insert_behavior?"deneva":"strict")
                  << ",isolation_semantics=" << (policy.griffin_ppl?"griffin-ppl":policy.bw_rescan?"bw-rescan":griffin_lists?"griffin-lu-lp":policy.deneva_insert_behavior?"deneva-early-release":"strict-2pl") << "\n";
        std::cout << "workload=" << workload_label
                  << ",request_distribution=" << (paper?"uniform":WorkloadTrace::key_distribution(config))
                  << ",hotspot_data_fraction=" << config.hotspot_data_fraction << ",hotspot_opn_fraction=" << config.hotspot_opn_fraction
                  << ",zipf_theta=" << std::setprecision(17) << config.zipf_theta
                  << ",keys=" << config.key_count << ",trace_txns=" << (paper?0:config.transaction_count)
                  << ",ycsb_insert_behavior=" << (paper?"uniform-40bit":deneva_insert_trace(config)?"deneva":official_ycsb_e(config.kind)?(official_stream?insert_placement_name(config.insert_placement):"hashed-sequence"):"legacy-upsert") << ",key_scale=" << workload_key_scale(config) << ",index_entries_final=" << index->size()
                  << ",ops_per_txn=" << workload_operations_per_transaction(config) << ",range=" << config.range_length
                  << ",seed=" << config.seed << ",ycsb_unique_keys=" << config.ycsb_unique_keys
                  << ",index=" << index_name << ",cc=" << cc_label
                  << ",threads=" << config.threads
                  << ",transactions=" << stats.transactions
                  << ",committed=" << stats.committed
                  << ",aborted=" << stats.aborted
                  << ",operations=" << stats.operations
                  << ",reads=" << stats.reads
                  << ",updates=" << stats.updates
                  << ",inserts=" << stats.inserts
                  << ",range_reads=" << stats.range_reads
                  << ",rows_found=" << stats.rows_found
                  << ",rows_scanned=" << stats.rows_scanned
                  << ",rows_rechecked=" << stats.rows_rechecked
                  << ",lock_acquires=" << stats.lock_acquires
                  << ",lock_conflicts=" << stats.lock_conflicts
                  << ",lock_capacity_aborts=" << stats.lock_capacity_aborts
                  << ",lock_gate_aborts=" << stats.lock_gate_aborts
                  << ",elapsed_ns=" << stats.elapsed_ns
                  << ",rdma_timeouts=" << stats.rdma_timeouts
                  << ",rdma_completion_errors=" << stats.rdma_completion_errors
                  << ",rdma_operations=" << stats.rdma_operations
                  << ",throughput_committed_txn_s=" << stats.throughput()
                  << ",throughput_attempt_txn_s=" << stats.attempt_throughput()
                  << ",checksum=" << stats.checksum
                  << ",rdma_gate_attempts=" << rdma_diag.gate_attempts
                  << ",rdma_gate_retries=" << rdma_diag.gate_retries
                  << ",rdma_gate_aborts=" << rdma_diag.gate_aborts
                  << ",rdma_batches=" << rdma_diag.batches
                  << ",rdma_failure_op=" << rdma_failure.opcode
                  << ",rdma_failure_shard=" << rdma_failure_shard
                  << ",rdma_failure_wr=" << rdma_failure.wr_index
                  << ",rdma_failure_us=" << rdma_failure.elapsed_us
                  << ",rdma_connections=" << active_connections
                  << ",rdma_failure_qp=" << rdma_failure.qp_num
                  << ",hierarchy_bucket_width=" << config.hierarchy_bucket_width
                  << ",lock_errors=" << stats.lock_errors << ",index_errors=" << stats.index_errors
                  << ",lock_release_failures=" << stats.lock_release_failures
                  << ",failed_transactions=" << stats.failed_transactions
                  << ",rdma_failure_status=" << rdma_failure.status
                  << ",rdma_failure_tag=" << static_cast<unsigned>(rdma_failure.tag)
                  << ",rdma_failure_address=" << rdma_failure.remote_address
                  << ",rdma_failure_length=" << rdma_failure.length
                  << ",rdma_failure_sequence=" << rdma_failure.sequence
                  << ",rdma_count_errors=" << rdma_diag.count_errors
                  << ",rdma_last_count_error=" << rdma_diag.last_count_error
                  << ",index_order=" << order
                  << ",rdma_local_errors=" << rdma_diag.local_errors
                  << ",rdma_profile_enabled=" << rdma_diag.profile_enabled
                  << ",rdma_slot_lookup_linear=" << rdma_diag.slot_lookup_linear
                  << ",rdma_lock_calls=" << rdma_diag.lock_calls
                  << ",rdma_cache_hits=" << rdma_diag.cache_hits
                  << ",rdma_io_wait_ns=" << rdma_diag.io_wait_ns
                  << ",rdma_local_gate_wait_ns=" << rdma_diag.local_gate_wait_ns
                  << ",rdma_gate_hold_ns=" << rdma_diag.gate_hold_ns
                  << ",rdma_index_build_ns=" << rdma_diag.index_build_ns
                  << ",rdma_lookup_ns=" << rdma_diag.lookup_ns
                  << ",rdma_slot_checks=" << rdma_diag.slot_checks
                  << ",rdma_sync_calls=" << rdma_diag.sync_calls
                  << ",rdma_sync_ns=" << rdma_diag.sync_ns
                  << ",rdma_read_bytes=" << rdma_diag.read_bytes
                  << ",rdma_write_bytes=" << rdma_diag.write_bytes
                  << ",rdma_txn_wait_ns=" << rdma_diag.txn_wait_ns << "\n";
        for (std::size_t i = 0; i < rdma_diag.phase_calls.size(); ++i)
            std::cout << "rdma_phase=" << i << ",calls=" << rdma_diag.phase_calls[i]
                      << ",ns=" << rdma_diag.phase_ns[i] << "\n";
    }
    if (stats.failed() || stats.rdma_timeouts || stats.rdma_completion_errors || rdma_diag.count_errors || rdma_diag.local_errors) {
        std::cerr << "workload failed; measurement is invalid\n";
        return 3;
    }
    return 0;
}

int rrl::system::standalone::run_workload_cli(int argc, char** argv) {
    try { return run(argc, argv); }
    catch (const std::exception& error) {
        std::cerr << "invalid configuration or setup failure: " << error.what() << "\n";
        return 2;
    }
}
