#include "system/standalone/config.h"

#include "common/config_parse.h"
#include "concurrency_control/lock_manager/remote_lock_manager.h"
#include "../../concurrency_control/hierarchy/dag_hierarchy.h"

#include <algorithm>
#include <arpa/inet.h>
#include <chrono>
#include <cstdint>
#include <limits>
#include <set>
#include <stdexcept>
#include <string>

namespace rrl::system::standalone {

StandaloneRunOptions parse_standalone_options(int argc, char** argv) {
    StandaloneRunOptions options;
    auto& config = options.workload;
    config.deneva_ycsb_insert = true;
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
    auto& griffin_queue = options.griffin_queue;
    auto& griffin_sync_limit = options.griffin_sync_limit;
    auto& rdma_connections = options.rdma_connections;
    auto& csv = options.csv;
    auto& bucket_auto = options.bucket_auto;
    auto& hot_schedule = options.hot_schedule;
    auto& scheduled_hot_key = options.scheduled_hot_key;
    auto& scheduled_hot_transactions = options.scheduled_hot_transactions;
    std::string config_path;
    if ((argc - 1) % 2) throw std::invalid_argument("every option requires a value");
    for (int i = 1; i + 1 < argc; i += 2)
        if (std::string(argv[i]) == "--config") {
            if (!config_path.empty()) throw std::invalid_argument("duplicate --config");
            config_path = argv[i + 1];
        }
    if (!config_path.empty()) load_config(config_path, config, index_name, cc, order,
                                         rdma_host, rdma_port, rdma_connections, bucket_auto, policy, measured, data_port, tree_timeout, griffin_queue, griffin_sync_limit, extra);
    std::set<std::string> seen_options;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string option = argv[i];
        const std::string value = argv[i + 1];
        if (!seen_options.insert(option).second) throw std::invalid_argument("duplicate option: " + option);
        if (option == "--config") continue;
        auto extra_name=option.substr(2);std::replace(extra_name.begin(),extra_name.end(),'-','_');
        const auto extra_fields=extra.fields();
        if(const auto f=extra_fields.find(extra_name);f!=extra_fields.end()) {
            *f->second=parse_unsigned(value,option);continue;
        }
        if (option == "--workload") config.kind = WorkloadTrace::parse_kind(value);
        else if (option == "--index") index_name = value;
        else if(option=="--griffin-paper")policy.griffin_paper=value;
        else if(option=="--griffin-pause-ms"){
            auto n=parse_unsigned(value,option);
            if(n>30)throw std::invalid_argument("paper pause exceeds 30ms");
            policy.griffin_pause_ms=n;
        }
        else if(option=="--griffin-sync-batch-limit")griffin_sync_limit=parse_unsigned(value,option);
        else if(option=="--griffin-queue-capacity")griffin_queue=parse_unsigned(value,option);
        else if (option == "--cc") cc = value;
        else if (option == "--latency-histogram") {
            if (value.empty()) throw std::invalid_argument("latency-histogram: expected nonempty path");
            policy.histogram_path = value; measured = true;
        }
        else if(option=="--hierarchy-index-paths" || option=="--hierarchy-read-path") {
            const auto n=parse_unsigned(value,option);
            if(option=="--hierarchy-index-paths")policy.hierarchy_index_paths=n;
            else policy.hierarchy_read_path=n;
            measured=true;
        }
        else if(option=="--hierarchy-escalation-threshold" || option=="--hierarchy-deescalate-after") {
            const auto n=parse_unsigned(value,option);
            if(option=="--hierarchy-escalation-threshold")policy.hierarchy_escalation_threshold=n;
            else policy.hierarchy_deescalate_after=n;
            measured=true;
        }
        else if(option=="--stream-batch" || option=="--stream-filter" ||
                option=="--kvl-instant" || option=="--ppl-legacy-batch") {
            if(value!="0" && value!="1") throw std::invalid_argument("ablation flag must be 0 or 1");
            if(option=="--stream-batch")policy.stream_batch=value=="1";
            if(option=="--stream-filter")policy.stream_filter=value=="1";
            if(option=="--kvl-instant")policy.kvl_instant=value=="1";
            if(option=="--ppl-legacy-batch")policy.ppl_legacy_batch=value=="1";
            measured=true;
        }
        else if(option=="--insert-distribution") {
            if(!parse_insert_placement(value,config.insert_placement))
                throw std::invalid_argument("insert-distribution must be hashed-sequence, hot-unique, hot-unique-legacy or hot-duplicate");
        }
        else if(option=="--ycsb-insert-behavior") {
            if(value!="deneva" && value!="legacy-upsert")throw std::invalid_argument("ycsb-insert-behavior must be deneva or legacy-upsert");
            config.deneva_ycsb_insert=value=="deneva";
        }
        else if(option=="--hierarchy-behavior") {
            if(value!="strict" && value!="deneva")throw std::invalid_argument("hierarchy-behavior must be strict or deneva");
            policy.deneva_insert_behavior=value=="deneva";measured=true;
        }
        else if(option=="--hierarchy-layout") {
            if(value!="leaf" && value!="bucket" && value!="dag" && value!="separator")throw std::invalid_argument("hierarchy-layout must be leaf, bucket, dag or separator");
            policy.leaf_hierarchy=value=="leaf";policy.dag_hierarchy=value=="dag";policy.separator_hierarchy=value=="separator";measured=true;
        }
        else if (option == "--rdma-lock-slots-per-shard") {
            const auto slots=parse_unsigned(value,option);
            (void)remote_lock_layout(slots);policy.rdma_lock_slots_per_shard=slots;
        }
        else if (option == "--native-object-locks") {
            const auto enabled = parse_unsigned(value, option);
            if (enabled > 1) throw std::invalid_argument("native-object-locks must be 0 or 1");
            policy.native_object_locks = enabled != 0; measured = true;
        }
        else if (option == "--retry-backoff") {
            if(value!="off" && value!="adaptive")throw std::invalid_argument("retry-backoff must be off or adaptive");
            policy.retry_backoff=value;measured=true;
        }
        else if (option == "--record-lock-table") {
            if(value!="auto" && value!="generic" && value!="compact")throw std::invalid_argument("record-lock-table must be auto, generic or compact");
            policy.record_lock_table=value;measured=true;
        }
        else if (option == "--hierarchy-lock-table") {
            if(value!="auto" && value!="generic" && value!="compact")throw std::invalid_argument("hierarchy-lock-table must be auto, generic or compact");
            policy.hierarchy_lock_table=value;measured=true;
        }
        else if (option == "--hierarchy-latency" || option == "--hierarchy-statistics" || option == "--hierarchy-implicit-root" || option == "--hierarchy-padded") {
            if(value!="0" && value!="1")throw std::invalid_argument(option+" must be 0 or 1");
            if(option=="--hierarchy-latency")policy.hierarchy_latency=value=="1";
            else if(option=="--hierarchy-statistics")policy.hierarchy_statistics=value=="1";
            else if(option=="--hierarchy-implicit-root") {policy.hierarchy_implicit_root=value=="1";policy.hierarchy_implicit_root_explicit=true;}
            else {policy.hierarchy_padded=value=="1";policy.hierarchy_padded_explicit=true;}
            measured=true;
        }
        else if (option == "--precision-lock-table") {
            if(value!="auto" && value!="generic" && value!="compact" && value!="stream-slots" && value!="stream-serial")throw std::invalid_argument("precision-lock-table must be auto, generic, stream-slots, stream-serial or compact");
            policy.precision_lock_table=value;measured=true;
        }
        else if (option == "--precision-latency" || option == "--precision-statistics") {
            if(value!="0" && value!="1")throw std::invalid_argument(option+" must be 0 or 1");
            if(option=="--precision-latency")policy.precision_latency=value=="1";else policy.precision_statistics=value=="1";
            measured=true;
        }
        else if (option == "--exact-lock-table") {
            if(value!="auto" && value!="generic" && value!="compact")throw std::invalid_argument("exact-lock-table must be auto, generic or compact");
            policy.exact_lock_table=value;measured=true;
        }
        else if (option == "--exact-latency" || option == "--exact-statistics") {
            if(value!="0" && value!="1")throw std::invalid_argument(option+" must be 0 or 1");
            if(option=="--exact-latency")policy.exact_latency=value=="1";else policy.exact_statistics=value=="1";
            measured=true;
        }
        else if (option == "--key-lock-table") {
            if(value!="auto" && value!="generic" && value!="compact")throw std::invalid_argument("key-lock-table must be auto, generic or compact");
            policy.key_lock_table=value;measured=true;
        }
        else if (option == "--stream-key-slots") {
            if(value!="0" && value!="1")throw std::invalid_argument("stream-key-slots must be 0 or 1");
            policy.stream_key_slots=value=="1";
        }
        else if (option == "--named-fast-locks") {
            if(value!="0" && value!="1")throw std::invalid_argument("named-fast-locks must be 0 or 1");
            policy.named_fast_locks=value=="1";measured=true;
        }
        else if (option == "--key-latency" || option == "--key-statistics") {
            if(value!="0" && value!="1")throw std::invalid_argument(option+" must be 0 or 1");
            if(option=="--key-latency")policy.key_latency=value=="1";else policy.key_statistics=value=="1";
            measured=true;
        }
        else if (option == "--record-latency") {
            if(value!="0" && value!="1")throw std::invalid_argument("record-latency must be 0 or 1");
            policy.record_latency=value=="1";measured=true;
        }
        else if (option == "--record-statistics") {
            if(value!="0" && value!="1")throw std::invalid_argument("record-statistics must be 0 or 1");
            policy.record_statistics=value=="1";measured=true;
        }
        else if (option == "--hot-schedule") {
            const auto enabled=parse_unsigned(value,option);
            if(enabled>1)throw std::invalid_argument("hot-schedule must be 0 or 1");
            hot_schedule=enabled!=0;measured=true;
        }
        else if (option == "--wait-policy") { policy.wait_policy = parse_wait_policy(value); measured = true; }
        else if (option == "--lock-budget") { policy.lock_budget = parse_unsigned(value,option); measured = true; }
        else if (option == "--max-attempts") { policy.max_attempts = parse_unsigned(value,option); measured = true; }
        else if (option == "--wait-timeout-ms") { policy.wait_timeout_ms = parse_unsigned(value,option); measured = true; }
        else if (option == "--execution-mode") {
            if(value!="threads" && value!="coroutines")throw std::invalid_argument("execution-mode must be threads or coroutines");
            policy.use_coroutines=value=="coroutines";measured=true;
        }
        else if (option == "--coroutines") {policy.coroutines=parse_unsigned(value,option);measured=true;}
        else if (option == "--coroutine-stack-bytes") {policy.coroutine_stack_bytes=parse_unsigned(value,option);measured=true;}
        else if (option == "--warmup") {policy.warmup_seconds=parse_unsigned(value,option);measured=true;}
        else if (option == "--txn-state-port") {
            const auto n=parse_unsigned(value,option);
            if(!n || n>65535)throw std::invalid_argument("txn-state-port bounds");
            policy.txn_state_port=static_cast<std::uint16_t>(n);measured=true;
        }
        else if (option == "--coordinator-port") {
            const auto n = parse_unsigned(value,option);
            if (!n || n > 65535) throw std::invalid_argument("coordinator-port must be 1..65535");
            policy.coordinator_port = static_cast<std::uint16_t>(n); measured = true;
        }
        else if (option == "--latency") {
            const auto n = parse_unsigned(value,option);
            if (n > 1) throw std::invalid_argument("latency must be 0 or 1");
            if (n) measured = true;
        }
        else if (option == "--keys") config.key_count = parse_unsigned(value, option);
        else if (option == "--txns") config.transaction_count = parse_unsigned(value, option);
        else if (option == "--ops") config.operations_per_transaction = parse_unsigned(value, option);
        else if (option == "--ycsb-unique-keys") {
            const auto n = parse_unsigned(value,option);
            if (n > 1) throw std::invalid_argument("ycsb-unique-keys must be 0 or 1");
            config.ycsb_unique_keys = n != 0;
        }
        else if (option == "--range" || option == "--maxscanlength" || option == "--max-scan-length")
            config.range_length = parse_unsigned(value, option);
        else if (option == "--bucket") {
            if (value == "auto") bucket_auto = true;
            else { config.hierarchy_bucket_width = parse_unsigned(value, option); bucket_auto = false; }
        }
        else if (option == "--rdma-lock-only") {
            auto n=parse_unsigned(value,option);if(n>1)throw std::invalid_argument("rdma-lock-only must be 0 or 1");
            lock_only=n!=0;
        }
        else if (option == "--data-port") {
            auto n=parse_unsigned(value,option);if(!n || n>65535)throw std::invalid_argument("data-port bounds");
            data_port=static_cast<std::uint16_t>(n);
        }
        else if (option == "--tree-latch-timeout-ms") tree_timeout=parse_unsigned(value,option);
        else if (option == "--rdma-host") rdma_host = value;
        else if (option == "--rdma-port") {
            const auto parsed = parse_unsigned(value, option);
            if (parsed == 0 || parsed > 65535) throw std::invalid_argument("port must be 1..65535");
            rdma_port = static_cast<std::uint16_t>(parsed);
        }
        else if (option == "--threads") config.threads = parse_unsigned(value, option);
        else if (option == "--rdma-connections") rdma_connections = parse_unsigned(value, option);
        else if (option == "--hierarchy-diagnostics") {
            const auto enabled = parse_unsigned(value, option);
            if (enabled > 1) throw std::invalid_argument("hierarchy-diagnostics must be 0 or 1");
            config.hierarchy_diagnostics = enabled != 0;
        }
        else if (option == "--duration") config.duration_seconds = parse_unsigned(value, option);
        else if (option == "--seed") config.seed = parse_unsigned(value, option);
        else if (option == "--zipf") config.zipf_theta = parse_real(value, option);
        else if (option == "--request-distribution") config.request_distribution=value;
        else if (option == "--scan-proportion") {
            const double fraction = parse_real(value, option);
            if (!(fraction > 0.0 && fraction < 1.0))
                throw std::invalid_argument("scan-proportion must be in (0,1)");
            config.scan_proportion = fraction;
            config.insert_proportion = 1.0 - fraction;
        }
        else if (option == "--hotspot-data-fraction") config.hotspot_data_fraction=parse_real(value,option);
        else if (option == "--hotspot-opn-fraction") config.hotspot_opn_fraction=parse_real(value,option);
        else if (option == "--items") config.tpcc_items_per_order = parse_unsigned(value, option);
        else if (option == "--order") order = parse_unsigned(value, option);
        else if (option == "--format") {
            if (value != "csv" && value != "text") throw std::invalid_argument("format must be csv or text");
            csv = value == "csv";
        } else throw std::invalid_argument("unknown option: " + option);
    }

    if(cc=="citron-native" || cc=="citron-no-wait"){
        if(!official_ycsb_e(config.kind) || policy.txn_state_port || !policy.coordinator_host.empty() ||
           (cc=="citron-native" && seen_options.count("--wait-policy")))
            throw std::invalid_argument("Citron variants require local YCSB-E. Native owns the wait policy, omit --wait-policy");
        options.citron_variant=cc;
        cc="citron";
        if(!seen_options.count("--execution-mode"))policy.use_coroutines=false;
    }
    if(!extra.citron_starvation_us || extra.citron_starvation_us>1000000)
        throw std::invalid_argument("citron-starvation-us must be in 1..1000000");
    if(extra.citron_tree_height>((cc=="citron" && official_ycsb_e(config.kind))?15u:10u) || !extra.citron_k || extra.citron_k>2 || !extra.citron_m || extra.citron_m>16 ||
       !extra.citron_wait_us || extra.citron_wait_us>1000000 || extra.rolex_hugepages>1 ||
       !extra.rolex_segment_keys || extra.rolex_segment_keys>16777216 || extra.rolex_epsilon>16777216)
        throw std::invalid_argument("Citron/ROLEX geometry bounds");
    if((cc=="citron" || cc=="rdma-citron") && (policy.wait_policy!=WaitPolicy::NoWait || policy.use_coroutines ||
       policy.coordinator_port || policy.leaf_hierarchy || policy.dag_hierarchy || policy.separator_hierarchy ||
       (cc=="citron" && lock_only)))
        throw std::invalid_argument("Citron requires no-wait and thread execution; rdma-citron lock-only uses the remote lock tree");
    if(index_name=="rolex" && (policy.leaf_hierarchy || policy.separator_hierarchy))
        throw std::invalid_argument("ROLEX does not expose B+ tree physical hierarchy metadata");
    if(index_name=="rolex" || index_name=="rolex-rdma")measured=true;
    if (index_name == "btree_latch_coupling") index_name = "v2";
    if (index_name == "btree_single") index_name = "v1";
    if (cc=="deneva-lock-free" && (index_name!="v2" || !official_ycsb_e(config.kind) ||
        !config.duration_seconds || policy.coroutines!=1 || policy.use_coroutines ||
        policy.coordinator_port || !policy.coordinator_host.empty() || policy.txn_state_port ||
        policy.wait_policy!=WaitPolicy::NoWait || lock_only))
        throw std::invalid_argument("deneva-lock-free requires standalone timed v2 YCSB-E, threads and no-wait");
    if (cc=="deneva-lock-free") measured=true;
    if (cc=="deneva-middle") cc="deneva-middle-range-lock";
    if ((cc=="deneva-adaptive-range-lock" || cc=="deneva-adaptive-gap") && (policy.wait_policy!=WaitPolicy::NoWait || !config.duration_seconds))
        throw std::invalid_argument("Adaptive requires timed no-wait YCSB-E");
    if (cc=="deneva-middle-range-lock" || (cc=="deneva-adaptive-range-lock" || cc=="deneva-adaptive-gap")) {
        if (index_name!="v2" || !official_ycsb_e(config.kind) || policy.coroutines!=1 ||
            policy.coordinator_port || policy.txn_state_port || lock_only)
            throw std::invalid_argument("Deneva Middle requires standalone v2 YCSB-E, one context");
        measured=true;
    }
    if (cc == "record-level-strict-2pl") cc = "record-2pl";
    if(cc=="griffin-ppl"){
        policy.griffin_ppl=true;
        cc="griffin";
        if(policy.coroutines!=1 || (!official_ycsb_e(config.kind) && policy.griffin_paper.empty()))
            throw std::invalid_argument("Griffin-PPL requires single-operation YCSB-E or paper mode");
        policy.use_coroutines=false;
    }
    if(policy.griffin_pause_ms && policy.griffin_paper!="e")
        throw std::invalid_argument("paper pause requires --griffin-paper e");
    if(!policy.griffin_paper.empty()){
        const auto& mode=policy.griffin_paper;
        if((mode!="a" && mode!="e" && mode!="scan" && mode!="insert" && mode!="ppl-heavy" && mode!="ppl-a") ||
           index_name!="griffin" || (cc!="griffin" && cc!="bw-rescan") ||
           !config.duration_seconds || policy.coroutines!=1 || hot_schedule)
            throw std::invalid_argument("paper: --index griffin --cc griffin|bw-rescan --griffin-paper a|e|scan|insert|ppl-a|ppl-heavy --duration N");
        policy.bw_rescan=cc=="bw-rescan";
        if(policy.bw_rescan)cc="griffin"; // shared driver, separate reported algorithm
        config.kind=WorkloadKind::YcsbA;
        config.key_count=100000;
        config.operations_per_transaction=1;
        config.transaction_count=config.threads;
        config.range_length=100;
        config.zipf_theta=0;
        policy.max_attempts=1;
        policy.use_coroutines=false;
        measured=true;
    }
    if(cc=="record-2pl" && !measured){policy.max_attempts=1;policy.use_coroutines=false;measured=true;}
    const bool classic_key=cc=="next-key" || cc=="gap-lock" || cc=="prior-key";
    const bool composite_key=cc=="lomet-krl" || cc=="graefe-modes";
    const bool key_range_protocol=classic_key || composite_key;
    if(key_range_protocol && !measured){policy.max_attempts=1;policy.use_coroutines=false;measured=true;}
    if(composite_key && (index_name=="rdma" || index_name=="rolex-rdma" ||
       !policy.coordinator_host.empty() || policy.txn_state_port))
        throw std::invalid_argument("lomet-krl/graefe-modes require the local in-process lock table");
    if(cc=="hierarchical" && !measured && !config.hierarchy_diagnostics){policy.max_attempts=1;policy.use_coroutines=false;measured=true;}
    if(cc=="hierarchical" && !policy.hierarchy_implicit_root_explicit)
        policy.hierarchy_implicit_root=policy.wait_policy!=WaitPolicy::WoundWait;
    if(cc=="hierarchical" && !policy.hierarchy_padded_explicit)
        policy.hierarchy_padded=policy.wait_policy!=WaitPolicy::WoundWait;
    if(policy.hierarchy_lock_table!="auto" && cc!="hierarchical")throw std::invalid_argument("hierarchy-lock-table requires local hierarchical protocol");
    if(policy.exact_lock_table!="auto" && cc!="exact-range")throw std::invalid_argument("exact-lock-table requires local exact-range");
    if(policy.key_lock_table!="auto" && !key_range_protocol && cc!="aries-kvl")
        throw std::invalid_argument("key-lock-table requires a local key-range protocol");
    if(hot_schedule && (cc!="record-2pl" || policy.use_coroutines || config.threads<2 || config.duration_seconds))
        throw std::invalid_argument("hot-schedule requires finite local record-2pl with at least two OS threads");
    if(policy.record_lock_table!="auto" && cc!="record-2pl")
        throw std::invalid_argument("record-lock-table is for local record-2pl only");
    const std::set<std::string> protocols{"deneva-lock-free","deneva-adaptive-range-lock","deneva-adaptive-gap","none", "record-2pl", "gap-lock", "next-key", "prior-key", "lomet-krl", "graefe-modes", "hierarchical", "predicate", "exact-range", "citron", "rdma-citron", "rdma-next-key", "rdma-prior-key", "rdma-hierarchical", "rdma-predicate", "rdma-exact-range", "rdma-record-2pl", "rdma-gap-lock", "precision-lock", "griffin", "griffin-pl", "rdma-precision-lock", "rdma-griffin-pl", "aries-kvl", "leaf-range-kvl", "deneva-single-range-lock", "deneva-middle-range-lock", "deneva-double-range-lock", "deneva-single-leaf-range-kvl", "deneva-double-leaf-range-kvl"};
    if (index_name=="rolex-upstream" || index_name=="rolex-one-sided") {
        if (cc!="none" || !official_ycsb_e(config.kind) || policy.coroutines!=1 ||
            !policy.coordinator_host.empty() || policy.txn_state_port || policy.wait_policy!=WaitPolicy::NoWait)
            throw std::invalid_argument("ROLEX requires ycsb-e, cc none, no-wait, one context/thread");
        measured=true;
    }
    if (index_name != "rolex-one-sided" && index_name != "rolex-upstream" && index_name != "v1" && index_name != "v2" && index_name != "blink" && index_name != "griffin" && index_name != "rolex" && index_name != "rdma" && index_name != "rolex-rdma") throw std::invalid_argument("unknown index: " + index_name);
    if(index_name=="griffin" && cc!="griffin" && cc!="griffin-pl")
        throw std::invalid_argument("index griffin requires cc griffin; griffin-pl remains a compatibility alias");
    if(cc=="griffin" && index_name!="griffin")
        throw std::invalid_argument("cc griffin is the Griffin prototype path and requires --index griffin");
    if(policy.deneva_insert_behavior && (!policy.leaf_hierarchy || policy.separator_hierarchy || cc!="rdma-hierarchical" || index_name!="rdma" || !policy.txn_state_port))throw std::invalid_argument("deneva behavior requires native RDMA leaf hierarchy");
    if(policy.native_object_locks && (cc!="rdma-record-2pl" || index_name!="rdma" || !policy.txn_state_port || policy.leaf_hierarchy))
        throw std::invalid_argument("native object locks require rdma-record-2pl, shared RDMA data, native txn state, and no leaf hierarchy");
    if((policy.leaf_hierarchy || policy.dag_hierarchy || policy.separator_hierarchy) && cc!="hierarchical" && cc!="rdma-hierarchical")throw std::invalid_argument("hierarchy layout requires hierarchical protocol");
    if((policy.leaf_hierarchy || policy.dag_hierarchy || policy.separator_hierarchy) && policy.coordinator_port)throw std::invalid_argument("hierarchy layout requires local or native coordination");
    if((policy.hierarchy_escalation_threshold || policy.hierarchy_deescalate_after) &&
       ((cc!="hierarchical" && cc!="rdma-hierarchical") || policy.leaf_hierarchy || policy.separator_hierarchy || policy.dag_hierarchy ||
        policy.coordinator_port || policy.hierarchy_escalation_threshold>1048576 || policy.hierarchy_deescalate_after>1048576))
        throw std::invalid_argument("granularity conversion requires fixed buckets with local/native RDMA state and bounded thresholds");
    if (!protocols.count(cc)) throw std::invalid_argument("unknown cc: " + cc);
    if (cc == "aries-kvl" || cc == "leaf-range-kvl" || cc == "deneva-single-range-lock" || cc == "deneva-double-range-lock" || cc == "deneva-single-leaf-range-kvl" || cc == "deneva-double-leaf-range-kvl" || cc == "precision-lock" || cc == "griffin" || cc == "griffin-pl" || cc == "rdma-precision-lock" || cc == "rdma-griffin-pl" || cc == "predicate" || cc == "rdma-predicate" || cc == "exact-range" || cc == "rdma-exact-range" || cc == "citron" || cc == "rdma-citron" || policy.warmup_seconds || policy.coroutines>1) measured = true;
    if(!policy.coroutines || policy.coroutines>4096 || config.threads>4096/policy.coroutines ||
       policy.coroutine_stack_bytes<65536 || policy.coroutine_stack_bytes>16777216 || policy.warmup_seconds>600000)
        throw std::invalid_argument("runtime geometry bounds");
    if(!policy.use_coroutines && policy.coroutines!=1)
        throw std::invalid_argument("threads execution requires --coroutines 1");
    if(policy.txn_state_port && (cc.rfind("rdma-",0)!=0 || policy.coordinator_port))
        throw std::invalid_argument("native RDMA state requires rdma protocol and excludes TCP coordinator");
    if(policy.coroutines>1 && policy.coordinator_port)
        throw std::invalid_argument("coroutines require local or native RDMA state; TCP is compatibility only");
    if(cc.rfind("rdma-",0)==0 && index_name!="rdma" && index_name!="rolex-rdma" && !lock_only)
        throw std::invalid_argument("RDMA experiments require --index rdma and shared data; historical lock-service microbenchmarks require explicit --rdma-lock-only 1");
    if(lock_only && (index_name=="rdma" || cc.rfind("rdma-",0)!=0))
        throw std::invalid_argument("rdma-lock-only is only for local-index/remote-lock microbenchmarks");
    if(index_name=="rdma") {
        if(cc.rfind("rdma-",0)!=0 || !data_port || (!policy.coordinator_port && !policy.txn_state_port) || !tree_timeout || tree_timeout>600000)
            throw std::invalid_argument("shared RDMA index requires rdma protocol, data-port, txn-state-port (or legacy coordinator-port) and bounded tree timeout");
        measured=true;
    } else if(index_name=="rolex-rdma" || index_name=="rolex-one-sided") {
        if(!data_port || !tree_timeout || tree_timeout>600000)
            throw std::invalid_argument("remote ROLEX requires data-port and bounded timeout");
        measured=true;
    } else if(data_port) throw std::invalid_argument("data-port requires --index rdma");
    if (!policy.max_attempts || !policy.wait_timeout_ms || policy.wait_timeout_ms > 600000 || !policy.lock_budget || policy.lock_budget > 1048576)
        throw std::invalid_argument("invalid max-attempts, wait-timeout-ms (1..600000) or lock-budget (1..1048576)");
    if (measured && cc == "none" && policy.wait_policy!=WaitPolicy::NoWait) throw std::invalid_argument("wait-policy/latency requires a lock protocol");
    if (measured && config.hierarchy_diagnostics) throw std::invalid_argument("legacy hierarchy diagnostics are separate from latency mode");
    if (measured && cc.rfind("rdma-",0) == 0) {
        const bool citron_lock_only = cc == "rdma-citron" && lock_only;
        if (!citron_lock_only && !policy.coordinator_port && !policy.txn_state_port) throw std::invalid_argument("RDMA policy requires --txn-state-port or explicit legacy --coordinator-port");
        if (!citron_lock_only) policy.coordinator_host = rdma_host;
    }
    if (bucket_auto) config.hierarchy_bucket_width = auto_bucket_width(config.kind);
    if(policy.dag_hierarchy) {
        if(bucket_auto)throw std::invalid_argument("DAG topology requires explicit numeric bucket width");
        detail::check_dag_geometry(config.hierarchy_bucket_width,policy.hierarchy_index_paths,policy.hierarchy_read_path);
    } else if(policy.hierarchy_index_paths!=2 || policy.hierarchy_read_path)
        throw std::invalid_argument("index paths/read path require DAG layout");
    if (!config.key_count || !config.transaction_count || !config.operations_per_transaction ||
        !config.threads || (is_ycsb_e(config.kind) && !config.range_length) || !config.hierarchy_bucket_width ||
        !config.tpcc_items_per_order || order < 3 || config.zipf_theta < 0)
        throw std::invalid_argument("sizes/threads/bucket/items must be positive, order >= 3, zipf >= 0");
    if (index_name == "v1" && config.threads != 1)
        throw std::invalid_argument("v1 requires exactly one thread for every cc");
    const auto max = std::numeric_limits<idx_key_t>::max();
    if (config.key_count > max - config.range_length)
        throw std::invalid_argument("key/range arithmetic overflows");
    if ((config.kind == WorkloadKind::TpccPayment || config.kind == WorkloadKind::TpccNewOrder) &&
        (config.key_count > (max - 2030000) / 30000 ||
         config.key_count > (max - 4000000) / config.key_count))
        throw std::invalid_argument("TPC-C key arithmetic overflows");
    const auto available = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::steady_clock::time_point::max() - std::chrono::steady_clock::now()).count();
    if (config.duration_seconds >= static_cast<std::uint64_t>(available))
        throw std::invalid_argument("duration overflows steady clock");
    in_addr address{};
    if (::inet_pton(AF_INET, rdma_host.c_str(), &address) != 1)
        throw std::invalid_argument("rdma-host must be an IPv4 address");

    extra.griffin_queue = griffin_queue;
    extra.griffin_sync_limit = griffin_sync_limit;
    return options;
}

}  // namespace rrl::system::standalone
