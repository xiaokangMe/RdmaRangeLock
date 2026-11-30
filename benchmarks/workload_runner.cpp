#include "txn/workload.h"
#include "txn/record_workload.h"
#include "lock/record_lock_table.h"
#include "lock/hierarchy_lock_table.h"
#include "index/griffin.h"
#include "index/rolex.h"
#include "index/rolex_rdma.h"
// ROLEX declarations are dependency-free; definitions are linked only when enabled.
#include "citron/citron_lock_manager.h"
#include "lock/remote_lock_manager.h"
#include "lock/object_lock_manager.h"
#include "../src/txn/leaf_hierarchy.h"
#include "../src/txn/dag_hierarchy.h"
#include "common/config_parse.h"
#include "txn/shared_dataset.h"

#include <algorithm>
#include <cstdint>
#include <chrono>
#include <limits>
#include <fstream>
#include <initializer_list>
#include <iostream>
#include <iomanip>
#include <set>
#include <stdexcept>
#include <arpa/inet.h>
#include <string>

using namespace rrl;

namespace {

// Bucket width policy for v6, measured rather than guessed: see
// docs/notes/v6-bucket-width-2026-11-01.md. A range scan wants a wide bucket so
// one lock covers many rows; every point-write workload measured so far wants a
// narrow bucket so unrelated keys do not share a lock. The TPC-C workloads were
// swept as well and follow the point-write case, not the middle value.
std::size_t auto_bucket_width(WorkloadKind kind) {
    switch (kind) {
        case WorkloadKind::YcsbE:
        case WorkloadKind::YcsbESkew: return 256;
        case WorkloadKind::YcsbA:
        case WorkloadKind::YcsbB:
        case WorkloadKind::TpccPayment:
        case WorkloadKind::TpccNewOrder:
        default: return 16;
    }
}

// RDMA connection policy, measured rather than assumed. A connection owns one
// QP, one completion queue and one scratch buffer, so it can serve exactly one
// thread at a time; extra connections only add more callers racing for the same
// 16 remote gates. On the loopback pair (2,000-3,000 transactions per point,
// docs/notes/rdma-connection-policy-2026-11-01.md) two connections beat
// one-per-thread by 2.17x at t=8 and 2.56x at t=16, and were within 10% of the
// best point at t=4. The published matrix therefore uses min(threads, 2) unless
// --rdma-connections overrides it.
constexpr std::size_t kDefaultRdmaConnections = 2;

std::size_t resolve_connection_count(std::size_t threads, std::size_t requested) {
    if (requested != 0) return std::max<std::size_t>(1, requested);
    return std::max<std::size_t>(1, std::min<std::size_t>(threads, kDefaultRdmaConnections));
}

int derive_citron_tree_height(std::uint64_t keys) {
    std::uint64_t units = 64;
    int height = 0;
    while (units < keys + 64 && height < 15) {
        units *= 4;
        ++height;
    }
    return std::max(1, height);
}

struct IntegrationOptions {
    std::size_t citron_tree_height{0},citron_k{2},citron_m{4},citron_wait_us{50};
    std::size_t rolex_epsilon{32},rolex_segment_keys{2048},rolex_arena_leaves{0},rolex_hugepages{0};
    std::map<std::string,std::size_t*> fields() {
        return {{"citron_tree_height",&citron_tree_height},{"citron_k",&citron_k},
            {"citron_m",&citron_m},{"citron_wait_us",&citron_wait_us},
            {"rolex_epsilon",&rolex_epsilon},{"rolex_segment_keys",&rolex_segment_keys},
            {"rolex_arena_leaves",&rolex_arena_leaves},{"rolex_hugepages",&rolex_hugepages}};
    }
};

void load_config(const std::string& path, WorkloadConfig& config,
                 std::string& index_name, std::string& cc, std::size_t& order,
                 std::string& host, std::uint16_t& port, std::size_t& connections,
                 bool& bucket_auto, PolicyRunConfig& policy, bool& measured,
                 std::uint16_t& data_port, std::size_t& tree_timeout, std::size_t& griffin_queue, std::size_t& griffin_sync_limit, IntegrationOptions& extra) {
    std::ifstream input(path);
    if (!input) throw std::invalid_argument("failed to read config: " + path);
    const std::string text((std::istreambuf_iterator<char>(input)), {});
    const auto values = FlatConfigParser(text).parse();
    const std::set<std::string> metadata{"version", "lock_kind", "range_reads", "transport",
        "key_type", "duplicate_keys", "range_semantics", "record_lock", "gap_lock", "name", "tree_pages", "tree_records"};
    const std::map<std::string, std::size_t*> integers{
        {"key_count", &config.key_count}, {"keys", &config.key_count},
        {"transaction_count", &config.transaction_count}, {"transactions", &config.transaction_count},
        {"operations_per_transaction", &config.operations_per_transaction}, {"operations", &config.operations_per_transaction},
        {"range_length", &config.range_length}, {"range", &config.range_length},
        {"threads", &config.threads}, {"duration", &config.duration_seconds}, {"duration_seconds", &config.duration_seconds},
        {"hierarchy_bucket_width", &config.hierarchy_bucket_width}, {"bucket", &config.hierarchy_bucket_width},
        {"tpcc_items_per_order", &config.tpcc_items_per_order}, {"items", &config.tpcc_items_per_order},
        {"griffin_sync_batch_limit", &griffin_sync_limit}, {"griffin_queue_capacity", &griffin_queue}, {"coroutines", &policy.coroutines}, {"coroutine_stack_bytes", &policy.coroutine_stack_bytes},
        {"warmup_seconds", &policy.warmup_seconds}, {"tree_latch_timeout_ms", &tree_timeout}, {"seed", &config.seed}, {"order", &order}, {"rdma_connections", &connections}};
    std::set<std::size_t*> assigned;
    bool zipf_seen = false, port_seen = false, distribution_seen = false;
    std::set<std::string> hotspot_seen;
    for (const auto& entry : values) {
        const auto& key = entry.first;
        const auto& value = entry.second;
        if (metadata.count(key)) continue;
        const auto extra_fields=extra.fields();
        if(const auto f=extra_fields.find(key);f!=extra_fields.end()) {
            if(value.kind!=ConfigScalar::Number)throw std::invalid_argument(key+": expected integer");
            *f->second=parse_unsigned(value.text,key);continue;
        }
        const auto number = integers.find(key);
        if (number != integers.end()) {
            if (!assigned.insert(number->second).second) throw std::invalid_argument("duplicate aliases: " + key);
            if ((key == "bucket" || key == "hierarchy_bucket_width") &&
                value.kind == ConfigScalar::String && value.text == "auto") { bucket_auto = true; continue; }
            if (value.kind != ConfigScalar::Number) throw std::invalid_argument(key + ": expected number");
            *number->second = parse_unsigned(value.text, key);
        } else if (key == "execution_mode") {
            if(value.kind!=ConfigScalar::String || (value.text!="threads" && value.text!="coroutines"))
                throw std::invalid_argument("execution_mode must be threads or coroutines");
            policy.use_coroutines=value.text=="coroutines";measured=true;
        } else if (key == "data_port") {
            if(value.kind!=ConfigScalar::Number)throw std::invalid_argument("data_port expected number");
            const auto n=parse_unsigned(value.text,key);
            if(!n || n>65535)throw std::invalid_argument("data_port bounds");
            data_port=static_cast<std::uint16_t>(n);
        } else if (key == "txn_state_port") {
            if(value.kind!=ConfigScalar::Number)throw std::invalid_argument("txn_state_port expected number");
            const auto n=parse_unsigned(value.text,key);
            if(!n || n>65535)throw std::invalid_argument("txn_state_port bounds");
            policy.txn_state_port=static_cast<std::uint16_t>(n);measured=true;
        } else if (key == "latency_histogram") {
            if (value.kind != ConfigScalar::String || value.text.empty()) throw std::invalid_argument("latency_histogram: expected nonempty path");
            policy.histogram_path = value.text; measured = true;
        } else if (key == "retry_backoff") {
            if(value.kind!=ConfigScalar::String || (value.text!="off" && value.text!="adaptive"))
                throw std::invalid_argument("retry_backoff must be off or adaptive");
            policy.retry_backoff=value.text;measured=true;
        } else if (key == "record_lock_table") {
            if(value.kind!=ConfigScalar::String || (value.text!="auto" && value.text!="generic" && value.text!="compact"))
                throw std::invalid_argument("record_lock_table must be auto, generic or compact");
            policy.record_lock_table=value.text;measured=true;
        } else if (key == "hierarchy_lock_table") {
            if(value.kind!=ConfigScalar::String || (value.text!="auto" && value.text!="generic" && value.text!="compact"))
                throw std::invalid_argument("hierarchy_lock_table must be auto, generic or compact");
            policy.hierarchy_lock_table=value.text;measured=true;
        } else if (key == "hierarchy_latency" || key == "hierarchy_statistics" || key == "hierarchy_implicit_root" || key == "hierarchy_padded") {
            if(value.kind!=ConfigScalar::Number || (value.text!="0" && value.text!="1"))throw std::invalid_argument(key+" must be 0 or 1");
            if(key=="hierarchy_latency")policy.hierarchy_latency=value.text=="1";
            else if(key=="hierarchy_statistics")policy.hierarchy_statistics=value.text=="1";
            else if(key=="hierarchy_implicit_root") {policy.hierarchy_implicit_root=value.text=="1";policy.hierarchy_implicit_root_explicit=true;}
            else {policy.hierarchy_padded=value.text=="1";policy.hierarchy_padded_explicit=true;}
            measured=true;
        } else if (key == "precision_lock_table") {
            if(value.kind!=ConfigScalar::String || (value.text!="auto" && value.text!="generic" && value.text!="compact"))
                throw std::invalid_argument("precision_lock_table must be auto, generic or compact");
            policy.precision_lock_table=value.text;measured=true;
        } else if (key == "precision_latency" || key == "precision_statistics") {
            if(value.kind!=ConfigScalar::Number || (value.text!="0" && value.text!="1"))throw std::invalid_argument(key+" must be 0 or 1");
            if(key=="precision_latency")policy.precision_latency=value.text=="1";else policy.precision_statistics=value.text=="1";
            measured=true;
        } else if (key == "exact_lock_table") {
            if(value.kind!=ConfigScalar::String || (value.text!="auto" && value.text!="generic" && value.text!="compact"))
                throw std::invalid_argument("exact_lock_table must be auto, generic or compact");
            policy.exact_lock_table=value.text;measured=true;
        } else if (key == "exact_latency" || key == "exact_statistics") {
            if(value.kind!=ConfigScalar::Number || (value.text!="0" && value.text!="1"))throw std::invalid_argument(key+" must be 0 or 1");
            if(key=="exact_latency")policy.exact_latency=value.text=="1";else policy.exact_statistics=value.text=="1";
            measured=true;
        } else if (key == "key_lock_table") {
            if(value.kind!=ConfigScalar::String || (value.text!="auto" && value.text!="generic" && value.text!="compact"))
                throw std::invalid_argument("key_lock_table must be auto, generic or compact");
            policy.key_lock_table=value.text;measured=true;
        } else if (key == "key_latency" || key == "key_statistics") {
            if(value.kind!=ConfigScalar::Number || (value.text!="0" && value.text!="1"))
                throw std::invalid_argument(key+" must be 0 or 1");
            if(key=="key_latency")policy.key_latency=value.text=="1";else policy.key_statistics=value.text=="1";
            measured=true;
        } else if (key == "record_latency") {
            if(value.kind!=ConfigScalar::Number || (value.text!="0" && value.text!="1"))
                throw std::invalid_argument("record_latency must be 0 or 1");
            policy.record_latency=value.text=="1";measured=true;
        } else if (key == "record_statistics") {
            if(value.kind!=ConfigScalar::Number || (value.text!="0" && value.text!="1"))
                throw std::invalid_argument("record_statistics must be 0 or 1");
            policy.record_statistics=value.text=="1";measured=true;
        } else if (key == "wait_policy") {
            if (value.kind != ConfigScalar::String) throw std::invalid_argument("wait_policy: expected string");
            policy.wait_policy = parse_wait_policy(value.text); measured = true;
        } else if (key == "max_attempts" || key == "wait_timeout_ms" || key == "coordinator_port" || key == "latency" || key == "lock_budget") {
            if (value.kind != ConfigScalar::Number) throw std::invalid_argument(key + ": expected unsigned number");
            const auto n = parse_unsigned(value.text,key);
            if (key == "max_attempts") policy.max_attempts = n;
            else if (key == "lock_budget") policy.lock_budget = n;
            else if (key == "wait_timeout_ms") policy.wait_timeout_ms = n;
            else if (key == "coordinator_port") {
                if (!n || n > 65535) throw std::invalid_argument("coordinator_port must be 1..65535");
                policy.coordinator_port = static_cast<std::uint16_t>(n);
            } else if (n > 1) throw std::invalid_argument("latency must be 0 or 1");
            if (key != "latency" || n) measured = true;
        } else if(key=="hierarchy_index_paths" || key=="hierarchy_read_path") {
            if(value.kind!=ConfigScalar::Number)throw std::invalid_argument(key+": expected integer");
            const auto n=parse_unsigned(value.text,key);
            if(key=="hierarchy_index_paths")policy.hierarchy_index_paths=n;
            else policy.hierarchy_read_path=n;
            measured=true;
        } else if(key=="hierarchy_escalation_threshold" || key=="hierarchy_deescalate_after") {
            if(value.kind!=ConfigScalar::Number)throw std::invalid_argument(key+": expected integer");
            const auto n=parse_unsigned(value.text,key);
            if(key=="hierarchy_escalation_threshold")policy.hierarchy_escalation_threshold=n;
            else policy.hierarchy_deescalate_after=n;
            measured=true;
        } else if (key == "ycsb_insert_behavior") {
            if(value.kind!=ConfigScalar::String || (value.text!="deneva" && value.text!="legacy-upsert"))throw std::invalid_argument("ycsb_insert_behavior must be deneva or legacy-upsert");
            config.deneva_ycsb_insert=value.text=="deneva";
        } else if (key == "hierarchy_behavior") {
            if(value.kind!=ConfigScalar::String || (value.text!="strict" && value.text!="deneva"))throw std::invalid_argument("hierarchy_behavior must be strict or deneva");
            policy.deneva_insert_behavior=value.text=="deneva";measured=true;
        } else if (key == "hierarchy_layout") {
            if(value.kind!=ConfigScalar::String || (value.text!="leaf" && value.text!="bucket" && value.text!="dag" && value.text!="separator"))throw std::invalid_argument("hierarchy_layout must be leaf, bucket, dag or separator");
            policy.leaf_hierarchy=value.text=="leaf";policy.dag_hierarchy=value.text=="dag";policy.separator_hierarchy=value.text=="separator";measured=true;
        } else if (key == "rdma_lock_slots_per_shard") {
            if(value.kind!=ConfigScalar::Number)throw std::invalid_argument("rdma_lock_slots_per_shard must be integer");
            const auto slots=parse_unsigned(value.text,key);
            (void)remote_lock_layout(slots);policy.rdma_lock_slots_per_shard=slots;
        } else if (key == "native_object_locks") {
            if (value.kind != ConfigScalar::Number) throw std::invalid_argument("native_object_locks: expected 0 or 1");
            const auto enabled = parse_unsigned(value.text, key);
            if (enabled > 1) throw std::invalid_argument("native_object_locks must be 0 or 1");
            policy.native_object_locks = enabled != 0; measured = true;
        } else if (key == "ycsb_unique_keys") {
            if (value.kind != ConfigScalar::Number) throw std::invalid_argument("ycsb_unique_keys: expected 0 or 1");
            const auto n = parse_unsigned(value.text,key);
            if (n > 1) throw std::invalid_argument("ycsb_unique_keys must be 0 or 1");
            config.ycsb_unique_keys = n != 0;
        } else if (key == "hierarchy_diagnostics") {
            if (value.kind != ConfigScalar::Number) throw std::invalid_argument("hierarchy_diagnostics: expected 0 or 1");
            const auto enabled = parse_unsigned(value.text, key);
            if (enabled > 1) throw std::invalid_argument("hierarchy_diagnostics must be 0 or 1");
            config.hierarchy_diagnostics = enabled != 0;
        } else if (key == "request_distribution" || key == "requestdistribution") {
            if (distribution_seen || value.kind!=ConfigScalar::String) throw std::invalid_argument("invalid/duplicate request_distribution");
            distribution_seen=true;config.request_distribution=value.text;
        } else if (key == "hotspot_data_fraction" || key == "hotspotdatafraction" ||
                   key == "hotspot_opn_fraction" || key == "hotspotopnfraction") {
            const bool data=key=="hotspot_data_fraction" || key=="hotspotdatafraction";
            if (value.kind!=ConfigScalar::Number || !hotspot_seen.insert(data?"data":"opn").second)
                throw std::invalid_argument("invalid/duplicate hotspot fraction");
            (data?config.hotspot_data_fraction:config.hotspot_opn_fraction)=parse_real(value.text,key);
        } else if (key == "zipf" || key == "zipf_theta") {
            if (zipf_seen || value.kind != ConfigScalar::Number) throw std::invalid_argument("invalid/duplicate zipf");
            zipf_seen = true; config.zipf_theta = parse_real(value.text, key);
        } else if (key == "lock_server_port" || key == "rdma_port") {
            if (port_seen || value.kind != ConfigScalar::Number) throw std::invalid_argument("invalid/duplicate port");
            const auto parsed = parse_unsigned(value.text, key);
            if (parsed == 0 || parsed > 65535) throw std::invalid_argument("port must be 1..65535");
            port_seen = true; port = static_cast<std::uint16_t>(parsed);
        } else {
            if (value.kind != ConfigScalar::String) throw std::invalid_argument(key + ": expected string");
            if (key == "workload") config.kind = WorkloadTrace::parse_kind(value.text);
            else if (key == "index") index_name = value.text;
            else if (key == "cc") cc = value.text;
            else if (key == "rdma_host") host = value.text;
            else throw std::invalid_argument("unknown config key: " + key);
        }
    }
}

}  // namespace

int run(int argc, char** argv) {
    WorkloadConfig config;
    config.deneva_ycsb_insert = true;
    IntegrationOptions extra;
    PolicyRunConfig policy;
    bool measured = false;
    bool lock_only = false;
    std::size_t order = 128;
    std::string index_name = "v2";
    std::string cc = "none";
    std::string rdma_host = "127.0.0.1";
    std::uint16_t rdma_port = 19876, data_port = 0;
    std::size_t tree_timeout = 10000, griffin_queue=8192, griffin_sync_limit=64;
    // 0 selects the documented default (min(threads, 2)); a value forces it.
    std::size_t rdma_connections = 0;
    bool csv = false;
    bool bucket_auto = false;
    bool hot_schedule = false;
    std::size_t scheduled_hot_key = 0, scheduled_hot_transactions = 0;
    std::string config_path;
    if ((argc - 1) % 2) throw std::invalid_argument("every option requires a value");
    for (int i = 1; i + 1 < argc; i += 2)
        if (std::string(argv[i]) == "--config") {
            if (!config_path.empty()) throw std::invalid_argument("duplicate --config");
            config_path = argv[i + 1];
        }
    if (!config_path.empty()) load_config(config_path, config, index_name, cc, order,
                                         rdma_host, rdma_port, rdma_connections, bucket_auto, policy, measured, data_port, tree_timeout, griffin_queue, griffin_sync_limit, extra);
    std::set<std::string> options;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string option = argv[i];
        const std::string value = argv[i + 1];
        if (!options.insert(option).second) throw std::invalid_argument("duplicate option: " + option);
        if (option == "--config") continue;
        auto extra_name=option.substr(2);std::replace(extra_name.begin(),extra_name.end(),'-','_');
        const auto extra_fields=extra.fields();
        if(const auto f=extra_fields.find(extra_name);f!=extra_fields.end()) {
            *f->second=parse_unsigned(value,option);continue;
        }
        if (option == "--workload") config.kind = WorkloadTrace::parse_kind(value);
        else if (option == "--index") index_name = value;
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
            if(value!="auto" && value!="generic" && value!="compact")throw std::invalid_argument("precision-lock-table must be auto, generic or compact");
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
        else if (option == "--range") config.range_length = parse_unsigned(value, option);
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
        else if (option == "--hotspot-data-fraction") config.hotspot_data_fraction=parse_real(value,option);
        else if (option == "--hotspot-opn-fraction") config.hotspot_opn_fraction=parse_real(value,option);
        else if (option == "--items") config.tpcc_items_per_order = parse_unsigned(value, option);
        else if (option == "--order") order = parse_unsigned(value, option);
        else if (option == "--format") {
            if (value != "csv" && value != "text") throw std::invalid_argument("format must be csv or text");
            csv = value == "csv";
        } else throw std::invalid_argument("unknown option: " + option);
    }

    if(extra.citron_tree_height>10 || !extra.citron_k || extra.citron_k>2 || !extra.citron_m || extra.citron_m>16 ||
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
    if (cc == "record-level-strict-2pl") cc = "record-2pl";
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
    if(policy.key_lock_table!="auto" && !key_range_protocol)
        throw std::invalid_argument("key-lock-table requires a local key-range protocol");
    if(hot_schedule && (cc!="record-2pl" || policy.use_coroutines || config.threads<2 || config.duration_seconds))
        throw std::invalid_argument("hot-schedule requires finite local record-2pl with at least two OS threads");
    if(policy.record_lock_table!="auto" && cc!="record-2pl")
        throw std::invalid_argument("record-lock-table is for local record-2pl only");
    const std::set<std::string> protocols{"none", "record-2pl", "gap-lock", "next-key", "prior-key", "lomet-krl", "graefe-modes", "hierarchical", "predicate", "exact-range", "citron", "rdma-citron", "rdma-next-key", "rdma-prior-key", "rdma-hierarchical", "rdma-predicate", "rdma-exact-range", "rdma-record-2pl", "rdma-gap-lock", "precision-lock", "griffin-pl", "rdma-precision-lock", "rdma-griffin-pl"};
    if (index_name != "v1" && index_name != "v2" && index_name != "blink" && index_name != "griffin" && index_name != "rolex" && index_name != "rdma" && index_name != "rolex-rdma") throw std::invalid_argument("unknown index: " + index_name);
    if(index_name=="griffin" && cc!="griffin-pl")
        throw std::invalid_argument("index griffin requires cc griffin-pl; RDMA uses the shared remote backend");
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
    if (cc == "precision-lock" || cc == "griffin-pl" || cc == "rdma-precision-lock" || cc == "rdma-griffin-pl" || cc == "predicate" || cc == "rdma-predicate" || cc == "exact-range" || cc == "rdma-exact-range" || cc == "citron" || cc == "rdma-citron" || policy.warmup_seconds || policy.coroutines>1) measured = true;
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
    } else if(index_name=="rolex-rdma") {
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
    auto trace = WorkloadTrace::generate(config);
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
        trace=WorkloadTrace::from_transactions(config,std::move(ordered));
    }
    BTreeSingle v1;
    BTreeLatch v2;
    BTreeBlink blink;
    BTreeGriffin griffin(griffin_queue,griffin_sync_limit);
#ifdef RRL_ENABLE_ROLEX
    rolex::port::RolexIndex rolex_index(extra.rolex_epsilon,64,extra.rolex_hugepages!=0,extra.rolex_segment_keys,extra.rolex_arena_leaves);
#endif
    BTreeRdma remote_index;
    rolex::remote::RolexRdmaIndex remote_rolex_index;
    BTreeIndex* index = nullptr;
    if (index_name == "v1") {
        if (v1.init(order) != RCOK) throw std::invalid_argument("v1 init failed");
        index = &v1;
    } else if (index_name == "griffin") {
        if (griffin.init(order) != RCOK) throw std::invalid_argument("griffin init failed");
        index = &griffin;
    } else if (index_name == "rolex") {
#ifdef RRL_ENABLE_ROLEX
        if (rolex_index.init(order) != RCOK) throw std::invalid_argument("rolex init failed");
        index = &rolex_index;
#else
        throw std::invalid_argument("index rolex requires CMake RRL_ENABLE_ROLEX=ON (GPL-3.0)");
#endif
    } else if (index_name == "blink") {
        if (blink.init(order) != RCOK) throw std::invalid_argument("blink init failed");
        index = &blink;
    } else if(index_name=="rolex-rdma") {
        const auto seed=make_shared_seed(trace);
        if(!data_port) throw std::invalid_argument("index rolex-rdma requires data_port");
        if(!remote_rolex_index.connect(rdma_host,data_port,std::min(config.threads*policy.coroutines,config.transaction_count),rolex::remote::seed_fingerprint(seed),tree_timeout) || remote_rolex_index.init(order)!=RCOK)
            throw std::runtime_error("remote ROLEX RDMA connect/configuration mismatch");
        index=&remote_rolex_index;
    } else if(index_name=="rdma") {
        const auto seed=make_shared_seed(trace);
        if(!remote_index.connect(rdma_host,data_port,std::min(config.threads*policy.coroutines,config.transaction_count),tree_seed_fingerprint(seed),tree_timeout) ||
           remote_index.init(order)!=RCOK)throw std::runtime_error("shared RDMA data connect/configuration mismatch");
        index=&remote_index;
    } else {
        if (v2.init(order) != RCOK) throw std::invalid_argument("v2 init failed");
        index = &v2;
    }

    auto data_ops_value=[&]{return index_name=="rolex-rdma"?remote_rolex_index.rdma_operations():remote_index.rdma_operations();};
    auto data_reads_value=[&]{return index_name=="rolex-rdma"?remote_rolex_index.read_bytes():remote_index.read_bytes();};
    auto data_writes_value=[&]{return index_name=="rolex-rdma"?remote_rolex_index.write_bytes():remote_index.write_bytes();};
    auto data_ops_start=data_ops_value();
    auto data_reads_start=data_reads_value(),data_writes_start=data_writes_value();
    auto data_wait_start=index_name=="rolex-rdma"?std::uint64_t{0}:remote_index.latch_wait_ns();
    auto snapshot_data=[&] {
        // Workers are quiescent here; drain warm-up replication before the
        // timed window and reset diagnostics so no warm-up events leak in.
        if(index_name=="griffin")griffin.reset_diagnostics();
#ifdef RRL_ENABLE_ROLEX
        if(index_name=="rolex")rolex_index.reset_diagnostics();
#endif
        data_ops_start=data_ops_value();
        data_reads_start=data_reads_value();data_writes_start=data_writes_value();
        data_wait_start=index_name=="rolex-rdma"?std::uint64_t{0}:remote_index.latch_wait_ns();
    };
    policy.measurement_begin=snapshot_data;
    RunStats stats;
    RemoteLockManager::Diagnostics rdma_diag{};
    citron::CitronLockManager::Diagnostics citron_diag{};
    rolex::port::RolexDiagnostics rolex_diag{};
    // 0 on every non-RDMA protocol: no connection was opened for this run.
    std::size_t active_connections = 0;
    RdmaFailureInfo rdma_failure{};
    std::int64_t rdma_failure_shard = -1;
    const auto record_contexts=std::min(config.threads*policy.coroutines,trace.transactions().size());
    const bool compact_supported=cc=="record-2pl" && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        record_contexts && record_contexts<=RecordLockTable::max_contexts;
    const bool compact_record=compact_supported && policy.record_lock_table!="generic";
    const bool compact_key_supported=(classic_key || cc=="graefe-modes") && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        record_contexts && record_contexts<=RecordLockTable::max_contexts;
    const bool compact_key=compact_key_supported && policy.key_lock_table!="generic";
    if(policy.precision_lock_table!="auto" && cc!="precision-lock")
        throw std::invalid_argument("precision-lock-table is for local precision-lock only");
    const bool compact_precision_supported=cc=="precision-lock" && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        !policy.hierarchy_escalation_threshold && !policy.hierarchy_deescalate_after && !policy.deneva_insert_behavior &&
        record_contexts && record_contexts<=63;
    const bool compact_precision=compact_precision_supported && policy.precision_lock_table!="generic";
    if(policy.precision_lock_table=="compact" && !compact_precision_supported)
        throw std::invalid_argument("compact precision requires local fixed trace/state and at most 63 contexts");
    if((!policy.precision_latency || !policy.precision_statistics) && !compact_precision)
        throw std::invalid_argument("precision metrics controls require compact precision");
    const bool compact_exact_supported=cc=="exact-range" && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        !policy.hierarchy_escalation_threshold && !policy.hierarchy_deescalate_after && !policy.deneva_insert_behavior &&
        record_contexts && record_contexts<=63;
    const bool compact_exact=compact_exact_supported && policy.exact_lock_table!="generic";
    if(policy.exact_lock_table=="compact" && !compact_exact_supported)
        throw std::invalid_argument("compact exact-range requires local fixed trace/state and at most 63 contexts");
    if((!policy.exact_latency || !policy.exact_statistics) && !compact_exact)
        throw std::invalid_argument("exact metrics controls require compact exact-range");
    const bool compact_hierarchy_supported=cc=="hierarchical" && !config.hierarchy_diagnostics && index_name!="rdma" && index_name!="rolex-rdma" &&
        policy.coordinator_host.empty() && !policy.txn_state_port && !policy.shared_local_state &&
        !policy.native_object_locks && !policy.leaf_hierarchy && !policy.dag_hierarchy && !policy.separator_hierarchy &&
        !policy.hierarchy_escalation_threshold && !policy.hierarchy_deescalate_after && !policy.deneva_insert_behavior &&
        record_contexts && record_contexts<=64;
    const bool compact_hierarchy=compact_hierarchy_supported && policy.hierarchy_lock_table!="generic";
    // Real-leaf strict 2PL uses per-attempt plans because page identities move.
    // Only the local in-process authority is supported; RDMA keeps its object path.
    const bool compact_leaf_supported=cc=="hierarchical" && !config.hierarchy_diagnostics && index_name!="rdma" && index_name!="rolex-rdma" &&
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
        policy.protocol = plain == "none" ? PolicyProtocol::None : plain == "record-2pl" ? PolicyProtocol::Record : plain == "gap-lock" ? PolicyProtocol::Gap :
            plain == "next-key" ? PolicyProtocol::NextKey : plain == "prior-key" ? PolicyProtocol::PriorKey : plain == "lomet-krl" ? PolicyProtocol::LometKrl :
            plain == "graefe-modes" ? PolicyProtocol::GraefeModes : plain == "predicate" ? PolicyProtocol::Predicate :
            plain == "exact-range" ? PolicyProtocol::ExactRange : plain == "precision-lock" ? PolicyProtocol::Precision :
            plain == "griffin-pl" ? PolicyProtocol::Griffin : plain == "citron" ? PolicyProtocol::Predicate : PolicyProtocol::Hierarchy;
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
            citron_config.tree_height = extra.citron_tree_height ? static_cast<int>(extra.citron_tree_height) : derive_citron_tree_height(trace.max_key());
            if(trace.max_key()>=citron::SegmentTree(citron_config.tree_height).units())
                throw std::invalid_argument("Citron tree capacity does not cover workload keys");
            citron_config.lock_budget=policy.lock_budget;
            citron_config.client.k=extra.citron_k;citron_config.client.m=extra.citron_m;
            citron_config.max_sessions = std::max<std::size_t>(1, config.threads * policy.coroutines);
            citron_config.client.t_wait_ns = extra.citron_wait_us*1000;
            citron_config.client.lock_deadline_ns = std::max<std::uint64_t>(20000000,citron_config.client.t_wait_ns);
            citron_config.client.leaf_starvation_ns = 2000000;
            citron_config.no_wait = true;
            citron::CitronLockManager locks(citron_config);
            std::uint64_t citron_ops_start=0;
            policy.measurement_begin=[&]{snapshot_data();locks.reset_diagnostics();citron_ops_start=locks.diagnostics().rdma_operations;};
            stats = run_policy_workload(*index, locks, trace, policy);
            citron_diag = locks.diagnostics();citron_diag.rdma_operations-=citron_ops_start;
            stats.rdma_operations=citron_diag.rdma_operations;
            if(cc=="rdma-citron")active_connections=citron_diag.sessions;
            if(locks.get_lock_count())++stats.lock_release_failures;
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
            LockManager locks; locks.set_bucket_width(workload_bucket_width(config));
            stats = run_policy_workload(*index,locks,trace,policy);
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
    const auto griffin_diag=index_name=="griffin"?griffin.diagnostics():GriffinDiagnostics{};
    // Quiescent structure validation is outside the recorded workload window.
    const auto data_ops=data_ops_value()-data_ops_start;
    const auto data_reads=data_reads_value()-data_reads_start,data_writes=data_writes_value()-data_writes_start;
    const auto data_wait=index_name=="rolex-rdma"?std::uint64_t{0}:remote_index.latch_wait_ns()-data_wait_start;
    if (measured && !(index_name=="rdma" ? remote_index.healthy() && remote_index.validate() : index_name=="rolex-rdma" ? remote_rolex_index.healthy() && remote_rolex_index.validate() :
                     index_name=="v1" ? v1.validate() :
                     index_name=="blink" ? blink.validate() : index_name=="griffin" ? griffin.validate() :
#ifdef RRL_ENABLE_ROLEX
                     index_name=="rolex" ? rolex_index.validate() :
#endif
                     v2.validate())) ++stats.index_errors;
#ifdef RRL_ENABLE_ROLEX
    if (index_name == "rolex") rolex_diag = rolex_index.diagnostics();
#endif

    if (measured && !csv) {
        const auto& m=stats.policy;
        std::cout << "wait_policy=" << wait_policy_name(policy.wait_policy) << ",logical_started=" << m.logical_started
            << ",logical_unfinished=" << m.unfinished << ",retries=" << m.retries
            << ",successful_attempt_p99_ns=" << m.successful_attempt.p99_ns
            << ",logical_completion_p99_ns=" << m.logical_completion.p99_ns
            << ",lock_wait_ns=" << m.lock_wait.total_ns << "\n";
    }
    if (csv) {
        std::cout << "workload,index,cc,threads,transactions,committed,aborted,operations,reads,updates,inserts,deletes,range_reads,rows_found,rows_scanned,rows_rechecked,lock_acquires,lock_conflicts,lock_capacity_aborts,lock_gate_aborts,elapsed_ns,rdma_timeouts,rdma_completion_errors,rdma_operations,throughput_committed_txn_s,throughput_attempt_txn_s,checksum,"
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
        std::cout << ",trace_zipf_theta,trace_key_count,trace_transaction_count,trace_operations_per_transaction,trace_range_length,trace_seed,trace_ycsb_unique_keys,trace_key_distribution,trace_scan_semantics,trace_request_distribution,trace_hotspot_data_fraction,trace_hotspot_opn_fraction,ycsb_insert_behavior,trace_key_scale,index_entries_final";
        std::cout << ",rdma_lock_slots_per_shard";
        for(std::size_t shard=0;shard<kRemoteLockShards;++shard)
            std::cout << ",rdma_lock_slot_peak_" << shard << ",rdma_lock_capacity_required_" << shard;
        std::cout << ",index_sync_pending_aborts";
        std::cout << ",griffin_queue_capacity,griffin_sync_batch_limit,griffin_queue_batches,griffin_queue_peak_batches,griffin_pending_keys,griffin_pending_peak_keys,griffin_committed_batches,griffin_membership_batches,griffin_membership_operations,griffin_value_only_batches,griffin_capacity_aborts,griffin_sync_cycles,griffin_synced_batches,griffin_tree_operations";
        for(const char* name:{"griffin_sync_work","griffin_sync_lag"})
            for(const char* field:{"count","total_ns","p50_ns","p95_ns","p99_ns","p999_ns","max_ns"})std::cout<<","<<name<<"_"<<field;
        std::cout << ",active_workers,workers_without_commit,worker_min_committed,worker_max_committed";
        std::cout << ",citron_lock_calls,citron_grants,citron_aborts,citron_errors,citron_unlock_calls,citron_unlock_failures,citron_rdma_operations,citron_sessions,citron_shared_mapped_to_exclusive";
        std::cout << ",rolex_segments,rolex_leaves,rolex_live_keys,rolex_splits,rolex_removals,rolex_model_exact,rolex_model_corrected,rolex_model_fallbacks,rolex_arena_bytes,rolex_build_ns,rolex_mapping";
        std::cout << ",citron_tree_height,citron_k,citron_m,citron_wait_us,citron_lock_semantics,rolex_epsilon,rolex_segment_keys,rolex_arena_leaves,rolex_hugepages";
        std::cout << ",precision_lock_table,precision_lock_bytes,precision_plan_bytes,precision_state_bytes,precision_held_capacity_bytes,precision_latency,precision_statistics";
        std::cout << ",record_lock_table,record_lock_bytes,record_directory_bytes,record_state_bytes,record_held_capacity_bytes,record_latency,record_statistics,hot_schedule,scheduled_hot_key,scheduled_hot_transactions";
        std::cout << ",exact_lock_table,exact_lock_bytes,exact_state_bytes,exact_held_capacity_bytes,exact_plan_bytes,exact_latency,exact_statistics";
        std::cout << ",key_lock_table,key_lock_bytes,key_directory_bytes,key_state_bytes,key_held_capacity_bytes,key_latency,key_statistics";
        std::cout << ",hierarchy_lock_table,hierarchy_lock_bytes,hierarchy_state_bytes,hierarchy_held_capacity_bytes,hierarchy_lease_bytes,hierarchy_plan_bytes,hierarchy_cas_retries,hierarchy_implicit_root,hierarchy_padded,hierarchy_latency,hierarchy_statistics";
        std::cout << ",retry_backoff,retry_backoff_count,retry_backoff_total_ns,committed_read_only,committed_with_writes";
        std::cout << '\n';
        std::cout << WorkloadTrace::name(config.kind) << ',' << index_name << ',' << cc << ',' << config.threads << ','
                  << stats.transactions << ',' << stats.committed << ',' << stats.aborted << ',' << stats.operations << ','
                  << stats.reads << ',' << stats.updates << ',' << stats.inserts << ',' << stats.deletes << ','
                  << stats.range_reads << ',' << stats.rows_found << ',' << stats.rows_scanned << ',' << stats.rows_rechecked << ','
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
            std::cout << ",2," << wait_policy_name(policy.wait_policy) << ',' << (compact_precision?"compact-precision-state":compact_exact?"compact-exact-state":compact_leaf?"compact-leaf-state":compact_hierarchy?"compact-hierarchy-state":compact_key?"compact-key-state":compact_record?"compact-record-state":policy.txn_state_port?"native-rdma-state":policy.coordinator_host.empty()?"native-local-state":"tcp-control+rdma-slots")
                << ',' << m.logical_started << ',' << m.unfinished << ',' << m.logical_failed << ',' << m.retries << ',' << m.max_retries
                << ',' << m.wound_aborts << ',' << m.deadline_aborts << ',' << m.retry_exhausted << ',' << m.completed_retries << ',' << m.unfinished_retries;
            for (const auto* q : {&m.successful_attempt,&m.logical_completion,&m.lock_wait,&m.lock_call,&m.release})
                std::cout << ',' << q->count << ',' << q->total_ns << ',' << q->p50_ns << ',' << q->p95_ns << ',' << q->p99_ns << ',' << q->p999_ns << ',' << q->max_ns;
        }
        std::cout << ',' << (index_name=="rdma"?"shared-rdma":index_name=="rolex-rdma"?"remote-rolex-rdma":"local") << ',' << data_ops << ',' << data_reads
                  << ',' << data_writes << ',' << data_wait
                  << ',' << policy.coroutines << ',' << std::min(config.threads*policy.coroutines,config.transaction_count)
                  << ',' << policy.warmup_seconds << ',' << stats.policy.warmup_committed << ',' << stats.policy.warmup_aborted
                  << ',' << stats.policy.warmup_elapsed_ns << ',' << stats.policy.coroutine_switches
                  << ',' << stats.policy.state_rdma_operations << ',' << ((cc=="hierarchical" || cc=="rdma-hierarchical")?(policy.leaf_hierarchy?"leaf":policy.dag_hierarchy?"dag":policy.separator_hierarchy?"separator":"bucket"):"none")
                  << ',' << (policy.native_object_locks?1:0)
                  << ',' << (policy.deneva_insert_behavior?"deneva":"strict") << ',' << (policy.deneva_insert_behavior?"deneva-early-release":"strict-2pl")
                  << ',' << stats.policy.deneva_early_inserts << ',' << stats.policy.deneva_early_unlocks
                  << ',' << stats.policy.deneva_split_aborts << ',' << stats.policy.deneva_partial_write_aborts
                  << ',' << (measured?(policy.use_coroutines?"coroutines":"threads"):"threads");
        std::cout << ',' << (policy.dag_hierarchy?policy.hierarchy_index_paths:0) << ',' << (policy.dag_hierarchy?policy.hierarchy_read_path:0);
        std::cout << ',' << policy.hierarchy_escalation_threshold << ',' << policy.hierarchy_deescalate_after
            << ',' << stats.policy.escalation_attempts << ',' << stats.policy.escalations << ',' << stats.policy.escalation_failures
            << ',' << stats.policy.deescalation_attempts << ',' << stats.policy.deescalations << ',' << stats.policy.deescalation_failures;
        const bool ycsb = config.kind == WorkloadKind::YcsbA || config.kind == WorkloadKind::YcsbB || is_ycsb_e(config.kind);
        std::cout << ',' << std::setprecision(17) << config.zipf_theta << ',' << config.key_count
                  << ',' << config.transaction_count << ',' << config.operations_per_transaction
                  << ',' << config.range_length << ',' << config.seed << ',' << config.ycsb_unique_keys
                  << ',' << (ycsb?WorkloadTrace::key_distribution(config):"not-applicable")
                  << ',' << (is_ycsb_e(config.kind)?"fixed-key-width-clipped":"not-applicable")
                  << ',' << config.request_distribution << ',' << config.hotspot_data_fraction << ',' << config.hotspot_opn_fraction
                  << ',' << (deneva_insert_trace(config)?"deneva":"legacy-upsert") << ',' << workload_key_scale(config) << ',' << index->size();
        std::cout << ',' << rdma_diag.slots_per_shard;
        for(std::size_t shard=0;shard<kRemoteLockShards;++shard)
            std::cout << ',' << rdma_diag.slot_peaks[shard] << ',' << rdma_diag.capacity_required[shard];
        std::cout << ',' << stats.policy.index_pending_aborts;
        std::cout << ',' << (index_name=="griffin"?griffin_queue:0) << ',' << (index_name=="griffin"?griffin_sync_limit:0)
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
                  << ',' << citron_diag.rdma_operations << ',' << citron_diag.sessions << ',' << citron_diag.shared_mapped_to_exclusive;
        std::cout << ',' << rolex_diag.segments << ',' << rolex_diag.leaf_allocations << ',' << rolex_diag.live_keys
                  << ',' << rolex_diag.leaf_splits << ',' << rolex_diag.leaf_removals << ',' << rolex_diag.model_exact_pages
                  << ',' << rolex_diag.model_corrected_pages << ',' << rolex_diag.model_fallbacks << ',' << rolex_diag.arena_bytes
                  << ',' << rolex_diag.build_ns << ',' << rolex_diag.mapping;
        const bool citron_run=cc=="citron" || cc=="rdma-citron";
        std::cout << ',' << (citron_run?(extra.citron_tree_height?extra.citron_tree_height:derive_citron_tree_height(trace.max_key())):0)
                  << ',' << (citron_run?extra.citron_k:0) << ',' << (citron_run?extra.citron_m:0)
                  << ',' << (citron_run?extra.citron_wait_us:0) << ',' << (citron_run?"exclusive-range-S-as-X":"none")
                  << ',' << (index_name=="rolex"?extra.rolex_epsilon:0) << ',' << (index_name=="rolex"?extra.rolex_segment_keys:0)
                  << ',' << (index_name=="rolex"?extra.rolex_arena_leaves:0) << ',' << (index_name=="rolex"?extra.rolex_hugepages:0);
        std::cout << ',' << (cc=="precision-lock"?(compact_precision?"compact":"generic"):"not-applicable")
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
        std::cout << ',' << (key_range_protocol?(compact_key?"compact":"generic"):"not-applicable")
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
        std::cout << ',' << ((compact_record || compact_key || compact_exact || compact_precision || compact_hierarchy || compact_leaf)?policy.retry_backoff:"not-applicable")
                  << ',' << stats.policy.retry_backoff_count << ',' << stats.policy.retry_backoff_ns
                  << ',' << stats.policy.committed_read_only << ',' << stats.policy.committed_with_writes;
        std::cout << '\n';
    } else {
        if(cc=="hierarchical")std::cout<<"hierarchy_lock_table="<<(compact_leaf?"compact-leaf":compact_hierarchy?"compact":"generic")
            <<",hierarchy_lock_bytes="<<((compact_hierarchy||compact_leaf)?stats.policy.hierarchy_lock_bytes:0)
            <<",hierarchy_lease_bytes="<<stats.policy.hierarchy_lease_bytes
            <<",hierarchy_implicit_root="<<policy.hierarchy_implicit_root<<",hierarchy_padded="<<policy.hierarchy_padded<<"\n";
        if(key_range_protocol)std::cout<<"key_lock_table="<<(compact_key?"compact":"generic")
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
            std::cout << "citron_lock_calls=" << citron_diag.lock_calls
                      << ",citron_grants=" << citron_diag.lock_grants
                      << ",citron_aborts=" << citron_diag.lock_aborts
                      << ",citron_errors=" << citron_diag.lock_errors
                      << ",citron_unlock_failures=" << citron_diag.unlock_failures
                      << ",citron_rdma_operations=" << citron_diag.rdma_operations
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
        std::cout << "data_backend=" << (index_name=="rdma"?"shared-rdma":index_name=="rolex-rdma"?"remote-rolex-rdma":"local")
                  << ",data_rdma_operations=" << data_ops << ",data_read_bytes=" << data_reads
                  << ",data_write_bytes=" << data_writes << ",data_latch_wait_ns=" << data_wait
                  << ",hierarchy_behavior=" << (policy.deneva_insert_behavior?"deneva":"strict")
                  << ",isolation_semantics=" << (policy.deneva_insert_behavior?"deneva-early-release":"strict-2pl") << "\n";
        std::cout << "workload=" << WorkloadTrace::name(config.kind)
                  << ",request_distribution=" << WorkloadTrace::key_distribution(config)
                  << ",hotspot_data_fraction=" << config.hotspot_data_fraction << ",hotspot_opn_fraction=" << config.hotspot_opn_fraction
                  << ",zipf_theta=" << std::setprecision(17) << config.zipf_theta
                  << ",keys=" << config.key_count << ",trace_txns=" << config.transaction_count
                  << ",ycsb_insert_behavior=" << (deneva_insert_trace(config)?"deneva":"legacy-upsert") << ",key_scale=" << workload_key_scale(config) << ",index_entries_final=" << index->size()
                  << ",ops_per_txn=" << config.operations_per_transaction << ",range=" << config.range_length
                  << ",seed=" << config.seed << ",ycsb_unique_keys=" << config.ycsb_unique_keys
                  << ",index=" << index_name << ",cc=" << cc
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

int main(int argc, char** argv) {
    try { return run(argc, argv); }
    catch (const std::exception& error) {
        std::cerr << "invalid configuration or setup failure: " << error.what() << "\n";
        return 2;
    }
}
