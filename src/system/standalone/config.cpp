#include "system/standalone/config.h"

#include "common/config_parse.h"
#include "concurrency_control/lock_manager/remote_lock_manager.h"

#include <algorithm>
#include <cctype>
#include <fstream>
#include <iterator>
#include <set>
#include <stdexcept>

namespace rrl::system::standalone {

namespace {

std::string trim_copy(std::string value) {
    const auto not_space = [](unsigned char ch) { return !std::isspace(ch); };
    value.erase(value.begin(), std::find_if(value.begin(), value.end(), not_space));
    value.erase(std::find_if(value.rbegin(), value.rend(), not_space).base(), value.end());
    return value;
}

bool looks_numeric(const std::string& value) {
    return !value.empty() &&
           value.find_first_not_of("+-0123456789.eE") == std::string::npos &&
           value.find_first_of("0123456789") != std::string::npos;
}

std::map<std::string, ConfigScalar> parse_properties(const std::string& input) {
    std::map<std::string, ConfigScalar> result;
    std::size_t begin = 0;
    while (begin <= input.size()) {
        const auto end = input.find('\n', begin);
        std::string line = input.substr(begin, end == std::string::npos
                                                   ? std::string::npos : end - begin);
        begin = end == std::string::npos ? input.size() + 1 : end + 1;
        line = trim_copy(line);
        if (line.empty() || line[0] == '#' || line[0] == '!') continue;
        const auto equal = line.find('=');
        if (equal == std::string::npos)
            throw std::invalid_argument("property line without '=': " + line);
        const auto key = trim_copy(line.substr(0, equal));
        const auto value = trim_copy(line.substr(equal + 1));
        if (key.empty()) throw std::invalid_argument("empty property key");
        if (value == "true" || value == "false")
            result[key] = {ConfigScalar::Boolean, value};
        else if (looks_numeric(value))
            result[key] = {ConfigScalar::Number, value};
        else
            result[key] = {ConfigScalar::String, value};
    }
    return result;
}

}  // namespace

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



void load_config(const std::string& path, WorkloadConfig& config,
                 std::string& index_name, std::string& cc, std::size_t& order,
                 std::string& host, std::uint16_t& port, std::size_t& connections,
                 bool& bucket_auto, PolicyRunConfig& policy, bool& measured,
                 std::uint16_t& data_port, std::size_t& tree_timeout, std::size_t& griffin_queue, std::size_t& griffin_sync_limit, IntegrationOptions& extra) {
    std::ifstream input(path);
    if (!input) throw std::invalid_argument("failed to read config: " + path);
    const std::string text((std::istreambuf_iterator<char>(input)), {});
    const auto first = text.find_first_not_of(" \t\r\n");
    const bool properties = first != std::string::npos && text[first] != '{';
    const auto values = properties ? parse_properties(text) : FlatConfigParser(text).parse();
    const std::set<std::string> metadata{"version", "lock_kind", "range_reads", "transport",
        "key_type", "duplicate_keys", "range_semantics", "record_lock", "gap_lock", "name", "tree_pages", "tree_records",
        "readallfields", "fieldcount", "fieldlength",
        "zipf_values", "thread_values", "order_values"};
    const std::map<std::string, std::size_t*> integers{
        {"key_count", &config.key_count}, {"keys", &config.key_count},
        {"recordcount", &config.key_count},
        {"transaction_count", &config.transaction_count}, {"transactions", &config.transaction_count},
        {"operationcount", &config.transaction_count},
        {"operations_per_transaction", &config.operations_per_transaction}, {"operations", &config.operations_per_transaction},
        {"range_length", &config.range_length}, {"range", &config.range_length},
        {"maxscanlength", &config.range_length},
        {"threads", &config.threads}, {"threadcount", &config.threads},
        {"duration", &config.duration_seconds}, {"duration_seconds", &config.duration_seconds},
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
        } else if (key == "workload") {
            if (value.kind != ConfigScalar::String)
                throw std::invalid_argument("workload: expected string");
            if (value.text.find("CoreWorkload") == std::string::npos)
                config.kind = WorkloadTrace::parse_kind(value.text);
        } else if (key == "requestdistribution") {
            if (value.kind != ConfigScalar::String)
                throw std::invalid_argument("requestdistribution: expected string");
            if (value.text != "auto" && value.text != "uniform" &&
                value.text != "zipfian" && value.text != "hotspot")
                throw std::invalid_argument("unsupported requestdistribution: " + value.text);
            config.request_distribution = value.text;
        } else if (key == "zipfianconstant") {
            if (value.kind != ConfigScalar::Number)
                throw std::invalid_argument("zipfianconstant: expected number");
            config.zipf_theta = parse_real(value.text, key);
        } else if (key == "readproportion" || key == "updateproportion" ||
                   key == "scanproportion" || key == "insertproportion") {
            if (value.kind != ConfigScalar::Number)
                throw std::invalid_argument(key + ": expected number");
            const double fraction = parse_real(value.text, key);
            if (key == "readproportion") config.read_proportion = fraction;
            else if (key == "updateproportion") config.update_proportion = fraction;
            else if (key == "scanproportion") config.scan_proportion = fraction;
            else config.insert_proportion = fraction;
        } else if (key == "insertorder") {
            if (value.kind != ConfigScalar::String || value.text != "hashed")
                throw std::invalid_argument("official YCSB-E requires insertorder=hashed");
        } else if (key == "scanlengthdistribution") {
            if (value.kind != ConfigScalar::String || value.text != "uniform")
                throw std::invalid_argument("official YCSB-E requires scanlengthdistribution=uniform");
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
            if(value.kind!=ConfigScalar::String || (value.text!="auto" && value.text!="generic" && value.text!="compact" && value.text!="stream-slots" && value.text!="stream-serial"))
                throw std::invalid_argument("precision_lock_table must be auto, generic, stream-slots, stream-serial or compact");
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


}  // namespace rrl::system::standalone
