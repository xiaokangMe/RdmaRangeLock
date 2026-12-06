#include "txn/shared_dataset.h"
#include "common/config_parse.h"
#include <fstream>
#include <map>
#include <set>
#include <unordered_set>

namespace rrl {
TreeSeed make_shared_seed(const WorkloadTrace& trace) {
    // Deneva loads records before running transactions. Construct that image
    // directly; building a throwaway local index here wastes O(table) nodes
    // on both the data server and every one-sided client at large scale.
    if(deneva_insert_trace(trace.config()) || official_ycsb_e(trace.config())) {
        TreeSeed seed;seed.reserve(trace.config().key_count);
        for(std::size_t k=0;k<trace.config().key_count;++k)
            seed.emplace_back(workload_seed_key(trace.config(),k),k);
        std::sort(seed.begin(),seed.end(),[](const auto& a,const auto& b){return a.first<b.first;});
        seed.erase(std::unique(seed.begin(),seed.end(),[](const auto& a,const auto& b){return a.first==b.first;}),seed.end());
        return seed;
    }
    std::unordered_set<idx_key_t> inserts;
    for(const auto& txn:trace.transactions())for(const auto& op:txn.operations)
        if(op.kind==OperationKind::Insert)inserts.insert(op.key);
    TreeSeed seed;seed.reserve(trace.config().key_count);
    for(std::size_t key=0;key<trace.config().key_count;++key)
        if(!inserts.count(key))seed.emplace_back(key,key);
    // Match seed_index exactly: non-insert requests also seed keys outside
    // the base domain, and may restore an insert hole accessed elsewhere.
    for(const auto& txn:trace.transactions())for(const auto& op:txn.operations)
        if(op.kind!=OperationKind::Insert && op.kind!=OperationKind::Delete &&
           (op.key>=trace.config().key_count || inserts.count(op.key)))
            seed.emplace_back(op.key,op.key);
    std::sort(seed.begin(),seed.end(),[](const auto& a,const auto& b){return a.first<b.first;});
    seed.erase(std::unique(seed.begin(),seed.end(),[](const auto& a,const auto& b){return a.first==b.first;}),seed.end());
    return seed;
}
void load_shared_dataset_config(const std::string& path,WorkloadConfig& c,RdmaTreeConfig& t,std::uint16_t& port) {
    std::ifstream in(path);if(!in)throw std::invalid_argument("cannot read dataset config");
    const std::string text((std::istreambuf_iterator<char>(in)),{});
    const auto entries=FlatConfigParser(text).parse();
    const std::map<std::string,std::size_t*> numbers{
        {"keys",&c.key_count},{"key_count",&c.key_count},
        {"txns",&c.transaction_count},{"transaction_count",&c.transaction_count},
        {"operations",&c.operations_per_transaction},{"operations_per_transaction",&c.operations_per_transaction},
        {"range",&c.range_length},{"range_length",&c.range_length},
        {"tpcc_items_per_order",&c.tpcc_items_per_order},{"items",&c.tpcc_items_per_order},
        {"seed",&c.seed},{"order",&t.order},{"tree_pages",&t.page_capacity},{"tree_records",&t.record_capacity},
        {"tree_latch_timeout_ms",&t.latch_timeout_ms}};
    const std::set<std::string> ignored{"citron_tree_height","citron_k","citron_m","citron_wait_us","rolex_epsilon","rolex_segment_keys","rolex_arena_leaves","rolex_hugepages","name","index","cc","griffin_queue_capacity","griffin_sync_batch_limit","threads","duration","duration_seconds",
        "hierarchy_bucket_width","bucket","rdma_host","rdma_port","lock_server_port","rdma_connections",
        "coordinator_port","txn_state_port","execution_mode","coroutines","coroutine_stack_bytes","warmup_seconds","wait_policy","wait_timeout_ms","max_attempts","lock_budget","latency",
        "hierarchy_index_paths","hierarchy_read_path","hierarchy_escalation_threshold","hierarchy_deescalate_after","latency_histogram","hierarchy_diagnostics","hierarchy_layout","hierarchy_behavior","native_object_locks","rdma_lock_slots_per_shard"};
    std::set<std::size_t*> assigned;
    bool zipf=false,distribution=false;
    std::set<std::string> hotspot_seen;
    for(const auto& e:entries) {
        auto found=numbers.find(e.first);
        if(found!=numbers.end()) {
            if(e.second.kind!=ConfigScalar::Number || !assigned.insert(found->second).second)throw std::invalid_argument("invalid/duplicate dataset integer");
            *found->second=parse_unsigned(e.second.text,e.first);
        } else if(e.first=="ycsb_unique_keys") {
            if(e.second.kind!=ConfigScalar::Number)throw std::invalid_argument("ycsb_unique_keys must be 0 or 1");
            const auto n=parse_unsigned(e.second.text,e.first);
            if(n>1)throw std::invalid_argument("ycsb_unique_keys must be 0 or 1");
            c.ycsb_unique_keys=n!=0;
        } else if(e.first=="workload") {
            if(e.second.kind!=ConfigScalar::String)throw std::invalid_argument("workload must be string");
            c.kind=WorkloadTrace::parse_kind(e.second.text);
        } else if(e.first=="request_distribution" || e.first=="requestdistribution") {
            if(distribution || e.second.kind!=ConfigScalar::String)throw std::invalid_argument("invalid/duplicate request_distribution");
            distribution=true;c.request_distribution=e.second.text;
        } else if(e.first=="hotspot_data_fraction" || e.first=="hotspotdatafraction" ||
                  e.first=="hotspot_opn_fraction" || e.first=="hotspotopnfraction") {
            const bool data=e.first=="hotspot_data_fraction" || e.first=="hotspotdatafraction";
            if(e.second.kind!=ConfigScalar::Number || !hotspot_seen.insert(data?"data":"opn").second)
                throw std::invalid_argument("invalid/duplicate hotspot fraction");
            (data?c.hotspot_data_fraction:c.hotspot_opn_fraction)=parse_real(e.second.text,e.first);
        } else if(e.first=="zipf" || e.first=="zipf_theta") {
            if(zipf || e.second.kind!=ConfigScalar::Number)throw std::invalid_argument("invalid/duplicate zipf");
            zipf=true;c.zipf_theta=parse_real(e.second.text,e.first);
        } else if(e.first=="data_port") {
            if(e.second.kind!=ConfigScalar::Number)throw std::invalid_argument("invalid data_port");
            auto n=parse_unsigned(e.second.text,e.first);if(!n || n>65535)throw std::invalid_argument("data_port bounds");
            port=static_cast<std::uint16_t>(n);
        } else if(!ignored.count(e.first))throw std::invalid_argument("unknown shared config key: "+e.first);
    }
    if(!c.key_count || !c.transaction_count || !c.operations_per_transaction || !c.tpcc_items_per_order ||
       !t.latch_timeout_ms || t.latch_timeout_ms>600000 || c.zipf_theta<0 ||
       (is_ycsb_e(c.kind) && !c.range_length) || c.key_count>UINT64_MAX-c.range_length)throw std::invalid_argument("invalid dataset sizes");
    if((c.kind==WorkloadKind::TpccPayment || c.kind==WorkloadKind::TpccNewOrder) &&
       (c.key_count>(UINT64_MAX-2030000)/30000 || c.key_count>(UINT64_MAX-4000000)/c.key_count))
        throw std::invalid_argument("TPC-C seed key overflow");
}
} // namespace rrl
