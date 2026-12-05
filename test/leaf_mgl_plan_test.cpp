#include "storage/index/btree.h"
#include "concurrency_control/lock_manager/hierarchy_lock_table.h"
#include "concurrency_control/lock_manager/object_lock_manager.h"
#include "txn/policy_workload.h"
#include "txn/record_workload.h"
#include "../src/concurrency_control/hierarchy/leaf_hierarchy.h"
#include <algorithm>
#include <iostream>
#include <limits>
#include <vector>

using namespace rrl;

static void require(bool value,const char* message) {
    if(!value) throw std::runtime_error(message);
}
static bool phase_ordered(const std::vector<detail::HierarchyRequest>& plan) {
    return std::is_sorted(plan.begin(),plan.end(),[](const auto& lhs,const auto& rhs) {
        return lhs.phase < rhs.phase;
    });
}
static const detail::HierarchyRequest* find_node(const std::vector<detail::HierarchyRequest>& plan,
                                                  std::uint64_t id) {
    const auto it=std::find_if(plan.begin(),plan.end(),[&](const auto& request) {
        return request.kind==LockKind::Node && request.range.StartKey==id;
    });
    return it==plan.end()?nullptr:&*it;
}
static const detail::HierarchyRequest* find_record(const std::vector<detail::HierarchyRequest>& plan,
                                                    idx_key_t key) {
    const auto it=std::find_if(plan.begin(),plan.end(),[&](const auto& request) {
        return request.kind==LockKind::Record && request.range.StartKey==key;
    });
    return it==plan.end()?nullptr:&*it;
}

// The compact leaf authority names leaves by physical identity modulo a fixed
// dense atom array. A scan holds the real leaf S; an insertion routing into the
// same leaf must conflict before any data change.
static void compact_leaf_conflict() {
    BTreeLatch tree;
    require(tree.init(4)==RCOK,"conflict tree init");
    std::vector<std::uint64_t> values(128);
    for(idx_key_t key=0;key<64;++key) {
        values[key]=key;
        require(tree.insert(key,&values[key])==RCOK,"conflict seed");
    }
    std::vector<LeafSpan> scratch;
    scratch.reserve(512);
    std::vector<detail::HierarchyRequest> scan_plan,insert_plan;
    scan_plan.reserve(512);insert_plan.reserve(512);
    TransactionTrace scan;
    scan.operations={{OperationKind::RangeRead,0,64,0}};
    require(detail::leaf_only_plan(tree,scan,scratch,scan_plan),"conflict scan plan");
    constexpr std::size_t atoms=1u<<10;
    HierarchyLockTable table(atoms,2,WaitPolicy::NoWait);
    HierarchyLockTable::Client reader(table,0,256),writer(table,1,256);
    require(reader.begin_unordered(3000000000ULL).result==TxnResult::Ok,"reader begin");
    require(writer.begin_unordered(3000000000ULL).result==TxnResult::Ok,"writer begin");
    for(const auto& request:scan_plan) {
        require(request.kind==LockKind::Node,"scan plan is node-only");
        const auto node=static_cast<std::size_t>(request.range.StartKey%atoms);
        require(reader.acquire<WaitPolicy::NoWait>(node,request.mode).result==TxnResult::Ok,"scan leaf lock");
    }
    TransactionTrace insert;
    insert.operations={{OperationKind::Insert,5,0,55}};
    require(detail::leaf_only_plan(tree,insert,scratch,insert_plan),"conflict insert plan");
    bool conflict=false;
    for(const auto& request:insert_plan) {
        if(request.kind!=LockKind::Node)continue;
        const auto node=static_cast<std::size_t>(request.range.StartKey%atoms);
        if(writer.acquire<WaitPolicy::NoWait>(node,request.mode).result!=TxnResult::Ok) {
            conflict=true;break;
        }
    }
    require(conflict,"scan leaf S blocks the concurrent insert");
    writer.finish();reader.finish();
    require(table.empty(),"leaf atoms released");
    // The same insert succeeds once the scan commits/releases.
    require(writer.begin_unordered(3000000000ULL).result==TxnResult::Ok,"writer restart");
    for(const auto& request:insert_plan) {
        if(request.kind!=LockKind::Node)continue;
        const auto node=static_cast<std::size_t>(request.range.StartKey%atoms);
        require(writer.acquire<WaitPolicy::NoWait>(node,request.mode).result==TxnResult::Ok,"insert after release");
    }
    writer.finish();
    require(table.empty(),"all leaf atoms free");
}
// The compact executor must produce exactly the generic real-leaf executor's
// serial result. Deneva duplicate inserts are treated as insertions for split
// protection, so a scan's leaf S fences every append in that leaf.
static void compact_leaf_equivalence() {
    WorkloadConfig config;
    config.kind=WorkloadKind::YcsbESkew;
    config.key_count=128;config.transaction_count=64;config.operations_per_transaction=5;
    config.range_length=8;config.threads=1;config.zipf_theta=0;config.deneva_ycsb_insert=true;
    const auto trace=WorkloadTrace::generate(config);
    const auto keys=detail::object_record_keys(trace);
    for(auto policy:{WaitPolicy::NoWait,WaitPolicy::WaitDie,WaitPolicy::WoundWait}) {
        BTreeLatch generic_tree,compact_tree;
        require(generic_tree.init(8)==RCOK && compact_tree.init(8)==RCOK,"equivalence tree init");
        ObjectLockManager locks;
        require(locks.init_local(keys,2*(keys.size()+trace.transactions().size()*config.operations_per_transaction)+16,1,4096),
                "equivalence object init");
        PolicyRunConfig generic;
        generic.protocol=PolicyProtocol::Hierarchy;generic.leaf_hierarchy=true;
        generic.wait_policy=policy;generic.use_coroutines=false;
        const auto expected=run_policy_workload(generic_tree,locks,trace,generic);
        PolicyRunConfig compact;
        compact.protocol=PolicyProtocol::LeafRange;compact.leaf_hierarchy=true;
        compact.wait_policy=policy;compact.use_coroutines=false;
        const auto actual=run_compact_leaf_workload(compact_tree,trace,compact);
        require(!expected.failed() && !actual.failed(),"leaf executor failure");
        require(expected.committed==actual.committed && actual.committed==trace.transactions().size(),"leaf commits");
        require(expected.checksum==actual.checksum,"leaf checksum");
        require(expected.rows_found==actual.rows_found && expected.range_reads==actual.range_reads,"leaf row accounting");
        require(generic_tree.size()==compact_tree.size(),"leaf final size");
        require(generic_tree.validate() && compact_tree.validate(),"leaf trees valid");
    }
    // Mixed point reads, updates and deletes: the compact executor's X-on-leaf
    // plus the index's exclusive erase guard must match the generic leaf plan.
    WorkloadConfig mixed_config;
    mixed_config.kind=WorkloadKind::YcsbE;
    mixed_config.key_count=64;mixed_config.transaction_count=3;
    mixed_config.operations_per_transaction=8;mixed_config.range_length=16;
    mixed_config.threads=1;mixed_config.zipf_theta=0;mixed_config.deneva_ycsb_insert=false;
    const auto mixed_trace=WorkloadTrace::from_transactions(mixed_config,{
        {1,{{OperationKind::RangeRead,0,32,0},{OperationKind::Insert,40,0,400},
            {OperationKind::Read,5,0,0},{OperationKind::Update,6,0,600},
            {OperationKind::Delete,7,0,0},{OperationKind::Read,7,0,0}}},
        {2,{{OperationKind::RangeRead,10,50,0},{OperationKind::Delete,20,0,0},
            {OperationKind::Insert,21,0,210},{OperationKind::Read,22,0,0}}},
        {3,{{OperationKind::RangeRead,0,64,0},{OperationKind::Update,40,0,401},
            {OperationKind::Delete,6,0,0},{OperationKind::Read,7,0,0}}}});
    const auto mixed_keys=detail::object_record_keys(mixed_trace);
    for(auto policy:{WaitPolicy::NoWait,WaitPolicy::WaitDie,WaitPolicy::WoundWait}) {
        BTreeLatch generic_tree,compact_tree;
        require(generic_tree.init(8)==RCOK && compact_tree.init(8)==RCOK,"mixed tree init");
        ObjectLockManager locks;
        require(locks.init_local(mixed_keys,2*(mixed_keys.size()+mixed_trace.transactions().size()*mixed_config.operations_per_transaction)+16,1,4096),
                "mixed object init");
        PolicyRunConfig generic;
        generic.protocol=PolicyProtocol::Hierarchy;generic.leaf_hierarchy=true;
        generic.wait_policy=policy;generic.use_coroutines=false;
        const auto expected=run_policy_workload(generic_tree,locks,mixed_trace,generic);
        PolicyRunConfig compact;
        compact.protocol=PolicyProtocol::LeafRange;compact.leaf_hierarchy=true;
        compact.wait_policy=policy;compact.use_coroutines=false;
        const auto actual=run_compact_leaf_workload(compact_tree,mixed_trace,compact);
        require(!expected.failed() && !actual.failed(),"mixed leaf executor failure");
        require(expected.committed==actual.committed && actual.committed==3,"mixed leaf commits");
        require(expected.checksum==actual.checksum,"mixed leaf checksum");
        require(expected.rows_found==actual.rows_found && expected.range_reads==actual.range_reads,"mixed leaf accounting");
        require(generic_tree.size()==compact_tree.size(),"mixed leaf final size");
        require(generic_tree.validate() && compact_tree.validate(),"mixed leaf trees valid");
    }
}

int main() {
    try {
        BTreeLatch tree;
        require(tree.init(4)==RCOK,"tree init");
        std::vector<std::uint64_t> values(128);
        for(idx_key_t key=0;key<32;++key) {
            values[key]=key;
            require(tree.insert(key,&values[key])==RCOK,"tree seed");
        }

        std::vector<IndexNodeSpan> scratch;
        scratch.reserve(512);
        std::vector<detail::HierarchyRequest> plan;
        plan.reserve(1024);

        TransactionTrace scan;
        scan.operations={{OperationKind::RangeRead,5,23,0}};
        require(detail::leaf_plan(tree,scan,scratch,plan),"range plan");
        require(phase_ordered(plan),"range plan parent-before-child");
        const auto* root=find_node(plan,0);
        require(root && root->mode==LockMode::IS,"range root IS");
        require(std::any_of(plan.begin(),plan.end(),[](const auto& request) {
            return request.kind==LockKind::Node && request.mode==LockMode::S && request.phase>0;
        }),"range locks real leaf S");
        require(!find_record(plan,5) && !std::any_of(plan.begin(),plan.end(),[](const auto& request) {
            return request.phase==std::numeric_limits<unsigned>::max();
        }),"range has no record phase");

        TransactionTrace read;
        read.operations={{OperationKind::Read,7,0,0}};
        require(detail::leaf_plan(tree,read,scratch,plan),"point read plan");
        require(phase_ordered(plan) && find_node(plan,0) && find_node(plan,0)->mode==LockMode::IS,"point read root IS");
        require(find_record(plan,7) && find_record(plan,7)->mode==LockMode::S &&
                find_record(plan,7)->phase==std::numeric_limits<unsigned>::max(),"point read record S last");

        TransactionTrace write;
        write.operations={{OperationKind::Update,7,0,99}};
        require(detail::leaf_plan(tree,write,scratch,plan),"point write plan");
        require(phase_ordered(plan) && find_node(plan,0) && find_node(plan,0)->mode==LockMode::IX,"point write root IX");
        require(find_record(plan,7) && find_record(plan,7)->mode==LockMode::X &&
                find_record(plan,7)->phase==std::numeric_limits<unsigned>::max(),"point write record X last");
        require(std::any_of(plan.begin(),plan.end(),[](const auto& request) {
            return request.kind==LockKind::Node && request.mode==LockMode::IX && request.phase>0;
        }),"point write leaf IX");

        TransactionTrace mixed;
        mixed.operations={{OperationKind::RangeRead,5,23,0},{OperationKind::Update,7,0,99}};
        require(detail::leaf_plan(tree,mixed,scratch,plan),"mixed plan");
        require(phase_ordered(plan) && std::any_of(plan.begin(),plan.end(),[](const auto& request) {
            return request.kind==LockKind::Node && request.mode==LockMode::SIX;
        }),"mixed leaf SIX");

        // A full leaf split must be fenced by an existing real ancestor.
        BTreeLatch split;
        require(split.init(3)==RCOK,"split init");
        for(idx_key_t key=0;key<3;++key) {
            values[key]=key;
            require(split.insert(key,&values[key])==RCOK,"split seed");
        }
        TransactionTrace insert;
        insert.operations={{OperationKind::Insert,3,0,33}};
        require(detail::leaf_plan(split,insert,scratch,plan),"split insert plan");
        require(phase_ordered(plan) && find_node(plan,0) && find_node(plan,0)->mode==LockMode::IX,
                "split insert root intent");
        require(std::any_of(plan.begin(),plan.end(),[](const auto& request) {
            return request.kind==LockKind::Node && request.mode==LockMode::X && request.range.StartKey!=0;
        }),"split insert real node X");
        const auto stale=plan;
        require(split.insert(3,&values[3])==RCOK,"split publish");
        TransactionTrace after_split;
        after_split.operations={{OperationKind::Read,3,0,0}};
        require(detail::leaf_plan(split,after_split,scratch,plan),"post-split plan");
        require(!detail::covers_hierarchy_plan(stale,plan),"post-split path requires revalidation");

        // Deleting the only key in a child can collapse the root. The
        // synthetic root X prevents a replacement root from escaping.
        BTreeLatch collapse;
        require(collapse.init(3)==RCOK,"collapse init");
        for(idx_key_t key=0;key<3;++key) {
            values[key]=key;
            require(collapse.insert(key,&values[key])==RCOK,"collapse seed");
        }
        TransactionTrace erase;
        erase.operations={{OperationKind::Delete,0,0,0}};
        require(detail::leaf_plan(collapse,erase,scratch,plan),"collapse plan");
        require(find_node(plan,0) && find_node(plan,0)->mode==LockMode::X,"collapse root X");
        const auto held=plan;
        require(collapse.erase(0)==RCOK,"collapse publish");
        TransactionTrace after_erase;
        after_erase.operations={{OperationKind::Read,1,0,0}};
        require(detail::leaf_plan(collapse,after_erase,scratch,plan),"post-collapse plan");
        require(!detail::covers_hierarchy_plan(held,plan),"post-collapse path requires revalidation");
        require(tree.validate() && split.validate() && collapse.validate(),"tree invariants");
        compact_leaf_conflict();
        compact_leaf_equivalence();

        std::cout<<"real B+tree leaf MGL plan, modes, split and root-collapse fences: OK\n";
        return 0;
    } catch(const std::exception& error) {
        std::cerr<<error.what()<<'\n';
        return 1;
    }
}
