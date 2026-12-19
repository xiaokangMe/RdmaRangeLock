#include "txn/policy_workload.h"
#include "concurrency_control/lock_manager/stream_key_locks.h"
#include "concurrency_control/griffin/griffin.h"
#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"
#include "../src/concurrency_control/key_range/key_range_plan.h"
#include <future>
#include <iostream>
#include <stdexcept>
using namespace rrl;
static void check(bool ok,const char* msg){if(!ok)throw std::runtime_error(msg);}
struct Case {idx_key_t lo,hi,key;};
static const Case cases[]={{10,40,25},{21,29,24},{1,8,3},{91,120,98},{12,80,12},{10,61,59},{0,100,95}};
static uint64_t value=1;
template<class T> void seed(T& tree){
    check(tree.init(4)==RCOK,"init");
    for(unsigned k=10;k<=90;k+=10)check(tree.insert(k,&value)==RCOK,"seed");
}
static void slots(PolicyProtocol protocol,LockKind kind,Case c){
    BTreeLatch tree;seed(tree);
    if(c.hi>UINT32_MAX)
        for(idx_key_t i=1;i<=9;++i)check(tree.insert(i<<34,&value)==RCOK,"wide seed");
    // Exercise the duplicate-aware lookup used after the first KVL insert.
    const bool kvl=protocol==PolicyProtocol::AriesKvl;
    if(kvl)for(unsigned i=0;i<8;++i)
        check(tree.insert_duplicate(40,&value)==RCOK,"duplicate seed");
    IndexKeyNeighbors observed;
    StreamKeyLocks locks(2,kind,16);
    auto range=KeyRangeEnt::half_open(c.lo,c.hi);
    auto acquire=[&](txnid_t id,bool scan){
        Operation op{scan?OperationKind::RangeRead:OperationKind::Insert,scan?c.lo:c.key,scan?c.hi:c.key,0};
        if(protocol==PolicyProtocol::Precision)
            return locks.lock(id,scan?LockMode::S:LockMode::X,scan?range:KeyRangeEnt::point(c.key),
                scan?LockKind::PrecisionPredicate:LockKind::PrecisionWrite,nullptr);
        detail::KeyObservation before;
        if(scan)check(detail::observe_kvl_scan(tree,range,before,nullptr,kvl?nullptr:&tree),"scan plan");
        else check(detail::observe_keys(tree,op,before),"observe");
        if(!scan && kvl)observed=before.lower;
        if(!scan && kvl)
            check(locks.lock(id,LockMode::X,KeyRangeEnt::point(id),LockKind::Record,nullptr)==RCOK,"RID");
        std::vector<detail::KeyRequest> plan;
        detail::key_plan(op,before,protocol,plan);
        check(!plan.empty(),"empty plan");
        if(scan && plan.size()>1 && plan.front().mode==LockMode::GraefeNS){
            std::vector<KeyRangeEnt> batch;
            for(auto& r:plan)batch.push_back(r.range);
            auto rc=locks.lock_graefe_scan(id,batch);
            if(rc!=RCOK)return rc;
        }else for(size_t i=0;i<plan.size();){
            auto& r=plan[i++];
            RC rc;
            if(r.range.has_name){
                std::vector<KeyRangeEnt> batch{r.range};
                while(i<plan.size() && plan[i].range.has_name && plan[i].mode==r.mode)batch.push_back(plan[i++].range);
                rc=locks.lock_batch(id,r.mode,batch,r.kind,nullptr);
            }else rc=locks.lock(id,r.mode,r.range,r.kind,nullptr);
            if(rc!=RCOK)return rc;
            if(r.instant)check(locks.unlock(id,r.range,r.kind)==RCOK,"instant");
        }
        if(scan){
            detail::KeyObservation after;
            std::vector<KeyValue> rows;
            check(detail::observe_kvl_scan(tree,range,after,&rows,kvl?nullptr:&tree) &&
                  detail::same_observation(before,after,true),"scan verification");
            check(rows.size()==tree.scan_range(range).size(),"scan rows");
        }
        return RCOK;
    };
    auto release=[&](txnid_t id){check(locks.unlock_all(id)==RCOK,"release");};
    check(acquire(2,true)==RCOK,"reader");
    auto before=tree.scan_range(range);
    auto writer=std::async(std::launch::async,[&]{
        auto rc=acquire(3,false);
        if(rc==RCOK)check(tree.insert(c.key,&value)==RCOK,"write");
        release(3);return rc;
    });
    check(writer.get()==AbortConflict,"writer entered protected predicate");
    check(tree.scan_range(range).size()==before.size(),"phantom");
    release(2);
    check(acquire(5,false)==RCOK,"retry");
    check(std::async(std::launch::async,[&]{return acquire(4,true);}).get()==AbortConflict,"reader missed active writer");
    release(4);
    auto inserted=kvl?tree.insert_duplicate_guarded(c.key,&value,[&](const IndexKeyNeighbors& current){
        return observed.present==current.present && (observed.present ||
            (current.has_successor==observed.has_successor &&
             (!observed.has_successor || observed.successor==current.successor)));
    }):tree.insert(c.key,&value);
    check(inserted==RCOK,"commit");release(5);
    check(acquire(6,true)==RCOK && tree.scan_range(range).size()==before.size()+1,"later scan");
    release(6);check(!locks.get_lock_count(),"lock leak");
}
static void deneva(leaf::Granularity g,Case c){
    using S=leaf::Status;
    leaf::Index tree(8,leaf::Isolation::Strict2PL,leaf::WaitPolicy::NoWait,std::chrono::milliseconds(100),g);
    auto load=tree.begin();
    for(unsigned k=10;k<=90;k+=10)check(tree.insert(*load,{k,k,k})==S::Ok,"seed");
    check(tree.commit(*load)==S::Ok,"load commit");
    auto r=tree.begin();std::vector<leaf::Entry> rows,again;
    check(tree.scan(*r,c.lo,c.hi,rows)==S::Ok,"scan");
    auto insert=[&]{
        auto w=tree.begin();auto rc=tree.insert(*w,{c.key,1000,1});
        if(rc==S::Ok)check(tree.commit(*w)==S::Ok,"commit");
        else check(tree.abort(*w)==S::Ok,"abort");
        return rc;
    };
    check(std::async(std::launch::async,insert).get()==S::Conflict,"leaf insert escaped");
    check(tree.scan(*r,c.lo,c.hi,again)==S::Ok && rows==again,"leaf phantom");
    check(tree.commit(*r)==S::Ok && insert()==S::Ok,"leaf retry");
    auto next=tree.begin();again.clear();
    check(tree.scan(*next,c.lo,c.hi,again)==S::Ok && again.size()==rows.size()+1,"later scan");
    check(tree.commit(*next)==S::Ok && tree.validate(),"leaf validate");
}
static void griffin(bool ppl){
    BTreeGriffin tree;if(ppl)tree.enable_ppl(2);seed(tree);tree.prepare_thread(0,2);
    for(auto c:cases){
        auto range=KeyRangeEnt::half_open(c.lo,c.hi);
        BTreeGriffin::Transaction r(&tree,0);std::vector<KeyValue> rows;
        r.scan(range,rows);
        auto insert=[&]{
            BTreeGriffin::Transaction w(&tree,1);
            auto rc=w.write({c.key,&value,false});w.finish(rc==RCOK);return rc;
        };
        check(std::async(std::launch::async,insert).get()==AbortConflict,"Griffin insert escaped");
        void* v=nullptr;check(!tree.lookup(c.key,v),"visible blocked key");
        r.finish(true);tree.wait_synced();
        BTreeGriffin::Transaction w(&tree,1);
        check(w.write({c.key,&value,false})==RCOK,"Griffin retry");
        bool rejected=std::async(std::launch::async,[&]{
            BTreeGriffin::Transaction other(&tree,0);std::vector<KeyValue> data;
            try{other.scan(range,data);}catch(const IndexSyncPending&){return true;}return false;
        }).get();
        check(rejected,"Griffin missed active writer");
        w.finish(true);tree.wait_synced();
        check(tree.scan_range(range).size()==rows.size()+1,"Griffin later scan");tree.wait_synced();
    }
}
// An insert that splits a leaf must keep both halves protected until end.
// Probe below the inserted key so row locks cannot hide a missing leaf X.
static void split_guard(leaf::Granularity g){
    using S=leaf::Status;
    for(bool commit:{false,true})for(unsigned n:{3u,5u}){
        leaf::Index tree(4,leaf::Isolation::Strict2PL,leaf::WaitPolicy::NoWait,std::chrono::milliseconds(100),g);
        std::vector<leaf::Entry> seed_rows;
        for(unsigned i=1;i<=n;++i)seed_rows.push_back({10*i,i,i});
        tree.load(seed_rows);
        auto w=tree.begin();
        check(tree.insert(*w,{10*n+10,1000,1})==S::Ok,"split write");
        auto probe=[&]{
            auto r=tree.begin();std::vector<leaf::Entry> rows;
            auto rc=tree.scan(*r,10*n,10*n+1,rows);
            tree.abort(*r);return rc;
        };
        auto rc=std::async(std::launch::async,probe).get();
        check((commit?tree.commit(*w):tree.abort(*w))==S::Ok,"split finish");
        check(tree.size()==n+unsigned(commit),"split outcome");
        check(rc==S::Conflict,"split released new leaf X before commit");
        check(probe()==S::Ok && tree.validate(),"split cleanup");
    }
}
// Change membership between planning and the second pass. Identical row
// counts do not imply the same lock names, especially for an empty gap.
static void kvl_revalidation(){
    for(auto c:{Case{11,19,15},Case{11,19,19},Case{11,19,18},Case{92,100,102},
                Case{10,40,32},Case{12,39,39}}){
        BTreeLatch tree;seed(tree);
        const auto range=KeyRangeEnt::half_open(c.lo,c.hi);
        detail::KeyObservation before,after;
        check(detail::observe_kvl_scan(tree,range,before),"initial KVL scan");
        detail::KeyObservation initial,current;
        check(detail::observe_kvl_scan(tree,range,initial,nullptr,&tree),"initial composite scan");
        check(tree.insert_duplicate(c.key,&value)==RCOK,"interleaved insert");
        check(detail::observe_kvl_scan(tree,range,current,nullptr,&tree) &&
              !detail::same_observation(initial,current,true),"stale composite plan accepted");
        std::vector<KeyValue> rows;
        check(detail::observe_kvl_scan(tree,range,after,&rows),"repeat KVL scan");
        check(!detail::same_observation(before,after,true),"stale KVL plan accepted");
    }
    BTreeLatch tree;seed(tree);
    for(unsigned i=0;i<16;++i)check(tree.insert_duplicate(40,&value)==RCOK,"duplicate run");
    for(idx_key_t lo=0;lo<=100;++lo)for(idx_key_t hi=lo+1;hi<=101;++hi){
        Operation op{OperationKind::RangeRead,lo,hi,0};
        detail::KeyObservation ref,actual;
        std::vector<KeyValue> rows;
        const auto range=KeyRangeEnt::half_open(lo,hi);
        check(detail::observe_keys(tree,op,ref),"reference KVL plan");
        check(detail::observe_kvl_scan(tree,range,actual,&rows),"new KVL plan");
        std::vector<detail::KeyRequest> a,b;
        detail::key_plan(op,ref,PolicyProtocol::AriesKvl,a);
        detail::key_plan(op,actual,PolicyProtocol::AriesKvl,b);
        check(a.size()==b.size(),"KVL name count");
        for(size_t i=0;i<a.size();++i)
            check(a[i].range.has_start==b[i].range.has_start &&
                  a[i].range.StartKey==b[i].range.StartKey &&
                  a[i].mode==b[i].mode && a[i].kind==b[i].kind,"KVL lock name");
        check(detail::observe_kvl_scan(tree,range,actual,&rows,&tree),"composite scan");
        for(auto protocol:{PolicyProtocol::LometKrl,PolicyProtocol::GraefeModes}){
            detail::key_plan(op,ref,protocol,a);
            detail::key_plan(op,actual,protocol,b);
            check(a.size()==b.size(),"composite count");
            for(size_t i=0;i<a.size();++i){
                const auto& x=a[i].range;
                const auto& y=b[i].range;
                check(x.has_start==y.has_start && x.has_end==y.has_end &&
                      x.StartKey==y.StartKey && x.EndKey==y.EndKey &&
                      x.start_bound==y.start_bound && x.end_bound==y.end_bound &&
                      x.has_name==y.has_name && x.name_key==y.name_key &&
                      a[i].mode==b[i].mode && a[i].kind==b[i].kind &&
                      a[i].instant==b[i].instant,"composite lock mismatch");
            }
        }
        const auto refrows=tree.scan_range(range);
        check(rows.size()==refrows.size(),"KVL result length");
        for(size_t i=0;i<rows.size();++i)
            check(rows[i].key==refrows[i].key && rows[i].value==refrows[i].value,"KVL row mismatch");
    }
}
int main(){
    int failed=0;
    auto run=[&](const char* name,auto f){
        try{f();std::cout<<"PASS "<<name<<std::endl;}
        catch(const std::exception& e){++failed;std::cerr<<"FAIL "<<name<<" "<<e.what()<<std::endl;}
    };
    run("KRL",[]{for(auto c:cases)slots(PolicyProtocol::LometKrl,LockKind::LometKeyRange,c);});
    run("Prior-Key",[]{for(auto c:cases)slots(PolicyProtocol::GraefeModes,LockKind::GraefeKeyRange,c);});
    run("KVL",[]{for(auto c:cases)slots(PolicyProtocol::AriesKvl,LockKind::NextKey,c);});
    run("Graefe mixed scan",[]{
        constexpr auto kind=LockKind::GraefeKeyRange;
        StreamKeyLocks locks(2,kind,4);
        std::vector<KeyRangeEnt> units{KeyRangeEnt::open(10,20),KeyRangeEnt::half_open(20,30)};
        auto key=[&](idx_key_t k){return locks.lock(3,LockMode::GraefeXN,KeyRangeEnt::point(k),kind,nullptr);};
        check(locks.lock_graefe_scan(2,units)==RCOK,"mixed grant");
        check(key(10)==RCOK,"NS must not cover predecessor key");
        check(key(20)==AbortConflict,"S must cover unit key");
        check(locks.unlock_all(3)==RCOK && locks.unlock_all(2)==RCOK,"mixed cleanup");
        check(key(20)==RCOK,"writer grant");
        check(locks.lock_graefe_scan(2,units)==AbortConflict && !locks.get_lock_count(2),
              "failed mixed batch leaked gap");
        check(locks.unlock_all(3)==RCOK,"writer cleanup");
    });
    run("wide composite intervals",[]{
        const idx_key_t step=idx_key_t(1)<<34;
        for(auto c:{Case{step+1,5*step,4*step+3}, Case{8*step,10*step,9*step+2},
                    Case{2*step+1,3*step-1,2*step+2}}){
            slots(PolicyProtocol::LometKrl,LockKind::LometKeyRange,c);
            slots(PolicyProtocol::GraefeModes,LockKind::GraefeKeyRange,c);
        }
    });
    run("KVL revalidation",kvl_revalidation);
    run("Precision",[]{for(auto c:cases)slots(PolicyProtocol::Precision,LockKind::PrecisionPredicate,c);});
    run("Single",[]{for(auto c:cases)deneva(leaf::Granularity::Single,c);});
    run("Double",[]{for(auto c:cases)deneva(leaf::Granularity::Double,c);});
    run("Single split",[]{split_guard(leaf::Granularity::Single);});
    run("Double split",[]{split_guard(leaf::Granularity::Double);});
    run("Griffin",[]{griffin(false);});run("Griffin-PPL",[]{griffin(true);});
    return failed?1:0;
}
