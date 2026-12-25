#include "txn/policy_workload.h"
#include <unordered_map>
#include "concurrency_control/citron/stream.h"
#include "../src/workload/official_ycsb_e.h"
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
static void citron_check(bool bakery){
    citron::LockManagerConfig cfg; cfg.max_sessions=2; cfg.no_wait=!bakery; cfg.tree_height=11;
    citron::Stream s(cfg,11); s.prepare_lock_thread(0);
    auto u=idx_key_t(1)<<s.key_shift();
    for(auto c:{Case{0,1,0},Case{u-1,u+1,u},Case{28*u,136*u,80*u},Case{(1ULL<<63)-8,1ULL<<63,(1ULL<<63)-1}}){
        auto r=KeyRangeEnt::half_open(c.lo,c.hi),x=KeyRangeEnt::point(c.key);
        for(int scenario=0;scenario<3;scenario++){
            bool rev=scenario==1;
            auto take=[&](bool writer,txnid_t id){if(scenario==2)writer=false;return s.lock(id,writer?LockMode::X:LockMode::S,writer?x:r,LockKind::Predicate,nullptr);};
            check(take(rev,1)==RCOK,"owner");
            std::promise<void> start;
            auto f=std::async(std::launch::async,[&]{s.prepare_lock_thread(1);start.set_value();
                auto rc=take(!rev,2);check(s.unlock_all(2)==RCOK,"waiter unlock");return rc;});
            start.get_future().wait();
            if(bakery)check(f.wait_for(std::chrono::milliseconds(12))==std::future_status::timeout,"early grant");
            else check(f.get()==AbortConflict,"nowait escaped");
            check(s.unlock_all(1)==RCOK,"owner unlock");
            if(bakery)check(f.get()==RCOK,"late grant");
            check(!s.get_lock_count(),"leak");
        }
    }
    auto d=s.diagnostics();
    std::cout<<"Citron bakery="<<bakery<<" queued="<<d.queued<<" abort="<<d.lock_aborts<<" grants="<<d.lock_grants<<std::endl;
    check(d.lock_grants==(bakery?24:12),"Citron grants");
}
static std::vector<bool> kvanswers;
static void grid(PolicyProtocol p, LockKind kind,bool filter,bool batch_enabled){
    bool kv=p==PolicyProtocol::AriesKvl,pr=p==PolicyProtocol::Precision;
    BTreeLatch t;seed(t);StreamKeyLocks s(2,kind,20,filter);
    unsigned in=0,out=0,extra=0,miss=0,diff=0;
    auto writer=[&](idx_key_t k,txnid_t id){
        if(pr)return s.lock(id,LockMode::X,KeyRangeEnt::point(k),LockKind::PrecisionWrite,nullptr);
        Operation op{OperationKind::Insert,k,k,0};
        detail::KeyObservation obs;
        check(detail::observe_keys(t,op,obs),"neighbors");
        std::vector<detail::KeyRequest> plan;detail::key_plan(op,obs,p,plan);
        if(kv)check(s.lock(id,LockMode::X,KeyRangeEnt::point(id),LockKind::Record,nullptr)==RCOK,"RID");
        for(auto& q:plan){
            auto rc=s.lock(id,q.mode,q.range,q.kind,nullptr);
            if(rc!=RCOK)return rc;
            if(q.instant)check(s.unlock(id,q.range,q.kind)==RCOK,"instant");
        }
        return RCOK;
    };
    check(writer(22,2)==RCOK,"w1");auto w=writer(27,3);check(w==RCOK||w==AbortConflict,"w2");
    std::cout<<"same_gap_22_27_blocked="<<(w==AbortConflict)<<" ";
    check(s.unlock_all(2)==RCOK&&s.unlock_all(3)==RCOK&&!s.get_lock_count(),"release");
    for(idx_key_t a=0;a<105;a+=5)for(idx_key_t b=a+1;b<=110;b+=4)for(idx_key_t k=0;k<=110;k++){
        if(k&&k<=90&&k%10==0)continue;
        auto range=KeyRangeEnt::half_open(a,b);
        auto take=[&](bool scan)->RC{
            txnid_t id=scan?2:3;
            if(pr)return s.lock(id,scan?LockMode::S:LockMode::X,scan?range:KeyRangeEnt::point(k),scan?kind:LockKind::PrecisionWrite,nullptr);
            Operation op{scan?OperationKind::RangeRead:OperationKind::Insert,scan?a:k,scan?b:k,0};
            detail::KeyObservation obs;
            if(scan)check(detail::observe_kvl_scan(t,range,obs,nullptr,kv?nullptr:&t),"plan");
            else check(detail::observe_keys(t,op,obs),"neighbors");
            std::vector<detail::KeyRequest> plan;detail::key_plan(op,obs,p,plan);
            if(scan){
                if(!batch_enabled){
                    for(auto& q:plan){
                        auto rc=s.lock(id,q.mode,q.range,q.kind,nullptr);
                        if(rc!=RCOK)return rc;
                    }
                    return RCOK;
                }
                std::vector<KeyRangeEnt> batch;
                for(auto& q:plan)batch.push_back(q.range);
                if(batch.size()>1 && plan.front().mode==LockMode::GraefeNS)return s.lock_graefe_scan(id,batch);
                return s.lock_batch(id,plan.at(0).mode,batch,kind,nullptr);
            }
            if(kv)check(s.lock(id,LockMode::X,KeyRangeEnt::point(id),LockKind::Record,nullptr)==RCOK,"RID");
            for(auto& q:plan){
                auto rc=s.lock(id,q.mode,q.range,q.kind,nullptr);
                if(rc!=RCOK)return rc;
                if(q.instant)check(s.unlock(id,q.range,q.kind)==RCOK,"instant");
            }
            return RCOK;
        };
        for(bool rev:{false,true}){
            check(take(rev)==RCOK,"first");
            auto rc=take(!rev);
            check(rc==RCOK || rc==AbortConflict,"rc");
            if(kv)kvanswers.push_back(rc==RCOK);else diff+=(kvanswers.at(in+out)!=(rc==RCOK));
            if(a<=k&&k<b){++in;miss+=rc==RCOK;}else{++out;extra+=rc==AbortConflict;}
            check(s.unlock_all(2)==RCOK&&s.unlock_all(3)==RCOK&&!s.get_lock_count(),"release");
        }
    }
    std::cout<<"inside="<<in<<" missed="<<miss<<" outside="<<out<<" conservative="<<extra<<" diff_vs_kvl="<<diff<<std::endl;
    check(!miss,"missed inside");
    check((w==AbortConflict)==(p==PolicyProtocol::GraefeModes),"gap compatibility");
    check(extra==(pr?0u:p==PolicyProtocol::GraefeModes?5372u:7888u),"outside decisions");
    if(p==PolicyProtocol::LometKrl)check(!diff,"next key decisions changed");
}
static void ppl_state(bool write_first,bool legacy=false){
    BTreeGriffin tree;tree.enable_ppl(1,legacy);seed(tree);tree.prepare_thread(0,1);
    auto r=KeyRangeEnt::half_open(21,29);
    auto read=[&](bool expect){
        BTreeGriffin::Transaction tx(&tree,0);std::vector<KeyValue> rows;
        try{tx.scan(r,rows);}catch(const IndexSyncPending& e){check(!e.active,"active writer unexpected");tx.finish(false);return false;}
        check(rows.size()==size_t(expect),"PPL visibility");tx.finish(true);return true;
    };
    auto write=[&]{
        BTreeGriffin::Transaction tx(&tree,0);auto rc=tx.write({25,&value,false});
        check(rc==RCOK||rc==AbortConflict,"write status");tx.finish(rc==RCOK);return rc==RCOK;
    };
    check(write_first?write():read(false),"first");
    int n=0;
    while(n<1000 && !(write_first?read(true):write()))++n;
    tree.wait_synced();
    bool ok=write_first?read(true):(n==1000?write():true);
    tree.wait_synced();
    std::cout<<"PPL legacy="<<legacy<<" one worker "<<(write_first?"insert->scan":"scan->insert")<<" rejected="<<n<<" after drain="<<ok<<std::endl;
    check(ok && n==(legacy?1000:0),"unexpected PPL progress");
}
static void generator(bool legacy){
    unsetenv("RRL_YCSBE_SCAN_1_64");
    WorkloadConfig c;c.kind=WorkloadKind::YcsbE;c.key_count=100000;c.transaction_count=10000;
    c.seed=8;c.zipf_theta=1.5;c.request_distribution="zipfian";c.insert_placement=legacy?InsertPlacement::HotUniqueLegacy:InsertPlacement::HotUnique;
    OfficialYcsbEStream stream(c,1,false,true);workload_detail::OfficialYcsbEKeyChooser picker(c);
    std::set<idx_key_t> keys,empty;
    for(idx_key_t i=0;i<c.key_count;i++)keys.insert(ycsb_string_order_key(i));
    unsigned ins=0,scans=0,fb=0,same=0,first=0,checked=0,hits=0;
    std::unordered_map<idx_key_t,idx_key_t> last_fence;
    TransactionTrace t;
    for(int j=0;j<300000;j++){
        check(stream.next(0,t,std::chrono::steady_clock::time_point::max()),"next");
        auto& o=t.operations.at(0);
        std::mt19937_64 rng(c.seed+t.txn_id*0x9e3779b97f4a7c15ULL);
        auto read=std::bernoulli_distribution(.95)(rng);
        auto k=picker.next(rng,c.key_count+ins-1,c.key_count+ins,empty);
        auto hot=ycsb_string_order_key(k);
        if(read){
            ++scans;
            check(o.kind==OperationKind::RangeRead && o.key==(legacy?ycsb_string_order_key(ycsb_hash_key(k)):hot),"read mapping");
            auto it=keys.lower_bound(o.key);
            auto left=std::uniform_int_distribution<size_t>(1,100)(rng);
            idx_key_t end=o.key+1;
            while(it!=keys.end()&&left){end=*it+1;++it;--left;}
            if(it!=keys.end())end=*it;
            check(end==o.end_key,"endpoint");
            same+=(o.key<=hot && hot<end);
            // Save an actual scan, then test the next real insert drawn
            // at that logical anchor, independently of the chosen mapping.
            last_fence[k]=end;
        }else{
            ++ins;
            check(o.kind==OperationKind::Insert&&keys.insert(o.key).second,"unique");
            check(t.insert_anchor==hot,"anchor");
            if(auto it=last_fence.find(k);it!=last_fence.end()){
                ++checked;
                hits+=((legacy?ycsb_string_order_key(ycsb_hash_key(k)):hot)<=o.key && o.key<it->second);
                last_fence.erase(it);
            }
            if(o.key<hot||o.key>hot+(legacy?4096ULL:(1ULL<<32))){if(!fb)first=ins;++fb;}
        }
        stream.complete(0,t,true);
    }
    std::cout<<"paired scans/inserts="<<checked<<" covered="<<hits<<std::endl;
    check(checked>4096 && (legacy? hits<checked : hits==checked),"paired key coverage");
    if(legacy)check(fb>0 && same<scans,"legacy controls");
    else check(fb==0 && same==scans,"misaligned or exhausted");
    std::cout<<"legacy="<<legacy<<" stream scans="<<scans<<" same_draw_anchor_in_scan="<<same<<" inserts="<<ins<<" outside_gap="<<fb<<" first_insert_outside="<<first<<std::endl;
}

// A pre-existing scan blocks the instant probe. A later reader with an
// obsolete plan must see a changed key list after publication.
static void instant_probe(bool filter,idx_key_t key){
    BTreeLatch tree;seed(tree);
    StreamKeyLocks slots(2,LockKind::NextKey,8,filter);
    auto range=KeyRangeEnt::half_open(key-1,key+2);
    detail::KeyObservation before,after,ins;
    check(detail::observe_kvl_scan(tree,range,before),"read plan");
    Operation op{OperationKind::Insert,key,key,0};
    check(detail::observe_keys(tree,op,ins),"insert plan");
    std::vector<detail::KeyRequest> plan;
    detail::key_plan(op,ins,PolicyProtocol::AriesKvl,plan);
    check(plan.size()==2,"expected distinct key");
    const auto successor=plan.front().range;
    auto take=[&](txnid_t id,LockMode mode,KeyRangeEnt r,LockKind kind){
        check(slots.lock(id,mode,r,kind,nullptr)==RCOK,"grant");
    };
    take(2,LockMode::S,successor,LockKind::NextKey);
    take(3,LockMode::X,KeyRangeEnt::point(3),LockKind::Record);
    take(3,LockMode::IX,plan.back().range,LockKind::NextKey);
    auto publish=[&]{
        return tree.insert_duplicate_guarded(key,&value,[&](const IndexKeyNeighbors& current){
            check(!current.present,"unexpected duplicate");
            auto rc=slots.instant_successor(3,successor);
            check(slots.get_lock_count(3)==2,"instant lock leaked");
            return rc==RCOK;
        });
    };
    check(publish()==Abort && tree.scan_range(range).empty(),"protected insert");
    check(slots.unlock_all(2)==RCOK && publish()==RCOK,"retry insert");
    take(4,LockMode::S,successor,LockKind::NextKey);
    check(detail::observe_kvl_scan(tree,range,after) &&
        !detail::same_observation(before,after,true),"accepted stale read");
    check(slots.unlock_all(4)==RCOK && slots.unlock_all(3)==RCOK &&
          !slots.get_lock_count(),"cleanup");
}

// Synchronize two clients before publication and keep successful requests
// live until both decisions are recorded. This isolates admission from index
// validation, instant unlocks, retries and the scheduling of transaction end.
static void publication_race(LockKind kind, bool serial = false) {
    StreamKeyLocks locks(2, kind, 2, true, serial);
    auto range = KeyRangeEnt::half_open(21,29);
    auto point = KeyRangeEnt::point(25);
    auto reader = LockMode::S, writer = LockMode::X;
    auto write_kind = kind;
    if (kind == LockKind::PrecisionPredicate) {
        write_kind = LockKind::PrecisionWrite;
    } else if (kind == LockKind::NextKey) {
        range = point = KeyRangeEnt::point(30);
        range.has_name = point.has_name = true;
        range.name_key = point.name_key = 30;
        writer = LockMode::IX;
    } else if (kind == LockKind::LometKeyRange) {
        range = point = detail::lomet_krl(true,20,30);
        reader = LockMode::LometS_N;
        writer = LockMode::LometIIn_N;
    } else {
        range = point = KeyRangeEnt::open(20,30);
        reader = LockMode::GraefeNS;
        writer = LockMode::GraefeNX;
    }
    constexpr int rounds = 10000;
    std::atomic<int> start{0}, decided{0}, release{0}, done{0};
    RC result = ERROR;
    std::thread peer([&] {
        for (int i=1; i<=rounds; ++i) {
            while (start != i) std::this_thread::yield();
            result = locks.lock(3,writer,point,write_kind,nullptr);
            decided = i;
            while (release != i) std::this_thread::yield();
            if (locks.unlock_all(3)!=RCOK) std::abort();
            done = i;
        }
    });
    unsigned both=0, neither=0, errors=0;
    for (int i=1; i<=rounds; ++i) {
        start = i;
        auto rc = locks.lock(2,reader,range,kind,nullptr);
        while (decided != i) std::this_thread::yield();
        both += rc==RCOK && result==RCOK;
        neither += rc==AbortConflict && result==AbortConflict;
        errors += (rc!=RCOK && rc!=AbortConflict) || (result!=RCOK && result!=AbortConflict);
        release = i;
        errors += locks.unlock_all(2)!=RCOK;
        while (done != i) std::this_thread::yield();
    }
    peer.join();
    std::cout<<"publication kind="<<int(kind)<<" serial="<<serial<<" both="<<both
             <<" neither="<<neither<<" errors="<<errors<<std::endl;
    check(!both && !errors && !locks.get_lock_count(),"incompatible grants or cleanup");
    if (serial) check(!neither,"serialized pair made no progress");
}

int main(){
    int failed=0;
    auto run=[&](const char* name,auto f){
        try{f();std::cout<<"PASS "<<name<<std::endl;}
        catch(const std::exception& e){++failed;std::cerr<<"FAIL "<<name<<" "<<e.what()<<std::endl;}
    };
    run("slot publication",[]{
        for (auto kind : {LockKind::NextKey, LockKind::LometKeyRange, LockKind::GraefeKeyRange,
                          LockKind::PrecisionPredicate}) publication_race(kind);
        publication_race(LockKind::PrecisionPredicate,true);
    });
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

    run("Middle",[]{for(auto c:cases)deneva(leaf::Granularity::Middle,c);});
    run("aligned stream",[]{generator(false);generator(true);});
    run("PPL progress",[]{ppl_state(true);ppl_state(false);ppl_state(true,true);ppl_state(false,true);});
    run("Citron No-Wait",[]{citron_check(false);});
    run("Citron Bakery",[]{citron_check(true);});
    for(bool filter:{false,true}){
        run("instant IX",[&]{for(auto k:{5,25,99})instant_probe(filter,k);});
        for(bool batch:{false,true})run("conflict grid",[&]{
            kvanswers.clear();
            grid(PolicyProtocol::AriesKvl,LockKind::NextKey,filter,batch);
            grid(PolicyProtocol::LometKrl,LockKind::LometKeyRange,filter,batch);
            grid(PolicyProtocol::GraefeModes,LockKind::GraefeKeyRange,filter,batch);
            grid(PolicyProtocol::Precision,LockKind::PrecisionPredicate,filter,batch);
        });
    }
    return failed?1:0;
}
