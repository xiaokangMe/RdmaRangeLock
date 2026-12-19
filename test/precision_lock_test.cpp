#include "concurrency_control/lock_manager/stream_key_locks.h"
#include "precision_contract.h"
#include "../src/concurrency_control/precision/precision_plan.h"
#include <atomic>
#include <iostream>
#include <thread>

using namespace rrl;
static void check_kvl_slots() {
    using precision_contract::require;
    StreamKeyLocks slots(4,LockKind::NextKey,4);
    IRangeLockManager& table=slots;
    const auto rid=LockKind::Record, key=LockKind::NextKey;
    const auto a=KeyRangeEnt::point(12), b=KeyRangeEnt::point(13);
    const auto c=KeyRangeEnt::point(idx_key_t{1}<<55), eof=KeyRangeEnt::unbounded();
    require(table.lock(4,LockMode::X,a,rid)==RCOK,"KVL insert RID");
    require(table.lock(5,LockMode::S,a,key)==RCOK,"KVL separate namespaces");
    require(table.lock(6,LockMode::X,a,rid)==AbortConflict,"same RID");
    require(table.lock(4,LockMode::IX,b,key)==RCOK,"coarse overlap requires exact check");
    require(table.lock(4,LockMode::IX,a,key)==AbortConflict,"reject extension");
    require(table.lock(6,LockMode::S,b,key)==AbortConflict,"prior name survives rollback");
    require(slots.lock_batch(4,LockMode::IX,{c,eof},key,nullptr)==RCOK,"publish name batch");
    require(table.lock(6,LockMode::S,c,key)==AbortConflict,"finite name");
    require(table.lock(6,LockMode::S,eof,key)==AbortConflict,"EOF");
    table.unlock_all(4);table.unlock_all(5);
    require(table.lock(8,LockMode::S,eof,key)==RCOK,"slot reuse");
    require(table.lock(9,LockMode::IX,eof,key)==AbortConflict,"EOF reverse");
    table.unlock_all(8);
    // Race a scan with the transition from RID-only to IX. Keep all
    // successful grants live until both checks have completed.
    for(unsigned i=0;i<256;++i){
        const auto name=i%2?eof:c;
        require(table.lock(12,LockMode::X,a,rid)==RCOK,"RID before IX");
        std::atomic<unsigned> ready{0};
        RC r=ERROR,w=ERROR;
        std::thread reader([&]{
            ++ready;while(ready.load()<2)std::this_thread::yield();
            r=slots.lock_batch(13,LockMode::S,{b,name},key,nullptr);
        });
        ++ready;while(ready.load()<2)std::this_thread::yield();
        w=table.lock(12,LockMode::IX,name,key);
        reader.join();
        require((r==AbortConflict || w==AbortConflict) && (r==RCOK || r==AbortConflict) &&
                (w==RCOK || w==AbortConflict),"KVL scan and IX both granted");
        table.unlock_all(12);table.unlock_all(13);
    }
    require(!table.get_lock_count(),"KVL no leaked locks");
}
static void check_stream_precision() {
    using precision_contract::require;
    StreamKeyLocks slots(4, LockKind::PrecisionPredicate, 1);
    IRangeLockManager& table=slots;
    const auto read=LockKind::PrecisionPredicate, write=LockKind::PrecisionWrite;
    const auto scan=KeyRangeEnt::half_open(10,20);
    const auto point=KeyRangeEnt::point(10);
    require(table.lock(4,LockMode::S,scan,read)==RCOK,"scan");
    require(table.lock(5,LockMode::S,scan,read)==RCOK,"scan sharing");
    require(table.lock(6,LockMode::X,point,write)==AbortConflict,"closed lower bound");
    require(table.lock(6,LockMode::X,KeyRangeEnt::point(20),write)==RCOK,"open upper bound");
    require(table.lock(7,LockMode::X,KeyRangeEnt::point(20),write)==AbortConflict,"write versus write");
    require(table.lock(7,LockMode::X,scan,write)==ERROR,"reject non-point write");
    require(table.lock(7,LockMode::X,point,LockKind::PrecisionUpdate)==ERROR,"reject unfused update");
    require(table.get_lock_count()==3,"only successful grants retained");
    for(auto id:{4,5,6}) require(table.unlock_all(id)==RCOK,"release");
    require(table.lock(8,LockMode::X,point,write)==RCOK,"reuse slot");
    require(table.lock(9,LockMode::S,scan,read)==AbortConflict,"write before scan");
    require(table.unlock_all(8)==RCOK,"release reused slot");
    // Two tentative publications may both back out. Never grant both.
    for(unsigned round=0;round<200;++round) {
        std::atomic<unsigned> ready{0};
        RC a=ERROR,b=ERROR;
        std::thread reader([&]{++ready;while(ready.load()<2)std::this_thread::yield();
            a=table.lock(12,LockMode::S,scan,read);});
        std::thread writer([&]{++ready;while(ready.load()<2)std::this_thread::yield();
            b=table.lock(13,LockMode::X,point,write);});
        reader.join();writer.join();
        require((a==AbortConflict || b==AbortConflict) && (a==RCOK || a==AbortConflict) &&
                (b==RCOK || b==AbortConflict),"stream conflicting publication");
        table.unlock_all(12);table.unlock_all(13);
    }
    require(!table.get_lock_count(),"no leaked stream locks");
}
int main() {try {
    check_stream_precision();
    check_kvl_slots();
    LockManager locks;precision_contract::check(locks);
    for(auto kind:{OperationKind::Read,OperationKind::Update,OperationKind::Insert,OperationKind::Delete}) {
        std::vector<RangeLock> plan;
        Operation op{kind,42,0,0};
        const auto add=[&](LockMode m,const KeyRangeEnt& r,LockKind k){plan.push_back({1,m,k,r});return true;};
        precision_contract::require(detail::precision_point(op,add),"plan success");
        precision_contract::require(plan.size()==(kind==OperationKind::Read?1:2),"implicit read in all writes");
        precision_contract::require(plan[0].kind==LockKind::PrecisionPredicate,"read before update");
        if(plan.size()==2)precision_contract::require(plan[1].kind==LockKind::PrecisionUpdate,"actual tuple Lu");
    }
    // Force simultaneous requests, keep both grants alive until both reply.
    // Atomic check+publication must never let a conflicting Lp/Lu pair pass.
    for(unsigned round=0;round<200;++round) {
        std::atomic<unsigned> ready{0},done{0};std::atomic<bool> go{false};
        RC r[2]={ERROR,ERROR};
        std::thread a([&]{++ready;while(!go.load())std::this_thread::yield();
            r[0]=locks.lock(101,LockMode::S,KeyRangeEnt::closed(0,1000),LockKind::PrecisionPredicate);
            ++done;while(done.load()!=2)std::this_thread::yield();});
        std::thread b([&]{++ready;while(!go.load())std::this_thread::yield();
            r[1]=locks.lock(102,LockMode::X,KeyRangeEnt::point(63),LockKind::PrecisionUpdate);
            ++done;while(done.load()!=2)std::this_thread::yield();});
        while(ready.load()!=2)std::this_thread::yield();
        go=true;a.join();b.join();
        precision_contract::require((r[0]==RCOK && r[1]==AbortConflict) ||
                                   (r[1]==RCOK && r[0]==AbortConflict),"atomic Lp/Lu publication race");
        locks.unlock_all(101);locks.unlock_all(102);
    }
    precision_contract::require(locks.get_lock_count()==0,"no leaked metadata");
    std::cout<<"Jordan1981 Lp/Lu, implicit read, Griffin membership/value separation and publication races: OK\n";
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}}
