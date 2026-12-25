#include "concurrency_control/griffin/griffin.h"
#include <atomic>
#include <chrono>
#include <future>
#include <functional>
#include <iostream>
#include <thread>
#include <vector>

namespace rrl {
struct BTreeGriffinTestPeer {
    static void before_sync(BTreeGriffin&,std::function<void()>);
    static void after_hash_batch(BTreeGriffin&,std::function<void()>);
};
}
using namespace rrl;
#define CHECK(x) do {if(!(x))throw std::runtime_error(#x);}while(0)
struct SyncGate {
    std::promise<void> reached,release;
    std::shared_future<void> released=release.get_future().share();
    std::atomic<bool> first{true};
    void enter() {
        if(first.exchange(false)) {
            reached.set_value();
            if(released.wait_for(std::chrono::seconds(10))!=std::future_status::ready)
                throw std::runtime_error("test synchronization deadline");
        }
    }
};
static bool rejects_unsynced(BTreeGriffin& tree,const KeyRangeEnt& range){
    try {tree.scan_range(range);}
    catch(const IndexSyncPending&){return true;}
    return false;
}
int main(){try {
    std::uint64_t a=10,b=20,c=30;
    // Pause after the committed hash write, before ordered replication.
    BTreeGriffin tree(4);CHECK(tree.init(4)==RCOK);CHECK(tree.init(4)==ERROR);
    CHECK(tree.insert(1,&a)==RCOK);CHECK(tree.insert(99,&b)==RCOK);
    SyncGate gate;
    BTreeGriffinTestPeer::before_sync(tree,[&]{gate.enter();});
    tree.prepare_thread(0,16);
    CHECK(tree.apply_batch({{15,&c,false}})==RCOK);
    CHECK(gate.reached.get_future().wait_for(std::chrono::seconds(5))==std::future_status::ready);
    void* value=nullptr;CHECK(tree.lookup(15,value) && value==&c);
    CHECK(rejects_unsynced(tree,KeyRangeEnt::half_open(10,20)));
    CHECK(tree.scan_range(KeyRangeEnt::half_open(20,30)).empty());
    // Freeze the remover on key 15. Rejected writes to 25 never touched
    // the hash, whereas an aborted write to 26 still needs physical undo.
    BTreeGriffin::Transaction reader(&tree);
    std::vector<KeyValue> empty;
    reader.scan(KeyRangeEnt::point(25),empty);
    CHECK(tree.insert(25,&a)==AbortConflict);
    reader.finish(true);
    const bool phantom_fence=rejects_unsynced(tree,KeyRangeEnt::point(25));
    BTreeGriffin::Transaction undo(&tree);
    CHECK(undo.write({26,&a,false})==RCOK);
    undo.finish(false);
    CHECK(rejects_unsynced(tree,KeyRangeEnt::point(26)));
    // Same key crosses committed batches; FIFO must not resurrect old keys.
    CHECK(tree.apply_batch({{15,nullptr,true},{15,&b,false},{99,nullptr,true}})==RCOK);
    gate.release.set_value();
    tree.wait_synced();
    CHECK(!phantom_fence);
    CHECK(!tree.lookup(25,value) && !tree.lookup(26,value));
    const auto synchronized_scan=tree.scan_range(KeyRangeEnt::half_open(10,20));
    CHECK(synchronized_scan.size()==1 && synchronized_scan.front().key==15);
    CHECK(tree.scan_range(KeyRangeEnt::to_right(15)).size()==1); // open high boundary
    tree.wait_synced();
    CHECK(tree.validate());auto rows=tree.scan_range(KeyRangeEnt::unbounded());
    CHECK(rows.size()==2 && rows[1].key==15 && rows[1].value==&b);
    CHECK(!tree.lookup(99,value));
    CHECK(tree.apply_batch({{15,&c,false}})==RCOK);tree.wait_synced();
    CHECK(tree.lookup(15,value) && value==&c);
    CHECK(tree.apply_batch({{0,&c,false},{UINT64_MAX,&a,false}})==RCOK);tree.wait_synced();
    CHECK(tree.scan_range(KeyRangeEnt::point(UINT64_MAX)).size()==1);
    CHECK(tree.scan_range(KeyRangeEnt::open(0,0)).empty());
    CHECK(tree.validate());

    // The old capacity of one must not reject a second Lu.
    BTreeGriffin tiny(1);CHECK(tiny.init(4)==RCOK);tiny.prepare_thread(0,1);
    SyncGate tiny_gate;
    BTreeGriffinTestPeer::before_sync(tiny,[&]{tiny_gate.enter();});
    CHECK(tiny.insert(1,&a)==RCOK);
    CHECK(tiny_gate.reached.get_future().wait_for(std::chrono::seconds(5))==std::future_status::ready);
    CHECK(tiny.insert(2,&b)==RCOK);
    CHECK(tiny.erase(2)==RCOK);
    CHECK(tiny.insert(2,&c)==RCOK);
    CHECK(rejects_unsynced(tiny,KeyRangeEnt::point(2)));
    CHECK(tiny.diagnostics().capacity_aborts==0);
    tiny_gate.release.set_value();tiny.wait_synced();
    CHECK(tiny.validate() && tiny.lookup(2,value) && value==&c);
    CHECK(tiny.scan_range(KeyRangeEnt::point(2)).size()==1);
    CHECK(tiny.diagnostics().pending_keys==0);
    tiny.reset_diagnostics();
    CHECK(tiny.diagnostics().committed_batches==0);

    // A replication fault retains the fence and is never a successful scan.
    BTreeGriffin broken;CHECK(broken.init(4)==RCOK);broken.prepare_thread(0,1);
    BTreeGriffinTestPeer::before_sync(broken,[]{throw std::runtime_error("injected replication fault");});
    CHECK(broken.insert(1,&a)==RCOK);
    bool failed=false;try{broken.wait_synced();}catch(const std::runtime_error&){failed=true;}
    CHECK(failed && !broken.healthy() && !broken.validate());

    // An active Lu must protect its key even before commit publication.
    BTreeGriffin partial;CHECK(partial.init(4)==RCOK);partial.prepare_thread(0,1);
    SyncGate partial_gate;
    BTreeGriffinTestPeer::after_hash_batch(partial,[&]{
        partial_gate.enter();throw std::runtime_error("injected hash batch fault");
    });
    auto writer=std::async(std::launch::async,[&]{return partial.insert(1,&a);});
    CHECK(partial_gate.reached.get_future().wait_for(std::chrono::seconds(5))==std::future_status::ready);
    CHECK(rejects_unsynced(partial,KeyRangeEnt::point(1)));
    partial_gate.release.set_value();
    CHECK(writer.get()==ERROR && !partial.healthy());
    CHECK(!partial.validate());

    // Concurrent unrelated membership changes and scans must preserve hash/tree.
    BTreeGriffin parallel;CHECK(parallel.init(8)==RCOK);parallel.prepare_thread(0,64);
    std::vector<std::uint64_t> values(400);for(std::size_t i=0;i<values.size();++i)values[i]=i;
    std::atomic<bool> error{false};std::vector<std::thread> workers;
    for(unsigned t=0;t<4;++t)workers.emplace_back([&,t]{
        for(unsigned n=t;n<values.size();n+=4) {
            RC rc;
            do {rc=parallel.insert(n,&values[n]);}while(rc==AbortConflict);
            if(rc!=RCOK)error=true;
            try {const auto r=parallel.scan_range(KeyRangeEnt::half_open(n,n+4));
                for(std::size_t i=1;i<r.size();++i)if(r[i-1].key>=r[i].key)error=true;
            }catch(const IndexSyncPending&){}catch(...){error=true;}
        }
    });
    for(auto& worker:workers)worker.join();
    parallel.wait_synced();
    CHECK(!error && parallel.size()==values.size() && parallel.validate());
    std::cout<<"Griffin hash/ordered index, Lu/Lp, replication and failure: OK\n";
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}}
