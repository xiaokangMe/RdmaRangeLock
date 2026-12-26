#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <thread>
using namespace rrl::leaf;
using Key=rrl::idx_key_t;
using Rows=std::vector<Entry>;
using G=Granularity;
namespace {
void check(bool ok,const char* msg) {
    if (!ok) { std::fprintf(stderr,"FAIL %s\n",msg); std::abort(); }
}
Rows read(Index& db,Index::Transaction& tx,bool cursor,Key lo,Key hi) {
    Rows rows;
    if (!cursor) {
        check(db.scan(tx,lo,hi,rows)==Status::Ok,"scan");
    } else {
        Index::Cursor c;
        Entry e;
        auto rc=db.open(tx,lo,Start::GreaterEqual,hi,Stop::Less,c,e);
        while(rc==Status::Ok) {
            rows.push_back(e);
            rc=db.next(tx,c,e);
        }
        check(rc==Status::NotFound,"cursor termination");
    }
    return rows;
}
// A is kept live across B's entire lifetime. Never count an aborted
// repeat read as evidence that the two results were identical.
void probe(Index& db,bool cursor,Key lo,Key hi,Entry e,bool control=false) {
    check(lo<=e.key && e.key<hi,"probe in predicate");
    Rows expected;
    for(auto r:db.inspect()) if(r.key>=lo && r.key<hi) expected.push_back(r);
    auto a=db.begin();
    auto before=read(db,*a,cursor,lo,hi);
    check(before==expected,"first read vs committed reference");
    std::thread writer([&] {
        auto b=db.begin();
        auto rc=db.insert(*b,e);
        check(rc==(control?Status::Ok:Status::Conflict),"overlapping insert");
        check((control?db.commit(*b):db.abort(*b))==Status::Ok,"writer finish");
    });
    writer.join();
    auto after=read(db,*a,cursor,lo,hi);
    check(control ? after.size()==before.size()+1 : after==before,"phantom");
    check(db.commit(*a)==Status::Ok,"reader commit");
    if(!control) {
        auto b=db.begin();
        check(db.insert(*b,e)==Status::Ok,"same insert after reader");
        check(db.commit(*b)==Status::Ok,"retry commit");
        auto c=db.begin();
        const auto visible=read(db,*c,cursor,lo,hi);
        check(visible.size()==before.size()+1,"committed insertion visible");
        check(db.commit(*c)==Status::Ok,"fresh read");
    }
    check(db.validate(),"tree and released locks");
}
void cases(G mode,const char* name,SplitLatch latch=SplitLatch::Blocking) {
    unsigned n=0;
    for(bool cursor:{false,true}) {
        Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),mode,32,0,latch);
        auto test=[&](Key lo,Key hi,Key k) {
            probe(db,cursor,lo,hi,{k,100000+n,k}); ++n;
        };
        test(1,20,10);
        test(11,30,20);
        test(11,20,15);
        test(0,10,0);
        test(10,11,10);
        test(21,30,25);
        test(25,40,30);
        check(db.height()==1,"full root");
        test(29,40,35);
        check(db.height()==2,"root split after release");
        for(Key k=40;k<=1600;k+=10) {
            auto b=db.begin();
            check(db.insert(*b,{k,k,k})==Status::Ok && db.commit(*b)==Status::Ok,"build");
        }
        check(db.height()>=3,"multiple parents");
        test(45,1505,45);
        test(45,1505,1504);
        test(45,1505,800);
        for(Key k=55;k<1600;k+=10) test(k,k+1,k);
        check(db.metrics().internal_splits>0,"internal splits");
    }
    std::printf("%s scan+cursor blocked=%u repeat_equal=%u retry_visible=%u\n",name,n,n,n);
}
void mixed_cover(bool cursor) {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::Mixed,32);
    Rows seed;
    for (Key k=0;k<600;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    check(db.height()==3,"mixed tree shape");
    auto reader=db.begin();
    const auto before=db.metrics();
    const auto rows=read(db,*reader,cursor,0,175);
    const auto after=db.metrics();
    const auto parents=after.parent_s_acquires-before.parent_s_acquires;
    const auto leaves=after.leaf_s_acquires-before.leaf_s_acquires;
    const auto intents=after.adaptive_is-before.adaptive_is;
    std::printf("Mixed %s [0,175) parentS=%llu leafS=%llu IS=%llu rows=%zu\n",
        cursor?"cursor":"scan",(unsigned long long)parents,(unsigned long long)leaves,
        (unsigned long long)intents,rows.size());
    check(rows==Rows(seed.begin(),seed.begin()+18),"mixed rows");
    check(parents==1 && leaves==2 && intents==2 && after.mixed_covers==before.mixed_covers+1,
          "one cover across two levels");
    for (Key k:{15,125,165,195}) {
        auto writer=db.begin();
        const bool outside=k==195;
        check(db.insert(*writer,{k,k+10000,k})==(outside?Status::Ok:Status::Conflict),"mixed overlap");
        check((outside?db.commit(*writer):db.abort(*writer))==Status::Ok,"writer cleanup");
    }
    check(rows==read(db,*reader,cursor,0,175),"mixed stable reread");
    check((cursor?db.abort(*reader):db.commit(*reader))==Status::Ok,"mixed reader cleanup");
    auto retry=db.begin();
    for (Key k:{15,125,165})
        check(db.insert(*retry,{k,k+10000,k})==Status::Ok,"mixed retry");
    check(db.commit(*retry)==Status::Ok && db.validate(),"mixed lock release");
}

void split_capacity() {
    for (auto mode : {G::Single,G::Double,G::Middle,G::Mixed}) {
        for (unsigned cap : {4u,16u}) {
            Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),mode,16,cap);
            Rows seed;
            for (Key i=0;i<cap;++i) seed.push_back({10*i,i+1,i});
            db.load(seed);
            check(db.height()==1,"custom leaf full");
            probe(db,false,0,500,{5,700,0});
            check(db.height()==2,"custom leaf split");
            for (Key i=cap;i<450;++i) seed.push_back({10*i,i+1,i});
            db.load(Rows(seed.begin()+cap,seed.end()));
            check(db.height()>=3 && db.validate(),"independent fanout");
            probe(db,true,33,808,{50,999,0});
        }
    }
    std::puts("Independent leaf sizes passed for four protocols");
}

void mixed_partial(G plan=G::MixedCost) {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),plan,16);
    Rows seed;
    for (Key k=0;k<600;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    auto a=db.begin();
    const auto initial=db.metrics();
    check(read(db,*a,false,0,85)==Rows(seed.begin(),seed.begin()+9),"partial scan bounds");
    check(db.metrics().partial_parent_s==initial.partial_parent_s+1,"three of four acquired S");
    auto w=db.begin();
    check(db.insert(*w,{105,901,0})==Status::Conflict,"extra leaf covered");
    check(db.abort(*w)==Status::Ok && db.commit(*a)==Status::Ok,"partial release");
    for (unsigned i=0;i<512;++i) {
        auto tx=db.begin();
        check(db.insert(*tx,{105,901,0})==Status::Ok && db.abort(*tx)==Status::Ok,"writer feedback");
    }
    auto b=db.begin();
    check(read(db,*b,true,0,85)==Rows(seed.begin(),seed.begin()+9),"hot cursor bounds");
    auto c=db.begin();
    check(db.insert(*c,{105,901,0})==Status::Ok && db.commit(*c)==Status::Ok,"hot sibling writable");
    check(db.commit(*b)==Status::Ok && db.validate(),"hot cleanup");
    if (plan==G::MixedHeat || plan==G::MixedMarginal) {
        // Keep the same scan and write volume, move writes inside it.
        for (unsigned i=0;i<512;++i) {
            auto tx=db.begin();
            check(db.insert(*tx,{45,902,0})==Status::Ok && db.abort(*tx)==Status::Ok,"inside feedback");
        }
        auto tx=db.begin();
        const auto before=db.metrics().partial_parent_s;
        check(read(db,*tx,false,0,85)==Rows(seed.begin(),seed.begin()+9),"heat bounds");
        check(db.metrics().partial_parent_s==before+1,"hot inside permits coarse S");
        auto outside=db.begin();
        check(db.insert(*outside,{106,903,0})==Status::Conflict,"coarse S excludes sibling writes");
        check(db.abort(*outside)==Status::Ok,"heat conflict cleanup");
        check(db.commit(*tx)==Status::Ok && db.validate(),"heat cleanup");
        std::puts("Mixed heat: moving writes inside the scan restores coarse S");
    }
    if (plan==G::MixedPrice) {
        // Holding geometry and recent writes fixed, a low failure cost
        // permits coarsening. A high failure cost restores fine coverage.
        for (auto ns : {1u, 1000000u}) {
            for (unsigned i=0;i<1024;++i) db.observe_failure(ns);
            auto priced=db.begin();
            const auto count=db.metrics().partial_parent_s;
            check(read(db,*priced,false,0,85)==Rows(seed.begin(),seed.begin()+9),"price bounds");
            check(db.metrics().partial_parent_s==count+(ns==1),"measured loss changes selection");
            check(db.commit(*priced)==Status::Ok && db.validate(),"price cleanup");
        }
        std::puts("Mixed price: changing only failed-attempt duration changes lock coverage");
    }
    std::puts("Mixed partial parent: cold compression and hot descent passed");
}

void narrow_boundary() {
    // Eleven children, four rows per leaf except for the right edge.
    // The scan reaches only the first three of them.
    for (auto mode : {G::MixedHeat,G::MixedMarginal}) {
        Index db(16,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),mode,16,8);
        Rows seed;
        for (Key k=0;k<480;k+=10) seed.push_back({k,k+1,k});
        db.load(seed);
        check(db.height()==2,"narrow shape");
        auto a=db.begin();
        const auto before=db.metrics();
        check(read(db,*a,false,0,85)==Rows(seed.begin(),seed.begin()+9),"narrow bounds");
        const auto after=db.metrics();
        check(after.partial_parent_s-before.partial_parent_s==(mode==G::MixedMarginal) &&
              after.leaf_s_acquires-before.leaf_s_acquires==(mode==G::MixedMarginal?0:3),"narrow plan");
        check(db.commit(*a)==Status::Ok,"release narrow");
        if (mode==G::MixedMarginal) {
            // Repeated retries at a different slot do not count as 512
            // new writes in the pressure estimate.
            for (unsigned j=0;j<512;++j) {
                auto w=db.begin(0,true);
                check(db.insert(*w,{155,1234,0})==Status::Ok && db.abort(*w)==Status::Ok,"retry");
            }
            auto scan=db.begin();
            check(read(db,*scan,false,0,85).size()==9 &&
                  db.metrics().partial_parent_s==after.partial_parent_s+1,"retries do not heat sibling");
            check(db.commit(*scan)==Status::Ok,"retry scan cleanup");
        }
        for (unsigned j=0;j<512;++j) {
            auto w=db.begin();
            check(db.insert(*w,{155,1234,0})==Status::Ok && db.abort(*w)==Status::Ok,"train narrow");
        }
        auto b=db.begin();
        check(read(db,*b,true,0,85)==Rows(seed.begin(),seed.begin()+9),"hot narrow bounds");
        check(db.metrics().leaf_s_acquires==after.leaf_s_acquires+3,"hot narrow leaves");
        auto w=db.begin();
        check(db.insert(*w,{155,1234,0})==Status::Ok && db.commit(*w)==Status::Ok,"outside narrow");
        check(db.commit(*b)==Status::Ok && db.validate(),"narrow cleanup");
    }
    std::puts("Narrow boundary: three leaves of eleven can coarsen and descend");
}

void gauge_accounting() {
    for (auto gauge : {LockGauge::Exact,LockGauge::Sharded}) {
        Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),
                 G::MixedMarginal,16,0,SplitLatch::Recheck,gauge);
        Rows seed;
        for (Key k=0;k<600;k+=10) seed.push_back({k,k+1,k});
        db.load(seed);
        auto a=db.begin();
        auto before=db.metrics();
        check(!before.live_leaf_locks,"no initial holds");
        check(read(db,*a,false,0,135).size()==14,"gauge rows");
        auto held=db.metrics();
        check(held.live_leaf_locks==4 && held.adaptive_is==before.adaptive_is+2,"IS, parent and leaf");
        check(held.peak_tracked==(gauge==LockGauge::Exact),"gauge mode");
        check(!held.peak_tracked || held.peak_leaf_locks>=4,"tracked peak");
        std::thread finish([&]{check(db.commit(*a)==Status::Ok,"handoff commit");});
        finish.join();
        check(db.metrics().live_leaf_locks==0 && db.validate(),"handoff release");
    }
    std::puts("Mixed exact and sharded gauges, including transaction handoff, passed");
}

void marginal_boundaries(bool cursor) {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::MixedMarginal,16);
    Rows seed;
    for (Key k=0;k<600;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    // Each boundary spans two leaves out of four. The left side is
    // cold; a hot right sibling makes the same expansion costly there.
    for (unsigned i=0;i<512;++i) {
        auto w=db.begin();
        check(db.insert(*w,{205,999,0})==Status::Ok && db.abort(*w)==Status::Ok,"warm right");
    }
    auto a=db.begin();
    const auto before=db.metrics();
    auto rows=read(db,*a,cursor,65,175);
    check(rows==Rows(seed.begin()+7,seed.begin()+18),"two boundaries");
    const auto after=db.metrics();
    check(after.mixed_covers==before.mixed_covers+1 &&
          after.partial_parent_s==before.partial_parent_s+1 &&
          after.leaf_s_acquires==before.leaf_s_acquires+2,"left S and right leaves");
    for (Key k : {15,65,115,125,174,205}) {
        auto b=db.begin();
        const bool free=k==205;
        check(db.insert(*b,{k,k+2000,0})==(free?Status::Ok:Status::Conflict),"boundary conflict");
        check((free?db.commit(*b):db.abort(*b))==Status::Ok,"boundary finish");
    }
    check(read(db,*a,cursor,65,175)==rows,"two boundaries stable repeat");
    check(db.commit(*a)==Status::Ok && db.validate(),"boundary cleanup");
    std::printf("Marginal %s [65,175) left partial parent S, right two leaf S passed\n",
                cursor?"cursor":"scan");
}

void marginal_shift() {
    Index db(16,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::MixedMarginal,16,8);
    Rows seed;
    for (Key k=0;k<480;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    auto add=[&](Key k,bool undo) {
        auto tx=db.begin();
        check(db.insert(*tx,{k,1500+k,k})==Status::Ok,"shift insert");
        check((undo?db.abort(*tx):db.commit(*tx))==Status::Ok,"shift finish");
    };
    for (Key k=1;k<=4;++k) add(k,false);
    for (unsigned i=0;i<512;++i) add(45,true);
    for (unsigned i=0;i<1024;++i) db.observe_failure(1250);
    const auto before=db.metrics();
    add(5,false); // Split left of the hot leaf: its slot must move from 1 to 2.
    auto tx=db.begin();
    check(read(db,*tx,false,40,145)==Rows(seed.begin()+4,seed.begin()+15),"shift scan");
    const auto after=db.metrics();
    check(after.splits==before.splits+1 && after.partial_parent_s==before.partial_parent_s+1,
          "shifted sibling is still hot inside the scan");
    check(db.commit(*tx)==Status::Ok && db.validate(),"shift cleanup");
    std::puts("Mixed marginal: sibling write history survives a neighboring leaf split");
}

void full_leaf_hint(SplitLatch latch) {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),
             G::MixedMarginal,16,0,latch,LockGauge::Sharded);
    Rows seed;
    for (Key k=0;k<600;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    auto insert = [&](Key rid,Status expected,bool undo=false) {
        auto tx=db.begin();
        check(db.insert(*tx,{1,rid,rid})==expected,"full hint insert status");
        check((undo || expected!=Status::Ok ? db.abort(*tx) : db.commit(*tx))==Status::Ok,
              "full hint transaction end");
    };
    // The first leaf has 3 rows. Fill and undo its last slot, then
    // refill it. A stale hint must not cause a spurious split.
    for (Key rid=101;rid<=103;++rid) insert(rid,Status::Ok);
    const auto before=db.metrics();
    insert(104,Status::Ok,true);
    insert(104,Status::Ok);
    check(db.metrics().full_hint_hits==before.full_hint_hits,"undo invalidates full hint");
    auto reader=db.begin();
    const auto rows=read(db,*reader,false,1,2);
    check(rows.size()==4,"four duplicate RIDs");
    insert(105,Status::Conflict);
    check(read(db,*reader,true,1,2)==rows,"full hint cannot bypass scan");
    check(db.commit(*reader)==Status::Ok,"full hint reader release");
    insert(104,Status::Duplicate);
    insert(105,Status::Ok);
    const auto after=db.metrics();
    check(after.full_hint_hits==before.full_hint_hits+3 &&
          after.full_hint_splits==before.full_hint_splits+1 &&
          after.splits==before.splits+1,"one split after conflict and duplicate");
    auto tx=db.begin();
    Rows expected=rows;
    expected.push_back({1,105,105});
    check(read(db,*tx,false,1,2)==expected && read(db,*tx,true,1,2)==expected,
          "RID cluster crosses split");
    check(db.commit(*tx)==Status::Ok && db.validate() && db.size()==seed.size()+5,
          "full hint cleanup");
    std::puts("Full leaf hint: undo, duplicate pair, overlapping scan and split RIDs passed");
}

void marginal_split() {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::MixedMarginal,16);
    Rows seed;
    for (Key k=0;k<600;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    // First four leaves have three rows each. Fill the fourth so all
    // further inserts there require X on the parent even under fine reads.
    for (Key k=91;k<=94;++k) {
        auto tx=db.begin();
        check(db.insert(*tx,{k,k+1000,k})==Status::Ok && db.commit(*tx)==Status::Ok,"fill sibling");
    }
    auto a=db.begin();
    check(read(db,*a,false,0,5).size()==1,"fine cover");
    const auto before=db.metrics();
    for (unsigned i=0;i<512;++i) {
        auto tx=db.begin();
        check(db.insert(*tx,{95,999,0})==Status::Conflict,"split needs X despite fine cover");
        check(db.abort(*tx)==Status::Ok,"split cleanup");
        db.observe_failure(1000000,tx.get());
    }
    auto after=db.metrics();
    check(after.split_failures==512 && after.split_failure_ns==512000000 &&
          !after.ordinary_failures && after.failure_ns==before.failure_ns,"ignore split cost");
    check(db.commit(*a)==Status::Ok,"fine cleanup");
    auto b=db.begin();
    check(read(db,*b,false,0,85).size()==9,"scan after split attempts");
    check(db.metrics().partial_parent_s==after.partial_parent_s+1,"split attempts do not heat sibling");
    auto tx=db.begin();
    check(db.insert(*tx,{1,999,0})==Status::Conflict && db.abort(*tx)==Status::Ok,"ordinary conflict");
    db.observe_failure(3000,tx.get());
    after=db.metrics();
    check(after.ordinary_failures==1 && after.ordinary_failure_ns==3000,"ordinary accounting");
    check(db.commit(*b)==Status::Ok && db.validate(),"marginal release");
    std::puts("Mixed marginal: split and ordinary failures separated");
}

void mixed_stripes() {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::Mixed,16);
    Rows seed;
    for (Key k=0;k<=210;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    check(db.height()==2,"striped root shape");
    auto writer=db.begin();
    check(read(db,*writer,false,51,55).empty(),"own root IS");
    check(db.insert(*writer,{52,900,0})==Status::Ok,"striped IS to IX");
    // A peer on a different worker must see the pending IX before it
    // reads the entire subtree. Keep an unrelated IS across an X request.
    std::atomic<int> phase{0};
    std::thread peer([&] {
        auto wide=db.begin();
        Rows rows;
        check(db.scan(*wide,0,220,rows)==Status::Conflict,"root S vs foreign IX");
        check(db.abort(*wide)==Status::Ok,"wide cleanup");
        auto narrow=db.begin();
        check(read(db,*narrow,false,1,5).empty(),"sibling IS compatible with IX");
        phase=1;
        while (phase==1) std::this_thread::yield();
        check(db.commit(*narrow)==Status::Ok,"release foreign IS");
    });
    while (!phase) std::this_thread::yield();
    check(db.insert(*writer,{215,901,0})==Status::Conflict,"foreign IS blocks IX to X");
    phase=2;
    peer.join();
    check(db.abort(*writer)==Status::Ok && db.inspect()==seed && db.validate(),"upgrade rollback");
    auto retry=db.begin();
    check(db.insert(*retry,{52,900,0})==Status::Ok &&
          db.insert(*retry,{215,901,0})==Status::Ok,"striped IX to X without peer");
    check(db.commit(*retry)==Status::Ok && db.validate(),"striped release");
    std::puts("Mixed striped root: S/IX conflict, IS to IX and IX to X passed");
}

void mixed_split_intent() {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::Mixed,4);
    Rows seed;
    for (Key k=0;k<=600;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    auto writer=db.begin();
    check(db.insert(*writer,{525,901,0})==Status::Ok,"sibling IX");
    auto blocked=db.begin();
    const auto before=db.metrics();
    check(db.insert(*blocked,{605,902,0})==Status::Conflict,"competing split");
    check(db.abort(*blocked)==Status::Ok,"rejected split cleanup");
    // The original writer holds its own IX and may upgrade it.
    check(db.insert(*writer,{605,902,0})==Status::Ok,"own IX permits split");
    check(db.commit(*writer)==Status::Ok && db.metrics().splits>before.splits &&
          db.size()==seed.size()+2 && db.validate(),"split upgrade release");
    std::puts("Mixed split: foreign IX rejected, same writer upgraded");
}

void mixed_fallback() {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::Mixed,4);
    Rows seed;
    for (Key k=0;k<600;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    auto w=db.begin();
    check(db.insert(*w,{105,900,0})==Status::Ok,"fallback pending writer");
    auto reader=db.begin();
    const auto before=db.metrics();
    Rows rows;
    check(db.scan(*reader,0,175,rows)==Status::Conflict,"fallback must respect leaf X");
    check(rows.empty(),"no partial result after late conflict");
    const auto after=db.metrics();
    check(after.adaptive_fallbacks>before.adaptive_fallbacks &&
          after.leaf_s_acquires>before.leaf_s_acquires,"fallback reached child pages");
    check(db.abort(*reader)==Status::Ok && db.abort(*w)==Status::Ok,"fallback cleanup");
    check(db.validate(),"fallback release");

    // A writer rejected at the leaf still holds IX until abort. Another
    // reader can safely share the leaf even though its parent S is blocked.
    auto guard=db.begin();
    check(read(db,*guard,false,101,108).empty(),"empty gap");
    auto pending=db.begin();
    check(db.insert(*pending,{105,901,0})==Status::Conflict,"pending IX");
    auto wide=db.begin();
    const auto initial=db.metrics();
    check(read(db,*wide,false,0,175)==Rows(seed.begin(),seed.begin()+18),"successful fallback");
    check(db.metrics().adaptive_fallbacks>initial.adaptive_fallbacks,"used fallback");
    check(db.abort(*pending)==Status::Ok && db.commit(*guard)==Status::Ok,"release competitors");
    auto retry=db.begin();
    check(db.insert(*retry,{105,901,0})==Status::Conflict,"fallback retains gap protection");
    check(db.abort(*retry)==Status::Ok && db.commit(*wide)==Status::Ok && db.validate(),
          "successful fallback cleanup");
    std::puts("Mixed fallback: blocked active X, shared under pending IX, protected empty gap");
}

void mixed_scan_reference() {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::Mixed,4);
    Rows seed;
    for (Key i=0;i<900;++i) seed.push_back({3*(i/11),i+1,i});
    db.load(seed);
    std::mt19937 rng(81);
    for (unsigned i=0;i<64;++i) {
        auto reader=db.begin();
        for (unsigned j=0;j<6;++j) {
            const Key lo = rng()%260, hi = lo + rng()%220;
            Rows expected;
            for (const auto& e:seed) if (lo<=e.key && e.key<hi) expected.push_back(e);
            check(read(db,*reader,false,lo,hi)==expected,"multi-range scan against duplicate reference");
        }
        check(db.commit(*reader)==Status::Ok,"multi-range commit");
    }
    check(db.validate(),"multi-range lock release");
    std::puts("Mixed scan reference: 384 overlapping ranges with duplicate keys passed");
}

void mixed_duplicates() {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::Mixed,32);
    Rows seed;
    for (Key i=1;i<=60;++i) seed.push_back({42,i*10,i});
    db.load(seed);
    check(db.height()==3,"duplicate logical key across parents");
    probe(db,false,42,43,{42,1,0});
    probe(db,true,42,43,{42,235,0});
    probe(db,false,42,43,{42,999,0});
    std::puts("Mixed duplicate logical key across parents: low, middle, high RID passed");
}

void deep_cover() {
    Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::Mixed,32);
    Rows seed;
    for (Key k=0;k<1800;k+=10) seed.push_back({k,k+1,k});
    db.load(seed);
    check(db.height()==4,"deep tree shape");
    auto tx=db.begin();
    const auto a=db.metrics();
    const auto rows=read(db,*tx,false,0,655);
    const auto b=db.metrics();
    // One grandparent (16 leaves), one parent (4 leaves), two leaves.
    check(rows==Rows(seed.begin(),seed.begin()+66),"deep results");
    check(b.parent_s_acquires-a.parent_s_acquires==2 && b.leaf_s_acquires-a.leaf_s_acquires==2 &&
          b.adaptive_is-a.adaptive_is==3 && b.mixed_covers-a.mixed_covers==1,"deep lock counts");
    std::puts("Mixed [0,655) height=4 internalS=2 leafS=2 IS=3 rows=66");
    for (Key k:{25,495,615,645,675}) {
        auto w=db.begin();
        check(db.insert(*w,{k,k+20000,k})==(k==675?Status::Ok:Status::Conflict),"deep overlap");
        check(db.abort(*w)==Status::Ok,"deep cleanup");
    }
    // A wider second scan must not conflict with its own earlier IS.
    check(read(db,*tx,true,0,1005)==Rows(seed.begin(),seed.begin()+101),"widen cover");
    check(db.commit(*tx)==Status::Ok && db.validate(),"deep release");
}

void concurrent(unsigned order,G mode=G::AdaptiveGap,SplitLatch latch=SplitLatch::Blocking) {
    Index db(order,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),mode,32,0,latch);
    Rows seed;
    for(Key k=0;k<8192;++k) seed.push_back({k*128,k+1,k});
    db.load(seed);
    const auto initial=db.metrics();
    std::atomic<unsigned> ready{0},equal{0},writes{0},undo{0},conflicts{0},repeat_conflicts{0};
    std::vector<std::thread> pool;
    for(unsigned i=0;i<32;++i) pool.emplace_back([&,i] {
        std::mt19937 rng(801+i);
        Rows a,b;
        ++ready;
        while(ready.load()<32) std::this_thread::yield();
        for(unsigned j=0;j<5000;++j) {
            const Key lo=rng()%(j%2?8192*128:16384);
            const Key hi=lo+1+rng()%1024;
            auto tx=db.begin();
            auto rc=i<16 ? db.scan(*tx,lo,hi,a) :
                db.insert(*tx,{lo,100000+i*5000+j,lo});
            if(rc==Status::Conflict) {
                check(db.abort(*tx)==Status::Ok,"abort");
                ++conflicts;
                continue;
            }
            check(rc==Status::Ok,"unexpected operation status");
            if(i<16) {
                std::this_thread::yield();
                rc=db.scan(*tx,lo,hi,b);
                if(rc==Status::Conflict) {
                    check(db.abort(*tx)==Status::Ok,"repeat conflict cleanup");
                    ++repeat_conflicts;
                    continue;
                }
                check(rc==Status::Ok && a==b,"concurrent repeat changed");
                check(db.commit(*tx)==Status::Ok,"repeat commit");
                ++equal;
            } else if(j%5==0) {
                check(db.abort(*tx)==Status::Ok,"undo");
                ++undo;
            } else {
                check(db.commit(*tx)==Status::Ok,"insert commit");
                ++writes;
            }
        }
    });
    for(auto& t:pool) t.join();
    auto m=db.metrics();
    std::printf("order=%u equal=%u committed_inserts=%u undo=%u initial_conflicts=%u repeat_conflicts=%u splits=%llu internal=%llu parentS=%llu leafS=%llu gapReads=%llu\n",
        order,equal.load(),writes.load(),undo.load(),conflicts.load(),repeat_conflicts.load(),
        (unsigned long long)(m.splits-initial.splits),(unsigned long long)(m.internal_splits-initial.internal_splits),
        (unsigned long long)m.parent_s_acquires,(unsigned long long)m.leaf_s_acquires,(unsigned long long)m.gap_reads);
    check(equal+writes+undo+conflicts+repeat_conflicts==160000,"accounting");
    check(equal && writes && undo && m.splits>initial.splits,"nonvacuous concurrent run");
    check(db.size()==seed.size()+writes && db.validate(),"final size and locks");
}
}
int main() {
    std::setbuf(stdout,nullptr);
    for(bool cursor:{false,true}) {
        Index db(128,Isolation::LatchOnly);
        db.load({{10,1,1},{20,2,2}});
        probe(db,cursor,21,30,{25,3,3},true);
    }
    std::puts("LatchOnly detected phantoms=2");
    split_capacity();
    mixed_partial();
    mixed_partial(G::MixedPrice);
    mixed_partial(G::MixedHeat);
    mixed_partial(G::MixedMarginal);
    gauge_accounting();
    marginal_boundaries(false);
    marginal_boundaries(true);
    marginal_shift();
    marginal_split();
    narrow_boundary();
    mixed_stripes();
    mixed_split_intent();
    mixed_fallback();
    mixed_scan_reference();
    mixed_duplicates();
    deep_cover();
    mixed_cover(false);
    mixed_cover(true);
    cases(G::Mixed,"Mixed");
    cases(G::MixedMarginal,"MixedMarginal");
    cases(G::MixedMarginal,"FullHint",SplitLatch::FullHint);
    cases(G::MixedMarginal,"HintDetach",SplitLatch::HintDetach);
    full_leaf_hint(SplitLatch::FullHint);
    full_leaf_hint(SplitLatch::HintDetach);
    cases(G::AdaptiveGap,"AdaptiveGap");
    cases(G::Single,"Single");
    cases(G::Double,"Double");
    cases(G::Middle,"Middle");
    cases(G::Adaptive,"Adaptive");
    // Root leaf with a full 128-lane directory: no write may bypass
    // its tail reader when the root changes shape.
    {
        Index db(128,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::AdaptiveGap,32);
        Rows seed;
        for(Key i=1;i<=127;++i) seed.push_back({10*i,i,i});
        db.load(seed);
        check(db.height()==1,"128 root full");
        probe(db,false,1271,1300,{1290,300,0});
        check(db.height()==2,"128 root grew");
        probe(db,true,1291,1300,{1295,301,0});
        std::puts("order=128 root split and cursor EOF passed");
    }
    concurrent(128);
    concurrent(8);
    std::puts("Mixed concurrent 32 workers");
    concurrent(8,G::Mixed);
    concurrent(8,G::MixedCost);
    concurrent(8,G::MixedPrice);
    concurrent(8,G::MixedHeat);
    concurrent(8,G::MixedMarginal);
    concurrent(8,G::MixedMarginal,SplitLatch::Recheck);
    concurrent(8,G::MixedMarginal,SplitLatch::FullHint);
    concurrent(8,G::MixedMarginal,SplitLatch::HintDetach);
}
