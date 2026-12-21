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
void cases(G mode,const char* name) {
    unsigned n=0;
    for(bool cursor:{false,true}) {
        Index db(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),mode,32);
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
void concurrent(unsigned order) {
    Index db(order,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),G::AdaptiveGap,32);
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
}
