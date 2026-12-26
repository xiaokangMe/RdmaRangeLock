#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <thread>
using namespace rrl::leaf;

namespace {
std::atomic<int> phase{0};
void check(bool ok) { if (!ok) std::abort(); }
}

namespace rrl::leaf {
// Hold the leaf exclusively just before it is filled. Let a second
// writer detach, then replace its route before it can latch the leaf.
void pause_leaf_writer(idx_key_t key) {
    if (key!=2930 || phase!=10) return;
    phase=11;
    while (phase==11) std::this_thread::yield();
}
void pause_detached(idx_key_t key) {
    if (key!=3299 || phase!=11) return;
    phase=12;
    while (phase==12) std::this_thread::yield();
}

void pause_split_probe(idx_key_t key) {
    if (key != 3299 || phase != 0) return;
    phase = 1;
    while (phase == 1) std::this_thread::yield();
}
}

int main() {
    bool passed = true;
    using G = Granularity;
    using L = SplitLatch;
    struct Case { G mode; L latch; bool detach; };
    const Case cases[] = {
        {G::Single,L::Blocking,false}, {G::Middle,L::Blocking,false}, {G::Double,L::Blocking,false},
        {G::Mixed,L::Blocking,false}, {G::MixedMarginal,L::Recheck,false},
        {G::MixedMarginal,L::FullHint,false}, {G::MixedMarginal,L::HintDetach,false},
        {G::MixedMarginal,L::HintDetach,true}
    };
    for (auto [mode,latch,detach] : cases) {
        phase = 0;
        Index tree(8, Isolation::Strict2PL, WaitPolicy::NoWait,
                   std::chrono::milliseconds(5000), mode, 2, 0, latch);
        auto add = [&](unsigned key) {
            auto tx = tree.begin();
            auto rc = tree.insert(*tx, {key, key, key});
            if (rc == Status::Ok) return tree.commit(*tx);
            check(tree.abort(*tx) == Status::Ok);
            return rc;
        };
        for (unsigned i = 1; i <= 48; ++i) check(add(i*100) == Status::Ok);
        for (auto k : {2910, 2920}) check(add(k) == Status::Ok);
        if (detach) {
            phase=10;
            std::thread fill([&] { check(add(2930)==Status::Ok); });
            while (phase==10) std::this_thread::yield();
            check(phase==11);
            const auto before=tree.metrics();
            Status result=Status::Invalid;
            std::thread waiting([&] { result=add(3299); });
            fill.join();
            check(phase==12);
            for (auto k : {2940,2901,2902,2903}) check(add(k)==Status::Ok);
            phase=13;
            waiting.join();
            const auto after=tree.metrics();
            check(after.detached_waits==before.detached_waits+1 &&
                  after.detached_restarts==before.detached_restarts+1);
            check(result==Status::Ok && tree.size()==56 && tree.validate());
            auto tx=tree.begin();
            std::vector<Entry> rows;
            check(tree.scan(*tx,3299,3300,rows)==Status::Ok);
            check(rows==std::vector<Entry>{{3299,3299,3299}});
            check(tree.commit(*tx)==Status::Ok);
            std::puts("Detached writer restarted once after route moved, key visible exactly once");
            continue;
        }
        check(add(2930)==Status::Ok);
        check(tree.validate());
        const auto before=tree.metrics();
        Status first = Status::Invalid;
        std::thread writer([&] { first = add(3299); phase = 3; });
        while (!phase) std::this_thread::yield();
        check(phase == 1);
        if (latch==L::FullHint || latch==L::HintDetach)
            check(tree.metrics().full_hint_hits==before.full_hint_hits+1);
        // Split the leaf and parent, then refill the original left leaf.
        for (auto k : {2940, 2901, 2902, 2903}) check(add(k) == Status::Ok);
        check(tree.validate() && tree.size() == 55);
        phase = 2;
        writer.join();
        bool valid = tree.validate();
        std::printf("mode=%d conflict=%d valid=%d\n", int(mode), first == Status::Conflict, valid);
        if (!valid || first != Status::Conflict) { passed = false; continue; }
        check(tree.size() == 55 && add(3299) == Status::Ok);
        check(tree.validate() && tree.size() == 56);
        auto tx = tree.begin();
        std::vector<Entry> rows;
        check(tree.scan(*tx, 3299, 3300, rows) == Status::Ok);
        check(rows == std::vector<Entry>{{3299,3299,3299}});
        check(tree.commit(*tx) == Status::Ok);
    }
    return passed ? 0 : 1;
}
