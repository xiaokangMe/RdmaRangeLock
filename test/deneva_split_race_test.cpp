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
void pause_split_probe(idx_key_t key) {
    if (key != 3299 || phase != 0) return;
    phase = 1;
    while (phase == 1) std::this_thread::yield();
}
}

int main() {
    bool passed = true;
    for (auto mode : {Granularity::Single, Granularity::Middle, Granularity::Double}) {
        phase = 0;
        Index tree(8, Isolation::Strict2PL, WaitPolicy::NoWait,
                   std::chrono::milliseconds(5000), mode, 2);
        auto add = [&](unsigned key) {
            auto tx = tree.begin();
            auto rc = tree.insert(*tx, {key, key, key});
            if (rc == Status::Ok) return tree.commit(*tx);
            check(tree.abort(*tx) == Status::Ok);
            return rc;
        };
        for (unsigned i = 1; i <= 48; ++i) check(add(i*100) == Status::Ok);
        for (auto k : {2910, 2920, 2930}) check(add(k) == Status::Ok);
        check(tree.validate());
        Status first = Status::Invalid;
        std::thread writer([&] { first = add(3299); phase = 3; });
        while (!phase) std::this_thread::yield();
        check(phase == 1);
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
