#pragma once
#include <algorithm>
#include <atomic>
#include <cstdint>

namespace rrl::leaf {

// All costs in ns. The page stores two cached loss estimates (read,write).
// A zero half is untrained; encode a trained estimate as cost+1.
struct ThreeLevelCost {
    using U=std::uint64_t;
    static constexpr unsigned prior_abort=4847, prior_word=200;
    static constexpr unsigned sample_mask=7, smoothing=8;
    static constexpr unsigned wait_ns=0; // no-wait
    struct Rates {
        unsigned parent, parent_intent, leaf, leaf_intent;
    };
    // Measured .67 costs. Parent X from Middle; leaf intent approximated
    // by the matching parent intent. No extra cost for common tree traversal.
    static constexpr Rates rates(bool write) {
        return write ? Rates{883,1396,1643,1396} : Rates{1476,1513,1784,1513};
    }
    static unsigned average(unsigned old,unsigned sample) {
        return (old*(smoothing-1)+sample+smoothing/2)/smoothing;
    }
    static bool sample() {
        static std::atomic<unsigned> sequence{1};
        static thread_local unsigned rng=sequence.fetch_add(1,std::memory_order_relaxed)*2654435761u;
        rng^=rng<<13; rng^=rng>>17; rng^=rng<<5;
        return !(rng&sample_mask);
    }
    static unsigned loss(std::atomic<U>& cell,bool write,bool incompatible,
                         bool leaf,unsigned abort_ns,bool update) {
        U old=cell.load(std::memory_order_relaxed);
        unsigned shift=write?32:0;
        const unsigned encoded=static_cast<unsigned>(old>>shift);
        // Give new writes and new leaves a conservative exploration prior.
        const unsigned cached=encoded?encoded-1:(leaf?prior_abort/2:(write?prior_abort:0));
        if (update) {
            const auto value=average(cached,incompatible?abort_ns:0);
            const U next=(old&~(U{0xffffffff}<<shift))|(U{value+1}<<shift);
            if(next!=old) cell.compare_exchange_strong(old,next,std::memory_order_relaxed);
        }
        return cached;
    }
    static void observe(std::atomic<unsigned>& cost,U elapsed) {
        const auto bounded=static_cast<unsigned>(std::min<U>(elapsed,1000000));
        auto current=cost.load(std::memory_order_relaxed);
        const auto next=average(current,bounded);
        cost.compare_exchange_strong(current,next,std::memory_order_relaxed);
    }
    static unsigned min_child(Rates r) {
        return std::min(r.leaf,r.leaf_intent);
    }
    static U page_cost(Rates r,unsigned risk) {
        return r.parent+U{risk}+wait_ns;
    }
    static U leaf_cost(Rates r,unsigned risk) {
        return r.leaf+U{risk}+wait_ns;
    }
    static U gap_cost(Rates r,unsigned risk,unsigned slots,unsigned total,
                      unsigned words,unsigned word_ns) {
        return r.leaf_intent+U{words}*word_ns+U{risk}*slots/total+wait_ns;
    }
    // Only the current leaf is latched. Estimate subsequent leaves with
    // the cheaper whole-page lock, then reconsider on reaching each leaf.
    static U descend(Rates r,U first,unsigned leaves) {
        return r.parent_intent+first+U{leaves-1}*r.leaf;
    }
};
} // namespace rrl::leaf
