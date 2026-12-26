#include "storage/index/clustered_page.h"
#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"
#include "common/scope_timer.h"
#include "concurrency_control/leaf_range_kvl/three_level_cost.h"
#include "concurrency_control/leaf_range_kvl/packed_gaps.h"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <limits>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <utility>

namespace rrl::leaf {
namespace {

bool less(const Entry& a, const Entry& b) { return std::tie(a.key, a.rid) < std::tie(b.key, b.rid); }
bool same_pair(const Entry& a, const Entry& b) { return a.key == b.key && a.rid == b.rid; }

bool stopped(idx_key_t key, idx_key_t end, Stop stop) {
    return stop == Stop::Less ? key >= end : stop == Stop::LessEqual ? key > end : key != end;
}

// pgm_deneva_backup lock word layout (system/txn.cpp decode_*):
//   bits 48..63 IS, bits 32..47 IX, bits 16..31 S, bits 0..15 X.
// S and X are used as brief page critical sections; transaction-duration
// protection uses a per-RID lock word attached to the record itself.
constexpr std::uint64_t kLeafS = std::uint64_t(1) << 16;
constexpr std::uint64_t kLeafX = 1;
constexpr std::size_t kLockArena = std::size_t(1) << 23;

// Deneva row_t::_tid_word analogue: the transaction-duration lock lives on the
// record, not in a global lock table. owner==0 means free. The object is
// allocated from a per-Index arena so a waiting scanner never observes a
// dangling pointer after the record is undone.
struct RidLock {
    std::atomic<txnid_t> owner{0};       // X owner, or uncommitted-insert slot owner
    std::atomic<std::uint32_t> readers{0}; // shared S holders for double mode
    std::atomic<bool> wounded{false};
};

struct LockedRid {
    rid_t rid;
    std::uint64_t value;
    RidLock* lock{nullptr};
};
constexpr std::uint64_t kIS=1ull<<48, kIX=1ull<<32;
constexpr std::uint64_t maskIX=0xffffull<<32, maskS=0xffffull<<16;
// Upper levels see mostly compatible IS/IX. Only full-subtree S and
// structural X pay for reading all stripes. Publish before checking the
// opposite side (sequential consistency prevents both sides missing).
struct IntentStripes {
    struct alignas(64) Slot { std::atomic<std::uint64_t> word{0}; };
    Slot slots[8];
    bool conflicts(bool write, unsigned own=8, std::uint64_t intent=0) const {
        for (unsigned i=0; i<8; ++i) {
            auto v=slots[i].word.load();
            if (i==own) v-=intent;
            if (write ? v!=0 : (v & maskIX)!=0) return true;
        }
        return false;
    }
};
struct LeafLockState {
    std::unique_ptr<IntentStripes> stripes;
    std::unique_ptr<PackedGaps> gaps;
    std::atomic<std::uint64_t> commit_version{0};
    std::atomic<std::uint64_t> intent_lock{0};
    bool has_duplicates=false; // conservative under page latch
    // Plan-specific advisory state. Mixed only samples heat on internal
    // pages. Its non-root leaves can remember the last full version in
    // the same word. The root may change levels and is never tagged.
    std::atomic<std::uint64_t> scan_policy{0};
};
using Page = storage::ClusteredPage<Entry, LockedRid, LeafLockState>;

struct Hold {
    Page* page{nullptr};
    std::shared_lock<std::shared_mutex> shared;
    std::unique_lock<std::shared_mutex> exclusive;

    Hold() = default;
    Hold(Page* p, bool write) : page(p) {
        if (write) exclusive = std::unique_lock<std::shared_mutex>(p->latch);
        else shared = std::shared_lock<std::shared_mutex>(p->latch);
    }
    Hold(Hold&&) = default;
    Hold& operator=(Hold&&) = default;
    void release() {
        if (exclusive.owns_lock()) exclusive.unlock();
        if (shared.owns_lock()) shared.unlock();
        page = nullptr;
    }
    ~Hold() { release(); }
};

} // namespace

struct Index::Transaction::State {
    Impl* index;
    txnid_t id;
    bool active{true};
    bool retry=false;
    enum class Failure { Other, OrdinaryInsert, SplitInsert };
    Failure failure = Failure::Other;
    bool stale_split = false;
    // For an aborted insert on the split path, attribute the initial
    // descent and the first exclusive internal latch separately.
    std::uint64_t split_search_ns = 0, split_latch_ns = 0;
    struct ReadPage {
        Page* page;
        std::uint64_t version;
    };
    std::vector<ReadPage> reads;
    std::vector<Page*> writes;
    struct HeldLock {
        RidLock* lock;
        bool exclusive;
    };
    std::vector<HeldLock> locks;
    std::vector<Entry> undo; // insert-only undo log
    bool loading=false;
    struct GapHold { std::atomic<std::uint64_t>* word; std::uint64_t delta; };
    // Ordinary inserts touch one or two words. Only longer batches spill.
    GapHold inline_gaps[2];
    std::vector<GapHold> extra_gaps;
    unsigned gap_count=0;
    bool sample_words=false;
    std::uint64_t acquire_time=0;
    void reserve_gaps(unsigned additional) {
        const auto n=gap_count+additional;
        if (n>2 && n-2>extra_gaps.capacity())
            extra_gaps.reserve(std::max<std::size_t>(n-2,2*extra_gaps.capacity()));
    }
    void remember_gap(GapHold h) {
        if (gap_count<2) inline_gaps[gap_count]=h;
        else extra_gaps.push_back(h);
        ++gap_count;
    }
    void release_gaps() {
        auto release=[](const GapHold& g) { g.word->fetch_sub(g.delta,std::memory_order_release); };
        for (const auto& g:extra_gaps) release(g);
        for (unsigned i=0;i<std::min(gap_count,2u);++i) release(inline_gaps[i]);
        extra_gaps.clear();
        gap_count=0;
    }
    std::uint64_t gap_reads=0, gap_writes=0, gap_write_words=0, leaf_is=0, leaf_ix=0;
    struct HeldLeaf {
        Page* page;
        bool exclusive;
        std::uint64_t intent=0;
        unsigned stripe=8;
    };
    // Usually one parent or a parent plus one leaf. Preserve continuous
    // iteration and reverse release when a scan spills to more pages.
    struct HeldPages {
        HeldLeaf local[2];
        std::vector<HeldLeaf> spill;
        unsigned used=0;
        bool empty() const { return !used; }
        HeldLeaf* begin() { return used<=2 ? local : spill.data(); }
        HeldLeaf* end() { return begin()+used; }
        auto rbegin() { return std::make_reverse_iterator(end()); }
        auto rend() { return std::make_reverse_iterator(begin()); }
        HeldLeaf& back() { return begin()[used-1]; }
        void push_back(HeldLeaf h) {
            if (used<2) local[used]=h;
            else {
                if (used==2) {
                    spill.reserve(4);
                    spill.assign(local,local+2);
                }
                spill.push_back(h);
            }
            ++used;
        }
        void clear() { used=0; spill.clear(); }
    } held_leaves;
};

struct Index::Impl {
    std::size_t order, leaf_capacity;
    Isolation isolation;
    WaitPolicy policy;
    Granularity granularity;
    SplitLatch split_latch = SplitLatch::Blocking;
    LockGauge gauge = LockGauge::Exact;
    std::chrono::milliseconds wait_timeout;
    // Append-only directory. Block b contains ids [2^b, 2^(b+1)).
    // Published pages stay valid until the index is destroyed.
    struct Directory {
        using Cell = std::atomic<Page*>;
        std::atomic<Cell*> blocks[64];
        std::atomic<std::uint64_t> count{0};
        Directory() {
            for (auto& p : blocks) p.store(nullptr, std::memory_order_relaxed);
        }
        ~Directory() {
            const auto n = count.load();
            for (std::uint64_t id = 1; id <= n; ++id) delete get(id);
            for (auto& p : blocks) delete[] p.load();
        }
        Page* get(std::uint64_t id) const {
            if (!id) return nullptr;
            const unsigned b = 63 - __builtin_clzll(id);
            auto* block = blocks[b].load(std::memory_order_acquire);
            return block ? block[id - (1ULL << b)].load(std::memory_order_acquire) : nullptr;
        }
        Page* publish(std::unique_ptr<Page> page) {
            const auto id = count.fetch_add(1, std::memory_order_relaxed) + 1;
            const unsigned b = 63 - __builtin_clzll(id);
            const auto size = 1ULL << b;
            auto* block = blocks[b].load(std::memory_order_acquire);
            if (!block) {
                std::unique_ptr<Cell[]> fresh(new Cell[size]);
                for (std::size_t j=0; j<size; ++j) fresh[j].store(nullptr, std::memory_order_relaxed);
                if (blocks[b].compare_exchange_strong(block, fresh.get()))
                    block = fresh.release();
            }
            page->id = id;
            auto* result = page.release();
            block[id-size].store(result, std::memory_order_release);
            return result;
        }
    } pages;
    // Timing and event totals are additive. Stripe these for every layout;
    // the optional sharded live gauge is summed at a quiescent boundary.
    struct alignas(64) WorkerTotals {
        std::atomic<std::uint64_t> live_delta{0};
        std::atomic<std::uint64_t> ordinary_failures{0}, ordinary_failure_ns{0};
        std::atomic<std::uint64_t> split_search_ns{0}, split_latch_ns{0}, stale_splits{0};
        std::atomic<std::uint64_t> split_failures{0}, split_failure_ns{0};
        std::atomic<std::uint64_t> scan_ns{0}, insert_ns{0}, lock_ns{0}, release_ns{0};
        std::atomic<std::uint64_t> parent_s{0}, parent_x{0}, is{0}, ix{0}, mixed_covers{0}, partial_parent_s{0};
        std::atomic<std::uint64_t> s_acquires{0}, x_acquires{0}, leaf_conflicts{0};
        std::atomic<std::uint64_t> full_hint_hits{0}, full_hint_splits{0}, detached_waits{0}, detached_restarts{0};
    };
    WorkerTotals totals[128];
    WorkerTotals& local_totals() {
        static std::atomic<unsigned> next{0};
        static thread_local const unsigned slot=next.fetch_add(1,std::memory_order_relaxed)%128;
        return totals[slot];
    }
    std::atomic<std::uint64_t> tree_latch_wait_ns{0};
    Page* root;
    std::shared_mutex tree_latch;
    std::atomic<txnid_t> next_txn{1};
    std::atomic<std::size_t> records{0};
    std::atomic<std::uint64_t> key_acquires{0}, key_conflicts{0}, key_waits{0}, wounds{0};
    std::atomic<std::uint64_t> row_s_acquires{0}, row_x_acquires{0}, row_conflicts{0};
    std::atomic<std::uint64_t> wound_aborts{0}, validation_aborts{0};
    std::atomic<std::uint64_t> internal_splits{0};
    std::atomic<std::uint64_t> splits{0}, inserts{0}, deletes{0}, undos{0};
    // Keep the exact live gauge off the cache lines used by the allocator
    // and split counters. Readers also sample peak on every acquisition.
    alignas(64) std::atomic<std::uint64_t> held_locks{0};
    alignas(64) std::atomic<std::uint64_t> peak_locks{0};
    void count_grant() {
        if (gauge == LockGauge::Sharded) {
            local_totals().live_delta.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        const auto live = held_locks.fetch_add(1, std::memory_order_relaxed) + 1;
        auto peak = peak_locks.load(std::memory_order_relaxed);
        while (live > peak && !peak_locks.compare_exchange_weak(peak, live, std::memory_order_relaxed)) {}
    }
    void count_release() {
        if (gauge == LockGauge::Sharded)
            local_totals().live_delta.fetch_sub(1, std::memory_order_relaxed);
        else held_locks.fetch_sub(1, std::memory_order_relaxed);
    }
    std::unique_ptr<RidLock[]> lock_arena;
    // A RID allocation writes this counter. Keep it separate from the
    // shared peak, which every exact grant reads, and from configuration.
    alignas(64) std::atomic<std::size_t> lock_next{0};

    using State = Transaction::State;
    struct alignas(64) GapCounters {
        std::atomic<std::uint64_t> reads{0}, writes{0}, words{0}, write_words{0}, is{0}, ix{0};
    };
    std::unique_ptr<GapCounters[]> gap_stats;
    GapCounters& local_gap_stats() {
        static std::atomic<unsigned> next{0};
        static thread_local const unsigned slot=next.fetch_add(1,std::memory_order_relaxed)%128;
        return gap_stats[slot];
    }
    bool packed() const { return granularity==Granularity::AdaptiveGap; }
    bool marginal() const { return granularity == Granularity::MixedMarginal; }
    bool heat() const { return granularity == Granularity::MixedHeat || marginal(); }
    bool priced() const { return granularity == Granularity::MixedPrice || heat(); }
    bool mixed() const { return granularity == Granularity::Mixed || granularity == Granularity::MixedCost || priced(); }
    bool adaptive() const {
        return granularity==Granularity::Adaptive || packed() || mixed();
    }
    using Cost=ThreeLevelCost;
    using Tick=std::chrono::steady_clock;
    alignas(64) std::atomic<unsigned> failure_ns{Cost::prior_abort};
    alignas(64) std::atomic<unsigned> word_ns{Cost::prior_word};
    std::atomic<unsigned> page_lock_ns{Cost::rates(false).leaf};
    unsigned workers=1;
    std::atomic<std::uint64_t> adaptive_fallbacks{0};


    explicit Impl(std::size_t o, Isolation iso, WaitPolicy p, Granularity g,
                  std::chrono::milliseconds t, std::size_t capacity)
        : order(o), leaf_capacity(capacity ? capacity : o-1), isolation(iso), policy(p), granularity(g), wait_timeout(t),
          lock_arena(iso==Isolation::LatchOnly ? nullptr : new RidLock[kLockArena]) {
        if (iso==Isolation::LatchOnly && (g!=Granularity::Single || p!=WaitPolicy::NoWait))
            throw std::invalid_argument("Latch-only baseline requires Single layout and no-wait");
        if (o < 4) throw std::invalid_argument("leaf-range KVL order >= 4 required");
        if (middle() && iso != Isolation::Strict2PL)
            throw std::invalid_argument("Deneva Middle requires strict 2PL");
        if (leaf_capacity < 3) throw std::invalid_argument("leaf capacity must be >= 3");
        if (packed() && (o > PackedGaps::capacity || leaf_capacity >= PackedGaps::capacity))
            throw std::invalid_argument("deneva-adaptive-gap requires order <= 128");
        if (packed()) gap_stats=std::make_unique<GapCounters[]>(128);
        root = make_page(true);
        if (mixed()) root->stripes=std::make_unique<IntentStripes>();
    }

    RidLock* allocate_lock(txnid_t owner) {
        const auto index = lock_next.fetch_add(1, std::memory_order_relaxed);
        RidLock* lock = index < kLockArena ? &lock_arena[index] : new RidLock();
        lock->owner.store(owner, std::memory_order_release);
        lock->readers.store(0, std::memory_order_relaxed);
        lock->wounded.store(false, std::memory_order_relaxed);
        ++key_acquires;
        if (granularity == Granularity::Double) ++row_x_acquires;
        return lock;
    }

    Page* make_page(bool leaf) {
        auto page = std::make_unique<Page>();
        page->leaf = leaf;
        if (leaf && packed()) page->gaps=std::make_unique<PackedGaps>();
        page->keys.reserve(order);
        page->children.reserve(order + 1);
        return pages.publish(std::move(page));
    }

    Page* page_by_id(std::uint64_t id) const { return pages.get(id); }

    std::size_t leaf_size(const Page* page) const {
        if (!page->has_duplicates) return page->clusters.size();
        std::size_t count = 0;
        for (const auto& cluster : page->clusters) count += cluster.rids.size();
        return count;
    }

    std::vector<Entry> leaf_entries(const Page* page) const {
        std::vector<Entry> entries;
        entries.reserve(leaf_size(page));
        for (const auto& cluster : page->clusters)
            for (const auto& rid : cluster.rids) entries.push_back({cluster.key, rid.rid, rid.value});
        return entries;
    }

    // Split at a RID boundary, even when both halves share a key.
    // Move whole clusters except for the one containing the boundary.
    Entry split_leaf_records(Page* left, Page* right) {
        right->has_duplicates=left->has_duplicates;
        auto separator=left->split_records_into(*right, leaf_size(left));
        // Left can have a fragmented directory. Right is freshly allocated.
        if (packed()) left->gaps->reset_directory();
        return separator;
    }

    Entry leaf_at(const Page* page, std::size_t key_slot, std::size_t rid_slot) const {
        const auto& cluster = page->clusters.at(key_slot);
        const auto& rid = cluster.rids.at(rid_slot);
        return {cluster.key, rid.rid, rid.value};
    }

    bool valid(const Transaction& tx) const { return tx.state_ && tx.state_->index == this && tx.state_->active; }

    void posc() {
        std::shared_lock<std::shared_mutex> wait(tree_latch, std::defer_lock);
        { const auto wb=std::chrono::steady_clock::now(); wait.lock();
          tree_latch_wait_ns.fetch_add(static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-wb).count()),std::memory_order_relaxed); }
    }

    bool middle() const {
        return granularity == Granularity::Middle || adaptive();
    }

    // The offline builder can reparent children. Readers holding only
    // the leaf latch use acquire/release on the actual parent link.
    static void attach(Page* child, Page* parent) {
        __atomic_store_n(&child->parent, parent, __ATOMIC_RELEASE);
    }
    static Page* parent_of(Page* child) {
        return __atomic_load_n(&child->parent, __ATOMIC_ACQUIRE);
    }

    Status lock_leaf(Page* page, bool write, bool parent = false) {
        ScopeNs lock_timer(local_totals().lock_ns);
        if (write) {
            std::uint64_t expected = 0;
            if (!page->intent_lock.compare_exchange_strong(expected, kLeafX)) {
                ++local_totals().leaf_conflicts;
                return Status::Conflict;
            }
            ++(parent ? local_totals().parent_x : local_totals().x_acquires);
        } else {
            // Atomic S add only while no X bit is present. fetch_add followed
            // by a check races with an X release store(0) and can lose the S
            // count, which later underflows on release.
            std::uint64_t current = page->intent_lock.load(std::memory_order_acquire);
            for (;;) {
                if (current & 0xFFFFull) {
                    ++local_totals().leaf_conflicts;
                    return Status::Conflict;
                }
                if (page->intent_lock.compare_exchange_weak(
                        current, current + kLeafS, std::memory_order_acq_rel,
                        std::memory_order_acquire))
                    break;
            }
            ++(parent ? local_totals().parent_s : local_totals().s_acquires);
        }
        count_grant();
        return Status::Ok;
    }

    void unlock_leaf(Page* page, bool write) {
        if (write) page->intent_lock.store(0, std::memory_order_release);
        else page->intent_lock.fetch_sub(kLeafS, std::memory_order_acq_rel);
        count_release();
    }

    static txnid_t lock_owner(const RidLock* lock) {
        return lock ? lock->owner.load(std::memory_order_acquire) : 0;
    }

    bool wounded_tx(const State& tx) const {
        for (const auto& held : tx.locks)
            if (held.lock->wounded.load(std::memory_order_acquire)) return true;
        return false;
    }

    void release_locks(State& tx) {
        ScopeNs release_timer(local_totals().release_ns);
        for (const auto& held : tx.locks) {
            if (held.exclusive) held.lock->owner.store(0, std::memory_order_release);
            else held.lock->readers.fetch_sub(1, std::memory_order_acq_rel);
            held.lock->wounded.store(false, std::memory_order_relaxed);
        }
        tx.locks.clear();
    }

    // Strict2PL leaf ownership: one S/X per leaf, held until commit. A write
    // after a scan upgrades S to X only when no other reader remains.
    Status acquire_leaf(State& tx, Page* page, bool write, bool parent = false) {
        if (!tx.held_leaves.empty() && tx.held_leaves.back().page == page &&
            (!write || tx.held_leaves.back().exclusive)) return Status::Ok;
        for (auto& held : tx.held_leaves) {
            if (held.page != page) continue;
            if (held.intent) return Status::Conflict;
            if (held.exclusive || !write) return Status::Ok;
            // Upgrade without opening a window in which another writer can enter.
            std::uint64_t expected = kLeafS;
            if (page->intent_lock.compare_exchange_strong(expected, kLeafX)) {
                held.exclusive = true;
                ++(parent ? local_totals().parent_x : local_totals().x_acquires);
                return Status::Ok;
            }
            ++local_totals().leaf_conflicts;
            return Status::Conflict;
        }
        return acquire_new_leaf(tx, page, write, parent);
    }

    Status acquire_new_leaf(State& tx, Page* page, bool write, bool parent = false) {
        const auto status = lock_leaf(page, write, parent);
        if (status == Status::Ok) tx.held_leaves.push_back({page, write});
        return status;
    }

    void release_held_leaves(State& tx) {
        ScopeNs release_timer(local_totals().release_ns);
        if (packed() && (tx.leaf_is || tx.leaf_ix)) {
            // Undo has already restored the directory. Drop children before IX/IS.
            const auto words=tx.gap_count;
            const auto start=tx.sample_words?Tick::now():Tick::time_point{};
            tx.release_gaps();
            if (tx.sample_words && words && tx.acquire_time) {
                const auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(Tick::now()-start).count();
                Cost::observe(word_ns,(tx.acquire_time+ns)/words);
            }
            auto& counters=local_gap_stats();
            if (words) counters.words.fetch_add(words,std::memory_order_relaxed);
            if (tx.gap_reads) counters.reads.fetch_add(tx.gap_reads,std::memory_order_relaxed);
            if (tx.gap_write_words) counters.write_words.fetch_add(tx.gap_write_words,std::memory_order_relaxed);
            if (tx.gap_writes) counters.writes.fetch_add(tx.gap_writes,std::memory_order_relaxed);
            if (tx.leaf_is) counters.is.fetch_add(tx.leaf_is,std::memory_order_relaxed);
            if (tx.leaf_ix) counters.ix.fetch_add(tx.leaf_ix,std::memory_order_relaxed);
        }
        const bool sample_scan = priced() && tx.acquire_time && tx.undo.empty() &&
                                 !tx.held_leaves.empty();
        const auto release_start = sample_scan ? Tick::now() : Tick::time_point{};
        if (adaptive()) {
            for (auto i=tx.held_leaves.rbegin(); i!=tx.held_leaves.rend(); ++i) {
                if(i->intent) {
                    auto& word = i->stripe==8 ? i->page->intent_lock :
                        i->page->stripes->slots[i->stripe].word;
                    word.fetch_sub(i->intent,std::memory_order_release);
                    count_release();
                } else unlock_leaf(i->page,i->exclusive);
            }
        } else for (auto& held : tx.held_leaves) unlock_leaf(held.page, held.exclusive);
        if (sample_scan) {
            const auto release_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                Tick::now()-release_start).count();
            Cost::observe(page_lock_ns,(tx.acquire_time+release_ns)/tx.held_leaves.used);
        }
        tx.held_leaves.clear();
    }

    // Price a page using local incompatibility samples, not the global write mix.
    unsigned cached_loss(Page* page,std::uint64_t v,bool write,bool leaf) {
        const bool clash=write ? v!=0 : (v&(maskIX|0xffffu))!=0;
        const bool update=Cost::sample();
        return Cost::loss(page->scan_policy,write,clash,leaf,
                          update?failure_ns.load(std::memory_order_relaxed):0,update);
    }

    // Count intersected leaves only when the lower bound cannot decide.
    // A failed latch probe is advisory: conservatively descend.
    unsigned span(Page* parent,Page* page,idx_key_t end) {
        std::shared_lock<std::shared_mutex> view(parent->latch,std::try_to_lock);
        if(!view || parent_of(page)!=parent) return 0;
        auto it=std::find(parent->children.begin(),parent->children.end(),page);
        if(it==parent->children.end()) return 0;
        const auto first=std::size_t(it-parent->children.begin());
        const auto last=parent->child_slot(Entry{end-1,UINT64_MAX,0},less);
        return last<first?0:static_cast<unsigned>(last-first+1);
    }

    struct LeafPlan {
        std::uint64_t masks[PackedGaps::words];
        unsigned used=0;
        bool ready=false, gap=false, fresh=false;
        std::uint64_t cost=0;
    };

    // Build masks once under the leaf latch. Unused mask entries are never read.
    void plan_leaf(LeafPlan& plan,Page* page,bool write,idx_key_t end,
                   std::size_t first,const Entry* insert,std::uint64_t v) {
        auto& block=*page->gaps;
        const auto count=page->clusters.size();
        const auto rates=Cost::rates(write);
        const auto loss=cached_loss(page,v,write,true);
        const auto whole=Cost::leaf_cost(rates,loss);
        const bool forced=write ? v!=0 : (v&maskIX)!=0;
        const auto price=word_ns.load(std::memory_order_relaxed);
        plan.ready=true;
        plan.cost=whole;
        if(!forced && whole<=rates.leaf_intent+price) return;
        auto select=[&](unsigned pos) {
            const auto slot=block.slots[pos];
            const unsigned i=slot/8,bit=1u<<i;
            if (!(plan.used&bit)) plan.masks[i]=0;
            plan.masks[i]|=PackedGaps::lane(slot);
            plan.used|=bit;
        };
        unsigned slots=1;
        if (write) {
            select(first);
            plan.fresh=first==count || page->clusters[first].key!=insert->key;
            if(plan.fresh) {
                // A normal insert always has a spare; full leaves take split X.
                block.choose_spare(first,count);
                select(count+1);
            }
        } else {
            const auto last=end?page->cluster_slot(end,std::less<idx_key_t>{}):count;
            slots=static_cast<unsigned>(last-first+1);
            for (auto i=first;i<=last;++i) select(i);
        }
        const auto gaps=Cost::gap_cost(rates,loss,slots,count+1,__builtin_popcount(plan.used),price);
        plan.gap=forced || gaps<whole;
        if (plan.gap) plan.cost=gaps;
    }

    // Parent and child share the same cost unit. No based-on-cost decision
    // grants a lock: the compatibility CAS below remains authoritative.
    bool descend_for_cost(Page* parent,Page* page,bool write,idx_key_t end,
                          const Entry* insert,std::size_t& first,LeafPlan& plan,std::uint64_t v) {
        const auto rates=Cost::rates(write);
        const auto whole=Cost::page_cost(rates,cached_loss(parent,v,write,false));
        if (write?v!=0:(!end || (v&(maskIX|0xffffu)))) return true;
        const auto lower=Cost::min_child(rates);
        if (whole<=Cost::descend(rates,lower,1)) return false;
        const unsigned n=write?1:span(parent,page,end);
        if (!n) return true;
        if (whole<=Cost::descend(rates,lower,n)) return false;
        if(write) first=page->cluster_slot(insert->key,std::less<idx_key_t>{});
        plan_leaf(plan,page,write,end,first,insert,page->intent_lock.load(std::memory_order_relaxed));
        return Cost::descend(rates,plan.cost,n)<whole;
    }

    // Sample once per ~8 first visits, refresh after 32 accepted observations.
    // A missed CAS only drops feedback. Never spin or wait for a policy refresh.
    std::uint32_t scan_threshold(Page* p,bool write) const {
        constexpr unsigned period=32;
        static thread_local std::uint32_t rng=[] {
            static std::atomic<std::uint32_t> seeds{1};
            return seeds.fetch_add(1,std::memory_order_relaxed)*2654435761u;
        }();
        rng^=rng<<13; rng^=rng>>17; rng^=rng<<5;
        auto old=p->scan_policy.load(std::memory_order_relaxed);
        const auto cached=static_cast<std::uint32_t>(old);
        if(rng&7u) return cached;
        const unsigned samples=((old>>32)&0xffffu)+1;
        const unsigned writes=(old>>48)+unsigned(write);
        std::uint64_t next;
        if(samples<period) {
            next=cached | (std::uint64_t(samples)<<32) | (std::uint64_t(writes)<<48);
        } else {
            // .67, 32 workers, theta=0. Estimated excess aborts may exceed one.
            // IS + n*leafS - parentS > loss*(1-n/fanout), no wait cost.
            constexpr double parentS=1476.40, parentIS=1512.81, leafS=1784.24;
            constexpr double abort_ns=4847.33, overlap=0.10;
            const double loss=(workers-1)*overlap*writes/period*abort_ns;
            const double numerator=loss+parentS-parentIS;
            next=0;
            if(numerator>=leafS) {
                std::shared_lock<std::shared_mutex> view(p->latch,std::try_to_lock);
                if(!view || p->children.empty()) return cached;
                next=static_cast<std::uint32_t>(numerator/(leafS+loss/p->children.size()));
            }
        }
        if(!p->scan_policy.compare_exchange_strong(old,next,std::memory_order_relaxed))
            return static_cast<std::uint32_t>(old);
        return static_cast<std::uint32_t>(next);
    }

    bool prefer_parent(Page* p,Page* leaf,idx_key_t end,std::uint32_t threshold) {
        if(!end) return false;
        if(!threshold) return true;
        std::shared_lock<std::shared_mutex> view(p->latch,std::try_to_lock);
        if(!view || parent_of(leaf)!=p || p->children.empty()) return false;
        auto it=std::find(p->children.begin(),p->children.end(),leaf);
        if(it==p->children.end()) return false;
        const auto first=std::size_t(it-p->children.begin());
        const auto last=p->child_slot(Entry{end-1,UINT64_MAX,0},less);
        return last>=first && last-first+1>threshold;
    }

    // The caller holds the leaf latch, so the directory cannot move during
    // selection. A failed batch stays in the transaction's undo/release list.
    Status packed_leaf(State& tx, Page* page, bool write, idx_key_t end,
                       std::size_t first,const Entry* insert,LeafPlan& plan) {
        ScopeNs timer(local_totals().lock_ns);
        auto conflict=[&] { ++local_totals().leaf_conflicts; return Status::Conflict; };
        auto v=page->intent_lock.load();
        std::uint64_t mode;
        for (;;) {
            if ((v&0xffffu) || (write && (v&maskS))) return conflict();
            if (!plan.ready) plan_leaf(plan,page,write,end,first,insert,v);
            const bool forced=write?v!=0:(v&maskIX)!=0;
            if (forced && !plan.gap) {
                if (!plan.used) plan_leaf(plan,page,write,end,first,insert,v);
                plan.gap=true;
            }
            mode=plan.gap?(write?kIX:kIS):(write?kLeafX:kLeafS);
            if ((v&(mode*65535))==mode*65535) return conflict();
            if (page->intent_lock.compare_exchange_weak(v,v+mode)) break;
        }
        tx.held_leaves.push_back({page,write&&!plan.gap,plan.gap?mode:0});
        count_grant();
        if (!plan.gap) { ++(write?local_totals().x_acquires:local_totals().s_acquires); return Status::Ok; }
        if (write) ++tx.leaf_ix; else ++tx.leaf_is;
        auto& block=*page->gaps;
        if(!tx.gap_count) tx.sample_words=Cost::sample() && Cost::sample();
        tx.reserve_gaps(__builtin_popcount(plan.used));
        const auto start=tx.sample_words?Tick::now():Tick::time_point{};
        for (auto used=plan.used;used;used&=used-1) {
            const auto i=__builtin_ctz(used);
            auto& word=block.locks[i];
            const auto mask=plan.masks[i];
            if (!PackedGaps::acquire(word,mask,write)) {
                tx.sample_words=false;
                return conflict();
            }
            tx.remember_gap({&word,write?mask<<7:mask});
            if(write) ++tx.gap_write_words;
            (write?tx.gap_writes:tx.gap_reads)+=__builtin_popcountll(mask);
        }
        if(tx.sample_words)
            tx.acquire_time+=std::chrono::duration_cast<std::chrono::nanoseconds>(Tick::now()-start).count();
        if(write && plan.fresh) block.insert_before(first,page->clusters.size());
        return Status::Ok;
    }

    Status adaptive_lock(State& tx,Page* page,bool write,idx_key_t end,
                         std::size_t first,const Entry* insert,std::size_t* position) {
        LeafPlan plan;
        if (packed() && write && (!insert || !position || page->clusters.size()+1>=PackedGaps::capacity))
            return Status::Invalid;
        auto child=[&]() {
            if (!packed()) return acquire_leaf(tx,page,write);
            if (write) {
                if (!plan.ready) first=page->cluster_slot(insert->key,std::less<idx_key_t>{});
                *position=first;
            }
            return packed_leaf(tx,page,write,end,first,insert,plan);
        };
        Page* p=parent_of(page);
        if(!p) return child();
        for(auto it=tx.held_leaves.rbegin();it!=tx.held_leaves.rend();++it) {
            if(it->page!=p) continue;
            if(it->exclusive) return Status::Ok;
            if(write && it->intent!=kIX) return Status::Conflict;
            if(!it->intent) return Status::Ok;
            return child();
        }
        auto v=p->intent_lock.load();
        const bool fine=packed() && descend_for_cost(p,page,write,end,insert,first,plan,v);
        const auto threshold=packed()?0:scan_threshold(p,write);
        bool coarse=!write && !fine && !(v&maskIX) && prefer_parent(p,page,end,threshold);
        bool whole=false;
        std::uint64_t unit=0;
        {
            ScopeNs timer(local_totals().lock_ns);
            for(;;) {
                if((v&0xffffu) || (write && (v&maskS))) {
                    ++local_totals().leaf_conflicts;
                    return Status::Conflict;
                }
                if(coarse && (v&maskIX)) { coarse=false; ++adaptive_fallbacks; }
                // Parent X is legal only on an empty word. A racing intent
                // makes this attempt fall back to IX, never overwrite the holder.
                whole=packed() && write && !fine && v==0;
                unit=whole?kLeafX:write?kIX:coarse?kLeafS:kIS;
                if((v & (unit*65535))==unit*65535) return Status::Conflict;
                if(!p->intent_lock.compare_exchange_weak(v,v+unit)) continue;
                break;
            }
        }
        tx.held_leaves.push_back({p,whole,(whole || coarse)?0:unit});
        count_grant();
        auto& counters=local_totals();
        if(whole) ++counters.parent_x;
        else if(coarse) ++counters.parent_s;
        else if(write) ++counters.ix;
        else ++counters.is;
        if(parent_of(page)!=p) { ++local_totals().leaf_conflicts; return Status::Conflict; }
        if (whole || coarse) return Status::Ok;
        return child();
    }

    // Mixed uses one lock word per page at every depth. A partial reader
    // takes IS, a writer IX. Only X can change a node's routing table.
    Status mixed_internal(State& tx, Page* p, std::uint64_t mode, bool fresh = false) {
        ScopeNs timer(local_totals().lock_ns);
        // The range traversal checks prior owners and visits each node once.
        if (!fresh) for (auto& h : tx.held_leaves) {
            if (h.page != p) continue;
            if (h.exclusive || mode == kIS || h.intent == mode) return Status::Ok;
            // A reader already below this node retains its fine locks.
            if (mode == kLeafS) return h.intent ? Status::Conflict : Status::Ok;
            if (p->stripes) {
                auto& gate=p->intent_lock;
                if (mode==kIX && h.intent==kIS) {
                    auto& slot=p->stripes->slots[h.stripe].word;
                    auto old=slot.load();
                    while ((old & maskIX)!=maskIX) {
                        if (!slot.compare_exchange_weak(old,old+kIX)) continue;
                        if (!(gate.load() & (maskS|0xffffu))) {
                            slot.fetch_sub(kIS);
                            h.intent=kIX;
                            ++local_totals().ix;
                            return Status::Ok;
                        }
                        slot.fetch_sub(kIX);
                        break;
                    }
                } else {
                    auto expected=h.intent ? std::uint64_t{0} : kLeafS;
                    if (gate.compare_exchange_strong(expected,kLeafX)) {
                        if (!p->stripes->conflicts(true,h.stripe,h.intent)) {
                            if (h.intent) p->stripes->slots[h.stripe].word.fetch_sub(h.intent);
                            h.intent=0;
                            h.exclusive=true;
                            ++local_totals().parent_x;
                            return Status::Ok;
                        }
                        gate.store(expected);
                    }
                }
                ++local_totals().leaf_conflicts;
                return Status::Conflict;
            }
            if (mode == kIX && h.intent == kIS) {
                auto v = p->intent_lock.load();
                while (!(v & maskS) && (v & maskIX) != maskIX) {
                    if (p->intent_lock.compare_exchange_weak(v, v - kIS + kIX)) {
                        h.intent = kIX;
                        ++local_totals().ix;
                        return Status::Ok;
                    }
                }
            } else {
                // Split or write under our own subtree S. Never drop the
                // original lock before obtaining sole ownership.
                auto expected = h.intent ? h.intent : kLeafS;
                if (p->intent_lock.compare_exchange_strong(expected, kLeafX)) {
                    h.intent = 0;
                    h.exclusive = true;
                    ++local_totals().parent_x;
                    return Status::Ok;
                }
            }
            ++local_totals().leaf_conflicts;
            return Status::Conflict;
        }
        if (mode == kLeafX) {
            if (!p->stripes) return acquire_leaf(tx, p, true, true);
            std::uint64_t expected=0;
            if (!p->intent_lock.compare_exchange_strong(expected,kLeafX)) {
                ++local_totals().leaf_conflicts;
                return Status::Conflict;
            }
            if (p->stripes->conflicts(true)) {
                p->intent_lock.store(0);
                ++local_totals().leaf_conflicts;
                return Status::Conflict;
            }
            tx.held_leaves.push_back({p,true});
            ++local_totals().parent_x;
            count_grant();
            return Status::Ok;
        }
        const unsigned stripe = p->stripes && mode!=kLeafS ?
            static_cast<unsigned>(&local_totals()-totals)%8 : 8;
        auto& word = stripe==8 ? p->intent_lock : p->stripes->slots[stripe].word;
        auto v = word.load();
        for (;;) {
            if ((v & 0xffffu) || (mode == kIX && (v & maskS)) ||
                (mode == kLeafS && (v & maskIX)) ||
                (v & (mode * 65535)) == mode * 65535) {
                if (mode != kLeafS) ++local_totals().leaf_conflicts;
                return Status::Conflict;
            }
            if (word.compare_exchange_weak(v, v + mode)) break;
        }
        if (p->stripes && (mode==kLeafS ? p->stripes->conflicts(false) :
            (p->intent_lock.load() & (0xffffu | (mode==kIX ? maskS : 0))))) {
            word.fetch_sub(mode);
            if (mode!=kLeafS) ++local_totals().leaf_conflicts;
            return Status::Conflict;
        }
        tx.held_leaves.push_back({p, false, mode == kLeafS ? 0 : mode, stripe});
        count_grant();
        auto& stats = local_totals();
        if (mode == kIS) ++stats.is;
        else if (mode == kIX) ++stats.ix;
        else ++stats.parent_s;
        return Status::Ok;
    }

    // Sample direct-parent visits, including failed write attempts. A lost
    // update only affects granularity selection, never lock compatibility.
    static std::uint64_t write_pressure(Page* parent, bool write) {
        auto value = parent->scan_policy.load(std::memory_order_relaxed);
        if (Cost::sample()) {
            const auto next = (15 * value + (write ? 1024 : 0) + 8) / 16;
            parent->scan_policy.compare_exchange_strong(value, next, std::memory_order_relaxed);
        }
        return value;
    }

    // Under the parent latch, remember six sampled insert destinations
    // (one-based slots, zero is empty) above a 16-bit pressure EWMA.
    // Contended updates can be dropped. Nothing here authorizes a lock.
    static std::uint64_t heat_sample(Page* p, std::size_t destination = 0) {
        auto old = p->scan_policy.load(std::memory_order_relaxed);
        if (Cost::sample()) {
            auto history = old >> 16;
            if (destination && p->children.size() <= 255)
                history = (history << 8) | destination;
            const auto pressure = (15 * (old & 65535) + (destination ? 1024 : 0) + 8) / 16;
            p->scan_policy.compare_exchange_strong(old, (history << 16) | pressure,
                                                   std::memory_order_relaxed);
        }
        return old;
    }

    // Called with exclusive latch when insert/delete renumbers slots.
    // Under this latch no other heat_sample can modify the history.
    void forget_slots(Page* parent) {
        if (!heat()) return;
        const auto state = parent->scan_policy.load(std::memory_order_relaxed);
        if (state >> 16) parent->scan_policy.store(state & 65535, std::memory_order_relaxed);
    }

    // The exclusive parent latch protects both the slot array and this
    // remapping. A sampled write to the split child could land in either
    // half; discard it. Siblings to its right move one position.
    void split_slots(Page* p, std::size_t split) {
        if (!marginal() || p->children.size() > order || p->children.size() > 255) {
            forget_slots(p);
            return;
        }
        const auto old = p->scan_policy.load(std::memory_order_relaxed);
        auto next = old & 65535;
        unsigned shift = 16;
        for (auto history = old >> 16; history; history >>= 8) {
            const auto one_based = history & 255;
            if (one_based == split + 1) continue;
            next |= (one_based + (one_based > split + 1)) << shift;
            shift += 8;
        }
        if (next != old) p->scan_policy.store(next, std::memory_order_relaxed);
    }

    // Discover the split suffix before publishing any new IX. Otherwise
    // writers queued on a full leaf can all pin the very page that needs X.
    // The caller latches the target. Pin ancestors top down without taking
    // ancestor latches, validating each atomic link after its parent is pinned.
    Status pin_ancestors(State& tx, Page* target) {
        if (target == root) return Status::Ok;
        Page* parent = parent_of(target);
        if (parent && target->leaf && (granularity == Granularity::MixedCost || granularity == Granularity::MixedPrice))
            write_pressure(parent, true);
        // Check before recursion. The first descent of a transaction
        // cannot already own this page; the recursion pins only ancestors.
        const bool fresh = tx.held_leaves.empty();
        if (!parent || pin_ancestors(tx, parent) != Status::Ok ||
            mixed_internal(tx, parent, kIX, fresh) != Status::Ok ||
            parent_of(target) != parent) return Status::Conflict;
        return Status::Ok;
    }

    // One S replaces one IS plus N leaf locks. Estimate extra conflicting
    // writes from the uncovered fraction and sampled local write attempts.
    // Both lock maintenance and failed-attempt estimates are in ns.
    bool price_parent(const State& tx, Page* p, std::size_t first, std::size_t touched, std::size_t fanout) {
        // Failed attempts still contribute their observed cost. Sample
        // demand only once, not once per retry of this logical request.
        const auto state = tx.retry ? p->scan_policy.load(std::memory_order_relaxed) :
                           heat() ? heat_sample(p) : write_pressure(p, false);
        const auto pressure = state & 65535;
        if (touched < (marginal() ? 2u : 3u) || touched == fanout) return false;
        // Marginal uses the estimated extra conflict cost even on a
        // narrow boundary; the other two policies require half coverage.
        if (!marginal() && fanout - touched > touched) return false;
        const auto saved = touched * double(page_lock_ns.load(std::memory_order_relaxed));
        const double w = pressure / 1024.0;
        double outside = double(fanout - touched) / fanout;
        // Smooth the empirical share with one uniform observation. Large
        // parents and empty histories retain the uniform estimate.
        if (heat()) {
            unsigned samples = 0, misses = 0;
            for (auto history = state >> 16; history; history >>= 8) {
                const auto slot = (history & 255) - 1;
                ++samples;
                misses += slot < first || slot >= first + touched;
            }
            outside = (outside + misses) / (1 + samples);
        }
        // For marginal, w is conditional on visiting *this* parent.
        // Convert it to ordinary write visits per scan and cap exposure
        // by concurrency. Other plans retain the original worker model.
        const double writes = marginal() ?
            std::min(double(workers), double(pressure) / std::max(1.0, 1024.0 - pressure)) :
            w * (1 + (workers-1)*w);
        const auto penalty = writes * outside * failure_ns.load(std::memory_order_relaxed);
        return saved > penalty;
    }

    struct Cover {
        std::vector<Entry>* rows; // null for cursor positioning
        unsigned prior; // before this traversal, which visits each node once
        bool internal = false, leaf = false;
    };

    // The transaction already holds S or X on this subtree. No writer can
    // change routing or records below it without conflicting IX. Traverse
    // children in key order, never following a sibling outside the cover.
    Status read_covered(State& tx, Page* p, const Entry& lo, const Entry& hi,
                        std::vector<Entry>* rows) {
        if (!rows) return Status::Ok;
        if (!p->leaf) {
            const auto first = p->child_slot(lo, less);
            const auto last = p->child_slot(hi, less);
            for (auto i = first; i <= last; ++i) {
                const auto rc = read_covered(tx, p->children[i], lo, hi, rows);
                if (rc != Status::Ok) return rc;
            }
            return Status::Ok;
        }
        for (const auto& cluster : p->clusters) {
            if (cluster.key < lo.key) continue;
            if (cluster.key > hi.key) break;
            for (const auto& item : cluster.rids) {
                if (const auto owner = lock_owner(item.lock); owner && owner != tx.id)
                    return Status::Conflict;
                rows->push_back({cluster.key, item.rid, item.value});
            }
        }
        return Status::Ok;
    }

    Status cover(State& tx, Page* p, const Entry& lo, const Entry& hi,
                 bool from_left, bool to_right, Cover& selected) {
        Hold latch(p, false);
        if (p->sm || p->retired) return Status::Conflict;
        if (p->leaf) {
            // IS pins each routing table, so this walk reaches every leaf
            // once. Earlier operations can still have overlapping locks.
            const auto rc = selected.prior ? acquire_leaf(tx, p, false) :
                                            acquire_new_leaf(tx, p, false);
            if (rc != Status::Ok) return rc;
            selected.leaf = true;
            return read_covered(tx, p, lo, hi, selected.rows);
        }
        bool pinned = false;
        for (unsigned j = 0; j < selected.prior; ++j) {
            const auto& h = tx.held_leaves.begin()[j];
            if (h.page != p) continue;
            if (!h.intent) return read_covered(tx, p, lo, hi, selected.rows);
            pinned = true; // Retain earlier fine locks when widening a read.
            break;
        }
        const auto first = from_left ? std::size_t{0} : p->child_slot(lo, less);
        const auto last = to_right ? p->children.size()-1 : p->child_slot(hi, less);
        const auto fanout = p->children.size();
        const auto touched = last - first + 1;
        const bool direct = p->children.front()->leaf;
        bool partial = false;
        if (!pinned && direct && priced()) {
            partial = price_parent(tx, p, first, touched, fanout);
        } else if (!pinned && direct && granularity == Granularity::MixedCost) {
            // Require at least three leaves. The coverage threshold rises
            // from 25% to 100% as sampled local write pressure reaches 25%.
            const auto pressure = write_pressure(p, false);
            partial = touched >= 3 && touched < fanout &&
                      touched * 1024 >= fanout * (256 + 3 * pressure);
        }
        if (!pinned && ((from_left && to_right) || (direct && touched == fanout) || partial)) {
            if (mixed_internal(tx, p, kLeafS, true) == Status::Ok) {
                selected.internal = true;
                if (partial) ++local_totals().partial_parent_s;
                latch.release();
                return read_covered(tx, p, lo, hi, selected.rows);
            }
            // IX can outlive the conflicting leaf lock during release. Try
            // the exact child cover under IS. An active X still excludes IS.
            ++adaptive_fallbacks;
        }
        if (!pinned && mixed_internal(tx, p, kIS, true) != Status::Ok) return Status::Conflict;
        // IS pins the routing table through transaction end. Drop the
        // physical latch before descending into either boundary.
        latch.release();
        for (auto i = first; i <= last; ++i) {
            const auto rc = cover(tx, p->children[i], lo, hi,
                                  from_left || i > first, to_right || i < last, selected);
            if (rc != Status::Ok) return rc;
        }
        return Status::Ok;
    }

    Status lock_range(State& tx, idx_key_t lo, idx_key_t hi, std::vector<Entry>* rows = nullptr) {
        Cover selected{rows, tx.held_leaves.used};
        const bool sample = priced() && !selected.prior && Cost::sample();
        const auto begin = sample ? local_totals().lock_ns.load(std::memory_order_relaxed) : 0;
        // Include every physical RID for both logical endpoints.
        const auto rc = cover(tx, root, {lo,0,0}, {hi,std::numeric_limits<rid_t>::max(),0},
                              lo == 0, hi == std::numeric_limits<idx_key_t>::max(), selected);
        if (sample && rc == Status::Ok)
            tx.acquire_time = local_totals().lock_ns.load(std::memory_order_relaxed)-begin;
        if (rc == Status::Ok && selected.internal && selected.leaf) ++local_totals().mixed_covers;
        return rc;
    }

    Status lock_tx(State& tx, Page* page, bool write,idx_key_t end=0,
                   std::size_t first=0,const Entry* insert=nullptr,std::size_t* position=nullptr) {
        if (isolation == Isolation::LatchOnly) return Status::Ok;
        if (mixed() && !tx.loading) return write ? acquire_leaf(tx, page, true) : Status::Ok;
        if(adaptive() && !tx.loading) return adaptive_lock(tx,page,write,end,first,insert,position);
        if (middle()) {
            Page* parent = parent_of(page);
            if (!parent) return acquire_leaf(tx, page, write); // root is still a leaf
            const auto rc = acquire_leaf(tx, parent, write, true);
            if (rc != Status::Ok) return rc;
            // A split might have finished between reading the pointer and CAS.
            // Once this parent is locked, a new split needs its conflicting X.
            if (parent_of(page) != parent) {
                ++local_totals().leaf_conflicts;
                return Status::Conflict;
            }
            return Status::Ok;
        }
        if (isolation == Isolation::Strict2PL) return acquire_leaf(tx, page, write);
        return lock_leaf(page, write);
    }

    void unlock_tx(State&, Page* page, bool write) {
        if (isolation != Isolation::Strict2PL && isolation != Isolation::LatchOnly) unlock_leaf(page, write);
    }

    Status wait_lock(const State& tx, RidLock* lock) {
        if (!lock) return Status::Ok;
        auto owner = lock->owner.load(std::memory_order_acquire);
        if (!owner || owner == tx.id) return Status::Ok;
        if (policy == WaitPolicy::NoWait) return Status::Conflict;
        const bool older = tx.id < owner;
        if (policy == WaitPolicy::WaitDie && !older) return Status::Conflict;
        if (policy == WaitPolicy::WoundWait && older) {
            lock->wounded.store(true, std::memory_order_release);
            ++wounds;
        }
        ++key_waits;
        const auto deadline = std::chrono::steady_clock::now() + wait_timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (wounded_tx(tx)) return Status::Conflict;
            owner = lock->owner.load(std::memory_order_acquire);
            if (!owner || owner == tx.id) return Status::Ok;
            std::this_thread::yield();
        }
        return Status::Conflict;
    }

    // One accumulator per scan, including retries. Publish on every exit,
    // including a partial scan that hit a conflicting RID. The clock still
    // brackets each lock_row call, so lock_ns excludes row materialization.
    struct RowStats {
        Impl& index;
        std::uint64_t shared{0}, ns{0};
        ~RowStats() {
            if (shared) {
                index.key_acquires.fetch_add(shared, std::memory_order_relaxed);
                index.row_s_acquires.fetch_add(shared, std::memory_order_relaxed);
            }
            if (ns) index.local_totals().lock_ns.fetch_add(ns, std::memory_order_relaxed);
        }
        struct Timer {
            std::uint64_t& total;
            std::chrono::steady_clock::time_point start{std::chrono::steady_clock::now()};
            ~Timer() {
                total += std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - start).count();
            }
        };
    };

    // Deneva double mode: every touched row takes an S/X lock as well as the
    // leaf/range lock. Row locks are held until commit, matching Deneva's
    // finish()/unlock_read_data + unlock_read_range split.
    Status lock_row(State& tx, RidLock* lock, bool write, RowStats& stats,
                    std::size_t prior_count = SIZE_MAX) {
        RowStats::Timer lock_timer{stats.ns};
        if (!lock) return Status::Invalid;
        const auto count = std::min(prior_count, tx.locks.size());
        for (std::size_t i = 0; i < count; ++i) {
            auto& held = tx.locks[i];
            if (held.lock != lock) continue;
            if (held.exclusive || !write) return Status::Ok;
            // S -> X upgrade: drop our reader slot, then claim X only if no
            // other reader remains.
            lock->readers.fetch_sub(1, std::memory_order_acq_rel);
            txnid_t expected = 0;
            if (lock->owner.compare_exchange_strong(
                    expected, tx.id, std::memory_order_acq_rel,
                    std::memory_order_acquire) &&
                lock->readers.load(std::memory_order_acquire) == 0) {
                held.exclusive = true;
                ++key_acquires;
                ++row_x_acquires;
                return Status::Ok;
            }
            if (expected == 0) lock->owner.store(0, std::memory_order_release);
            lock->readers.fetch_add(1, std::memory_order_acq_rel);
            ++key_conflicts;
            ++row_conflicts;
            return Status::Conflict;
        }
        if (!write) {
            for (;;) {
                const auto owner = lock->owner.load(std::memory_order_acquire);
                if (owner == tx.id) return Status::Ok; // our X covers S
                if (owner != 0) {
                    ++key_conflicts;
                    ++row_conflicts;
                    const auto waited = wait_lock(tx, lock);
                    return waited == Status::Ok ? Status::Conflict : waited;
                }
                auto readers = lock->readers.load(std::memory_order_acquire);
                if (lock->owner.load(std::memory_order_acquire) != 0) continue;
                if (!lock->readers.compare_exchange_weak(
                        readers, readers + 1, std::memory_order_acq_rel,
                        std::memory_order_acquire))
                    continue;
                if (lock->owner.load(std::memory_order_acquire) != 0) {
                    lock->readers.fetch_sub(1, std::memory_order_acq_rel);
                    continue;
                }
                tx.locks.push_back({lock, false});
                ++stats.shared;
                return Status::Ok;
            }
        }
        txnid_t expected = 0;
        if (!lock->owner.compare_exchange_strong(
                expected, tx.id, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            ++key_conflicts;
            ++row_conflicts;
            const auto waited = wait_lock(tx, lock);
            return waited == Status::Ok ? Status::Conflict : waited;
        }
        if (lock->readers.load(std::memory_order_acquire) != 0) {
            lock->owner.store(0, std::memory_order_release);
            ++key_conflicts;
            ++row_conflicts;
            return Status::Conflict;
        }
        tx.locks.push_back({lock, true});
        ++key_acquires;
        ++row_x_acquires;
        return Status::Ok;
    }

    Status lock_row_if_double(State& tx, RidLock* lock) {
        if (granularity != Granularity::Double) return Status::Ok;
        RowStats stats{*this};
        return lock_row(tx, lock, false, stats);
    }

    void note_read(State& tx, Page* page) {
        if (isolation == Isolation::Strict2PL || isolation == Isolation::LatchOnly) return;
        const auto version = page->commit_version.load(std::memory_order_acquire);
        if (!tx.reads.empty() && tx.reads.back().page == page) return;
        for (const auto& read : tx.reads)
            if (read.page == page) return;
        tx.reads.push_back({page, version});
    }

    void note_write(State& tx, Page* page) {
        if (!tx.writes.empty() && tx.writes.back() == page) return;
        for (auto* written : tx.writes)
            if (written == page) return;
        tx.writes.push_back(page);
    }

    bool written(const State& tx, Page* page) const {
        for (auto* written : tx.writes)
            if (written == page) return true;
        return false;
    }

    bool use_full_hint() const {
        return split_latch == SplitLatch::FullHint || split_latch == SplitLatch::HintDetach;
    }

    // Called on non-root leaves only. Updating the leaf version on
    // insert, split and undo makes obsolete observations stop matching.
    static void remember_full(Page* leaf, std::uint64_t version) {
        leaf->scan_policy.store(version, std::memory_order_relaxed);
    }

    struct FullLeaf {
        Page* parent = nullptr;
        Page* leaf = nullptr;
        std::uint64_t version = 0;
    };

    // A caller providing full may receive a split candidate instead of a
    // latched leaf. The candidate authorizes no read or mutation. Only the
    // normal lock_path, including the leaf version and size checks, can write.
    Hold search(const Entry& probe, bool write, bool track_insert = false, FullLeaf* full = nullptr) {
        for (;;) {
            Hold current(root, false);
            if (root->leaf && write) {
                current.release();
                current = Hold(root, true);
                if (!root->leaf) continue;
            }
            for (;;) {
                Page* page = current.page;
                if (page->sm || page->retired) {
                    current.release();
                    posc();
                    break;
                }
                if (page->leaf) return current;
                const auto slot = std::size_t(
                    page->child_slot(probe, less));
                if (slot >= page->children.size()) {
                    current.release();
                    posc();
                    break;
                }
                if (track_insert && !marginal() && page->children[slot]->leaf)
                    heat_sample(page, slot + 1);
                Page* child = page->children[slot];
                if (full && child->leaf) {
                    // Under the parent latch we can identify the candidate,
                    // but must not inspect the child's contents without X.
                    const auto hint = child->scan_policy.load(std::memory_order_relaxed);
                    if (hint && child->version.load(std::memory_order_relaxed) == hint) {
                        *full = {page, child, hint};
                        return {};
                    }
                }
                Hold next;
                if (full && child->leaf && split_latch == SplitLatch::HintDetach) {
                    next.page = child;
                    next.exclusive = std::unique_lock<std::shared_mutex>(child->latch, std::try_to_lock);
                    if (!next.exclusive) {
                        // Do not queue for a hot leaf while pinning its parent shared.
                        // Reverse order uses try_lock only. On any failed route
                        // validation restart once with ordinary latch coupling.
                        const auto version = page->version.load(std::memory_order_relaxed);
                        current.release();
                        local_totals().detached_waits.fetch_add(1, std::memory_order_relaxed);
#ifdef RRL_SPLIT_RACE_TEST
                        extern void pause_detached(idx_key_t);
                        pause_detached(probe.key);
#endif
                        next.exclusive.lock();
                        current.shared = std::shared_lock<std::shared_mutex>(page->latch, std::try_to_lock);
                        if (!current.shared || page->version.load(std::memory_order_relaxed) != version ||
                            page->retired || page->sm || page->leaf || slot >= page->children.size() ||
                            page->children[slot] != child || page->child_slot(probe, less) != slot ||
                            parent_of(child) != page || child->retired || child->sm) {
                            local_totals().detached_restarts.fetch_add(1, std::memory_order_relaxed);
                            full = nullptr;
                            break;
                        }
                        current.page = page;
                    }
#ifdef RRL_SPLIT_RACE_TEST
                    extern void pause_leaf_writer(idx_key_t);
                    pause_leaf_writer(probe.key);
#endif
                } else next = Hold(child, write && child->leaf);
                // Split needs X at this parent, incompatible with both IS
                // and S. Only ordinary inserts can pay for a wider cover.
                if (track_insert && marginal() && next.page->leaf &&
                    leaf_size(next.page) < leaf_capacity)
                    heat_sample(page, slot + 1);
                current = std::move(next);
            }
        }
    }

    Status fetch(State& tx, const Entry& probe, bool strict, Entry& result, Cursor* cursor) {
        for (;;) {
            Hold first = search(probe, false);
            if (first.page->sm || first.page->retired) {
                first.release();
                posc();
                continue;
            }
            Page* target = nullptr;
            std::size_t key_slot = 0, rid_slot = 0;
            Entry found;
            bool have = false;
            auto& clusters = first.page->clusters;
            const auto cluster_index = first.page->cluster_slot(
                probe.key, std::less<idx_key_t>{});
            auto cluster = clusters.begin() + cluster_index;
            if (cluster != clusters.end() && cluster->key == probe.key) {
                auto& rids = cluster->rids;
                auto rid = strict
                    ? std::upper_bound(rids.begin(), rids.end(), probe.rid,
                          [](rid_t value, const Page::RidValue& item) { return value < item.rid; })
                    : std::lower_bound(rids.begin(), rids.end(), probe.rid,
                          [](const Page::RidValue& item, rid_t value) { return item.rid < value; });
                if (rid != rids.end()) {
                    target = first.page;
                    key_slot = std::size_t(cluster - clusters.begin());
                    rid_slot = std::size_t(rid - rids.begin());
                    found = {cluster->key, rid->rid, rid->value};
                    have = true;
                } else {
                    ++cluster;
                }
            }
            // A miss also reads the gap up to the routing fence, even at EOF.
            // Protect it before releasing the search latch or following next.
            if (isolation == Isolation::Strict2PL && !have && cluster == clusters.end()) {
                const auto gap = lock_tx(tx, first.page, false, 0, clusters.size());
                if (gap != Status::Ok) return gap;
            }
            if (!have) {
                if (cluster != clusters.end()) {
                    target = first.page;
                    key_slot = std::size_t(cluster - clusters.begin());
                    rid_slot = 0;
                    found = {cluster->key, cluster->rids.front().rid, cluster->rids.front().value};
                    have = true;
                } else if (first.page->next) {
                    const auto next_id = first.page->next->id;
                    Hold second(first.page->next, false);
                    Page* next = second.page;
                    if (next->retired || next->sm || next->clusters.empty()) {
                        first.release();
                        posc();
                        continue;
                    }
                    const auto locked = lock_tx(tx, next, false);
                    if (locked != Status::Ok) return locked;
                    const auto& first_cluster = next->clusters.front();
                    const auto& first_rid = first_cluster.rids.front();
                    const Entry entry{first_cluster.key, first_rid.rid, first_rid.value};
                    if (mixed() && cursor && stopped(entry.key, cursor->stop_key, cursor->stop)) {
                        cursor->done = true;
                        return Status::NotFound;
                    }
                    const auto row_locked = lock_row_if_double(tx, first_rid.lock);
                    if (row_locked != Status::Ok) {
                        unlock_tx(tx, next, false);
                        return row_locked;
                    }
                    if (const auto owner = lock_owner(first_rid.lock); owner && owner != tx.id) {
                        unlock_tx(tx, next, false);
                        if (isolation == Isolation::ReadCommitted) return Status::Conflict;
                        if (wait_lock(tx, first_rid.lock) != Status::Ok) return Status::Conflict;
                        continue;
                    }
                    note_read(tx, next);
                    const auto version = next->version.load(std::memory_order_acquire);
                    unlock_tx(tx, next, false);
                    result = entry;
                    if (cursor) {
                        cursor->txn = tx.id;
                        cursor->current = entry;
                        cursor->page = next_id;
                        cursor->version = version;
                        cursor->slot = 0;
                        cursor->rid_slot = 0;
                        cursor->positioned = true;
                    }
                    return Status::Ok;
                } else {
                    if (cursor) cursor->done = true;
                    return Status::NotFound;
                }
            }
            if (mixed() && cursor && stopped(found.key, cursor->stop_key, cursor->stop)) {
                cursor->done = true;
                return Status::NotFound;
            }
            const auto locked = lock_tx(tx, target, false);
            if (locked != Status::Ok) return locked;
            RidLock* rid_lock = target->clusters[key_slot].rids[rid_slot].lock;
            const auto row_locked = lock_row_if_double(tx, rid_lock);
            if (row_locked != Status::Ok) {
                unlock_tx(tx, target, false);
                return row_locked;
            }
            if (const auto owner = lock_owner(rid_lock); owner && owner != tx.id) {
                unlock_tx(tx, target, false);
                if (isolation == Isolation::ReadCommitted) return Status::Conflict;
                if (wait_lock(tx, rid_lock) != Status::Ok) return Status::Conflict;
                continue;
            }
            note_read(tx, target);
            const auto version = target->version.load(std::memory_order_acquire);
            unlock_tx(tx, target, false);
            result = found;
            if (cursor) {
                cursor->txn = tx.id;
                cursor->current = found;
                cursor->page = target->id;
                cursor->version = version;
                cursor->slot = key_slot;
                cursor->rid_slot = rid_slot;
                cursor->positioned = true;
            }
            return Status::Ok;
        }
    }

    // Called before publishing a newly created lock resource. All children
    // moved by a split stay under the splitting transaction's X protection.
    void protect_new(State& tx, Page* page, bool parent = true) {
        if (acquire_leaf(tx, page, true, parent) != Status::Ok)
            throw std::logic_error("unpublished Deneva page already locked");
    }

    // Quiescent initial load only.
    void split_for_load(State& tx, Hold& leaf) {
        Page* page = leaf.page;
        const auto used = page->leaf ? leaf_size(page) : page->keys.size();
        if (page->retired || used < (page->leaf ? leaf_capacity : order)) {
            leaf.release();
            return;
        }
        ++splits;
        if (page == root) {
            split_root(tx, leaf, true);
            leaf.release();
            return;
        }
        std::vector<Page*> affected;
        page->sm = true;
        ++page->version;
        affected.push_back(page);
        Page* right = make_page(true);
        right->sm = true;
        attach(right, page->parent);
        const auto original_next = page->next;
        Entry separator = split_leaf_records(page, right);
        note_write(tx, page);
        note_write(tx, right);
        right->prev = page;
        right->next = original_next;
        page->next = right;
        affected.push_back(right);
        if (right->next) {
            Hold sibling(right->next, true);
            sibling.page->prev = right;
            ++sibling.page->version;
        }
        Page* parent = page->parent;
        leaf.release();
        for (;;) {
            Hold held(parent, true);
            parent->sm = true;
            ++parent->version;
            affected.push_back(parent);
            auto child = std::find(parent->children.begin(), parent->children.end(), page);
            if (child == parent->children.end()) throw std::logic_error("missing split child");
            const auto slot = child - parent->children.begin();
            parent->keys.insert(parent->keys.begin() + slot, separator);
            parent->children.insert(child + 1, right);
            forget_slots(parent);
            attach(right, parent);
            if (parent->keys.size() < order) {
                held.release();
                break;
            }
            if (parent == root) {
                split_root(tx, held, true);
                break;
            }
            Page* new_right = make_page(false);
            new_right->sm = true;
            attach(new_right, parent->parent);
            const auto mid = (parent->keys.size() - 1) / 2;
            separator = parent->keys[mid];
            new_right->keys.assign(parent->keys.begin() + mid + 1, parent->keys.end());
            new_right->children.assign(parent->children.begin() + mid + 1, parent->children.end());
            if (mixed() && !new_right->children.front()->leaf) {
                new_right->stripes=std::make_unique<IntentStripes>();
            }
            if (middle() && new_right->children.front()->leaf)
                protect_new(tx, new_right);
            for (auto* child_page : new_right->children) attach(child_page, new_right);
            parent->keys.resize(mid);
            parent->children.resize(mid + 1);
            affected.push_back(new_right);
            page = parent;
            right = new_right;
            parent = page->parent;
            held.release();
        }
        for (auto* changed : affected) {
            Hold held(changed, true);
            changed->sm = false;
            ++changed->version;
        }
    }

    void split_root(State& tx, Hold& held, bool loading = false) {
        Page* page = held.page;
        const bool was_leaf = page->leaf;
        page->sm = true;
        ++page->version;
        Page* copied = make_page(was_leaf);
        Hold copied_hold(copied, true);
        copied->keys = page->keys;
        copied->clusters = page->clusters;
        copied->has_duplicates=page->has_duplicates;
        copied->children = page->children;
        attach(copied, root);
        copied->sm = true;
        copied->version = page->version.load(std::memory_order_acquire) + 1;
        copied->prev = was_leaf ? nullptr : page->prev;
        copied->next = was_leaf ? nullptr : page->next;
        Page* right = make_page(was_leaf);
        Hold right_hold(right, true);
        attach(right, root);
        right->sm = true;
        Entry separator;
        Page* old_next = copied->next;
        if (was_leaf) {
            if (!loading && isolation == Isolation::Strict2PL && !middle()) {
                // The old root becomes internal. Transfer protection before
                // either new leaf becomes reachable from it.
                protect_new(tx, copied, false);
                protect_new(tx, right, false);
            }
            separator = split_leaf_records(copied, right);
            note_write(tx, copied);
            note_write(tx, right);
            copied->next = right;
            right->prev = copied;
        } else {
            const auto middle = (copied->keys.size() - 1) / 2;
            separator = copied->keys[middle];
            right->keys.assign(copied->keys.begin() + middle + 1, copied->keys.end());
            right->children.assign(copied->children.begin() + middle + 1, copied->children.end());
            if (mixed() && !right->children.front()->leaf) {
                right->stripes=std::make_unique<IntentStripes>();
                copied->stripes=std::make_unique<IntentStripes>();
            }
            copied->keys.resize(middle);
            copied->children.resize(middle + 1);
            if (this->middle() && copied->children.front()->leaf) {
                protect_new(tx, copied);
                protect_new(tx, right);
            }
            for (auto* child : copied->children) attach(child, copied);
            for (auto* child : right->children) attach(child, right);
        }
        right->next = old_next;
        if (right->next) {
            Hold sibling(right->next, true);
            sibling.page->prev = right;
            ++sibling.page->version;
        }
        page->leaf = false;
        page->keys = {separator};
        page->clusters.clear();
        page->children = {copied, right};
        forget_slots(page);
        page->next = page->prev = nullptr;
        page->sm = false;
        ++page->version;
        copied->sm = false;
        ++copied->version;
        right->sm = false;
        ++right->version;
    }

    void delete_page(Hold& first, std::unique_lock<std::shared_mutex>&) {
        Page* page = first.page;
        Page* parent = page->parent;
        Page* previous = page->prev;
        Page* next = page->next;
        page->sm = true;
        page->retired = true;
        ++page->version;
        if (next) {
            Hold right(next, true);
            right.page->prev = previous;
            ++right.page->version;
        }
        first.release();
        if (previous) {
            Hold left(previous, true);
            left.page->next = next;
            ++left.page->version;
        }
        while (parent) {
            Hold held(parent, true);
            parent->sm = true;
            ++parent->version;
            auto found = std::find(parent->children.begin(), parent->children.end(), page);
            if (found == parent->children.end()) throw std::logic_error("missing deleted child");
            const auto slot = std::size_t(found - parent->children.begin());
            parent->children.erase(found);
            forget_slots(parent);
            if (!parent->keys.empty()) parent->keys.erase(parent->keys.begin() + (slot ? slot - 1 : 0));
            if (parent == root && parent->children.empty()) {
                parent->leaf = true;
                parent->keys.clear();
                parent->clusters.clear();
                parent->sm = false;
                break;
            }
            if (!parent->children.empty()) {
                if (parent == root)
                    while (!root->leaf && root->children.size() == 1) {
                        Page* child = root->children.front();
                        Hold child_hold(child, true);
                        root->leaf = child->leaf;
                        root->keys = std::move(child->keys);
                        root->clusters = std::move(child->clusters);
                        root->has_duplicates=child->has_duplicates;
                        root->children = std::move(child->children);
                        for (auto* grandchild : root->children) attach(grandchild, root);
                        if (root->leaf) {
                            root->prev = nullptr;
                            root->next = nullptr;
                        }
                        child->retired = true;
                        child->sm = true;
                        ++child->version;
                        ++root->version;
                    }
                parent->sm = false;
                break;
            }
            parent->retired = true;
            page = parent;
            parent = page->parent;
            held.release();
        }
        ++deletes;
    }

    // The caller owns both the page latch and write permission.
    Status put(State& tx, Page* leaf, Entry entry, std::size_t slot=SIZE_MAX) {
        note_write(tx, leaf);
        if (slot==SIZE_MAX) slot=leaf->cluster_slot(entry.key,std::less<idx_key_t>{});
        auto cluster=leaf->clusters.begin()+slot;
        if (cluster == leaf->clusters.end() || cluster->key != entry.key)
            cluster = leaf->clusters.insert(cluster, Page::Cluster{entry.key, {}});
        auto& rids = cluster->rids;
        auto position = std::lower_bound(rids.begin(), rids.end(), entry.rid,
            [](const Page::RidValue& item, rid_t rid) { return item.rid < rid; });
        if (position != rids.end() && position->rid == entry.rid) {
            return Status::Duplicate;
        }
        RidLock* lock = isolation == Isolation::LatchOnly ? nullptr : allocate_lock(tx.id);
        if (!rids.empty()) leaf->has_duplicates=true;
        rids.insert(position, Page::RidValue{entry.rid, entry.value, lock});
        if (lock) tx.locks.push_back({lock, true});
        ++leaf->version;
        ++records;
        ++inserts;
        tx.undo.push_back(entry);
        return Status::Ok;
    }

    // Temporary intent-word X for structural changes. Never release a
    // transaction lock that predates this split (including Middle parent X).
    struct SplitX {
        Impl& index;
        Page* owned = nullptr;
        explicit SplitX(Impl& i) : index(i) {}
        SplitX(const SplitX&) = delete;
        Status take(State& tx, Page* page, bool parent, bool direct = true) {
            // Structural latches are already held in lock_path / split_insert.
            if (index.isolation == Isolation::LatchOnly) return Status::Ok;
            if (index.mixed() && parent)
                return index.mixed_internal(tx, page, kLeafX);
            if (!parent && !index.middle() && index.isolation == Isolation::Strict2PL)
                return index.acquire_leaf(tx, page, true);
            if (parent && direct && index.middle())
                return index.acquire_leaf(tx, page, true, true);
            for (const auto& h : tx.held_leaves)
                if (h.page == page) return index.acquire_leaf(tx, page, true, parent);
            const auto rc = index.lock_leaf(page, true, parent);
            if (rc == Status::Ok) owned = page;
            return rc;
        }
        ~SplitX() { if (owned) index.unlock_leaf(owned, true); }
    };

    // Stack frames live until the entire propagation is complete. Only
    // nodes on the full suffix and its first non-full parent need X.
    struct SplitPath {
        Page* page;
        SplitPath* child;
        std::uint64_t leaf_version = 0;
    };
    struct LockedParent {
        Hold& latch;
        std::size_t slot;
        LockedParent* above;
    };

    // storage/index_btree.cpp insert_into_parent / split_nl_insert.
    // Every existing page we can modify is already protected here.
    void propagate(State& tx, LockedParent* frame, Entry separator, Page* right) {
        for (;;) {
            Page* parent = frame->latch.page;
            const auto slot = frame->slot;
            attach(right, parent);
            parent->keys.insert(parent->keys.begin() + slot, separator);
            parent->children.insert(parent->children.begin() + slot + 1, right);
            split_slots(parent, slot);
            ++parent->version;
            if (parent->keys.size() < order) return;
            ++internal_splits;
            if (parent == root) {
                split_root(tx, frame->latch);
                return;
            }
            // cut(order)-1 in the backup. Promote this key, not a copy.
            const auto mid = (parent->keys.size() - 1) / 2;
            separator = parent->keys[mid];
            auto* sibling = make_page(false);
            Hold sibling_hold(sibling, true);
            sibling->keys.assign(parent->keys.begin()+mid+1, parent->keys.end());
            sibling->children.assign(parent->children.begin()+mid+1, parent->children.end());
            if (mixed() && !sibling->children.front()->leaf) {
                sibling->stripes=std::make_unique<IntentStripes>();
            }
            attach(sibling, frame->above->latch.page);
            if (middle() && sibling->children.front()->leaf) protect_new(tx, sibling);
            for (auto* child : sibling->children) attach(child, sibling);
            parent->keys.resize(mid);
            parent->children.resize(mid+1);
            right = sibling;
            frame = frame->above;
        }
    }

    // At the top of the split suffix no latch is held. A changed leaf
    // version can only reject a plan, never authorize it. Pages are
    // append-only. The normal under-latch checks below remain mandatory.
    bool latch_split_root(Hold& latch, SplitPath* path) {
        auto* target = path->child;
        while (target->child) target = target->child;
        auto stale = [&] {
            return target->page->version.load(std::memory_order_relaxed) != target->leaf_version;
        };
        auto* p = path->page;
        latch.page = p;
        latch.exclusive = std::unique_lock<std::shared_mutex>(p->latch, std::defer_lock);
        constexpr unsigned probes = 64;
        for (unsigned i=0; i<probes; ++i) {
            if (stale()) return false;
            if (latch.exclusive.try_lock()) return !stale();
            // If another transaction already holds this page, don't
            // keep racing for the physical latch. Use normal scheduling.
            if (p->intent_lock.load(std::memory_order_relaxed)) break;
            std::this_thread::yield();
        }
        if (stale()) return false;
        latch.exclusive.lock();
        return !stale();
    }

    Status lock_path(State& tx, SplitPath* path, LockedParent* above, const Entry& entry) {
        Page* page = path->page;
        const bool internal = path->child != nullptr;
        // Match ordinary inserts: latch top-down, then try the intent
        // word without waiting. Avoid monopolizing X while queued for a latch.
        const bool timing = !above && internal && priced();
        const auto start = timing ? Tick::now() : Tick::time_point{};
        Hold latch;
        if (!above && internal && split_latch != SplitLatch::Blocking)
            tx.stale_split = !latch_split_root(latch, path);
        else latch = Hold(page, true);
        if (timing)
            tx.split_latch_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Tick::now()-start).count();
        if (tx.stale_split) return Status::Conflict;
        // A concurrent split can move the upper fence above our locked
        // suffix and refill this same leaf. Local child slots and occupancy
        // then look valid even though entry now belongs to the right.
        if (!internal && page->version.load(std::memory_order_relaxed) != path->leaf_version)
            return Status::Conflict;
        if (mixed() && !above && pin_ancestors(tx, page) != Status::Ok)
            return Status::Conflict;
        SplitX x(*this);
        if (x.take(tx, page, internal, internal && !path->child->child) != Status::Ok)
            return Status::Conflict;
        if (page->retired || page->sm || page->leaf == internal ||
            (above && parent_of(page) != above->latch.page)) return Status::Conflict;
        if (internal) {
            const auto slot = page->child_slot(entry, less);
            if (slot >= page->children.size() || page->children[slot] != path->child->page)
                return Status::Conflict;
            // A racing insert filled our stopping page after discovery.
            // Do not mutate the leaf without enough ancestors locked.
            if (!above && page != root && page->keys.size() >= order-1)
                return Status::Conflict;
            LockedParent frame{latch, slot, above};
            return lock_path(tx, path->child, &frame, entry);
        }
        if (leaf_size(page) != leaf_capacity) return Status::Conflict;
        const auto rc = put(tx, page, entry);
        if (rc != Status::Ok) return rc;
        Page* right = make_page(true);
        if (isolation == Isolation::Strict2PL && !middle()) protect_new(tx, right, false);
        const Entry separator = split_leaf_records(page, right);
        note_write(tx, right);
        right->prev = page;
        right->next = page->next;
        if (right->next) {
            Hold sibling(right->next, true);
            sibling.page->prev = right;
            ++sibling.page->version;
        }
        propagate(tx, above, separator, right);
        page->next = right;
        ++splits;
        return Status::Ok;
    }

    Status plan_split(State& tx, Page* parent, SplitPath* child, const Entry& entry) {
        SplitPath here{parent, child};
        if (parent != root) {
            Hold probe(parent, false);
            if (parent->retired || parent->sm || parent->leaf) return Status::Conflict;
            if (parent->keys.size() >= order-1) {
                auto* next = parent_of(parent);
                probe.release();
                if (!next) return Status::Conflict;
                return plan_split(tx, next, &here, entry);
            }
        }
        return lock_path(tx, &here, nullptr, entry);
    }

    Status split_insert(State& tx, Hold& probe, Entry entry) {
        Page* leaf = probe.page;
        Page* parent = parent_of(leaf);
        if (!parent) {
            if (leaf != root) return Status::Conflict;
            SplitX root_x(*this);
            if (root_x.take(tx, root, middle()) != Status::Ok) return Status::Conflict;
            const auto rc = put(tx, root, entry);
            if (rc != Status::Ok) return rc;
            ++splits;
            split_root(tx, probe);
            return Status::Ok;
        }
        const auto version = leaf->version.load(std::memory_order_relaxed);
        if (use_full_hint())
            remember_full(leaf, version);
        probe.release();
        return plan_full_leaf(tx, {parent, leaf, version}, entry);
    }

    Status plan_full_leaf(State& tx, const FullLeaf& full, Entry entry) {
        SplitPath bottom{full.leaf, nullptr, full.version};
#ifdef RRL_SPLIT_RACE_TEST
        extern void pause_split_probe(idx_key_t);
        pause_split_probe(entry.key);
#endif
        return plan_split(tx, full.parent, &bottom, entry);
    }

    Status insert(State& tx, Entry entry, bool loading = false) {
        for (;;) {
            const bool timing = !loading && priced();
            const auto start = timing ? Tick::now() : Tick::time_point{};
            FullLeaf full;
            const bool hints = !loading && use_full_hint();
            Hold first = search(entry, true, !loading && heat() && !tx.retry, hints ? &full : nullptr);
            Page* leaf = first.page;
            const auto used = full.leaf ? leaf_capacity : leaf_size(leaf);
            if (used >= leaf_capacity) {
                if (!loading) {
                    tx.stale_split = false;
                    if (timing) {
                        tx.split_search_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Tick::now()-start).count();
                        tx.split_latch_ns = 0;
                    }
                    if (full.leaf)
                        local_totals().full_hint_hits.fetch_add(1, std::memory_order_relaxed);
                    const auto rc = full.leaf ? plan_full_leaf(tx, full, entry) : split_insert(tx, first, entry);
                    if (full.leaf && rc == Status::Ok)
                        local_totals().full_hint_splits.fetch_add(1, std::memory_order_relaxed);
                    if (rc == Status::Conflict) tx.failure = State::Failure::SplitInsert;
                    return rc;
                }
                if (middle() && lock_tx(tx, leaf, true) != Status::Ok) return Status::Conflict;
                split_for_load(tx, first);
                continue;
            }
            if (mixed() && !loading && pin_ancestors(tx, leaf) != Status::Ok) {
                tx.failure = State::Failure::OrdinaryInsert;
                return Status::Conflict;
            }
            std::size_t slot=SIZE_MAX;
            const auto locked = lock_tx(tx, leaf, true,0,0,&entry,&slot);
            if (locked != Status::Ok) {
                if (locked == Status::Conflict) tx.failure = State::Failure::OrdinaryInsert;
                return locked;
            }
            const auto rc = put(tx, leaf, entry,slot);
            if (hints && rc == Status::Ok && used + 1 == leaf_capacity && leaf != root)
                remember_full(leaf, leaf->version.load(std::memory_order_relaxed));
            unlock_tx(tx, leaf, true);
            return rc;
        }
    }

    Status remove_undone(State& tx, const Entry& entry) {
        for (;;) {
            Hold first = search(entry, true);
            Page* leaf = first.page;
            // Packed insertion retains both X lanes and leaf IX, leaf X or parent
            // X covering the leaf. Under X the idle directory is a permutation
            // with no live slots, so shifting logical keys needs no lock move.
            const auto locked = (packed() || mixed()) ? Status::Ok : lock_tx(tx, leaf, true);
            if (locked != Status::Ok) {
                first.release();
                std::this_thread::yield();
                continue;
            }
            note_write(tx, leaf);
            auto cluster = std::lower_bound(leaf->clusters.begin(), leaf->clusters.end(), entry.key,
                [](const Page::Cluster& item, idx_key_t key) { return item.key < key; });
            if (cluster == leaf->clusters.end() || cluster->key != entry.key) {
                unlock_tx(tx, leaf, true);
                return Status::Invalid;
            }
            auto position = std::find_if(cluster->rids.begin(), cluster->rids.end(),
                [&](const Page::RidValue& item) { return item.rid == entry.rid; });
            if (position == cluster->rids.end()) {
                unlock_tx(tx, leaf, true);
                return Status::Invalid;
            }
            std::unique_lock<std::shared_mutex> tree;
            if (leaf != root && leaf_size(leaf) == 1) {
                tree = std::unique_lock<std::shared_mutex>(tree_latch, std::try_to_lock);
                if (!tree.owns_lock()) {
                    unlock_tx(tx, leaf, true);
                    first.release();
                    posc();
                    continue;
                }
            }
            if (position->lock) {
                position->lock->owner.store(0, std::memory_order_release);
                position->lock->readers.store(0, std::memory_order_release);
            }
            cluster->rids.erase(position);
            if (cluster->rids.empty()) {
                if (packed()) leaf->gaps->undo_insert(cluster-leaf->clusters.begin(),leaf->clusters.size());
                leaf->clusters.erase(cluster);
            }
            ++leaf->version;
            --records;
            ++undos;
            if (tree.owns_lock()) delete_page(first, tree);
            unlock_tx(tx, leaf, true);
            return Status::Ok;
        }
    }
};

Index::Transaction::Transaction(std::unique_ptr<State> state) : state_(std::move(state)) {}

Index::Transaction::~Transaction() {
    if (!state_ || !state_->active) return;
    auto& tx = *state_;
    for (auto it = tx.undo.rbegin(); it != tx.undo.rend(); ++it) {
        if (tx.index->remove_undone(tx, *it) != Status::Ok) std::terminate();
    }
    tx.undo.clear();
    tx.index->release_locks(tx);
    tx.index->release_held_leaves(tx);
    tx.writes.clear();
    tx.active = false;
}
txnid_t Index::Transaction::id() const { return state_->id; }
bool Index::Transaction::active() const { return state_->active; }

Index::Index(std::size_t order, Isolation isolation, WaitPolicy policy,
             std::chrono::milliseconds wait_timeout, Granularity granularity, unsigned workers,
             std::size_t leaf_capacity, SplitLatch split_latch, LockGauge gauge)
    : impl_(new Impl(order, isolation, policy, granularity, wait_timeout, leaf_capacity)) {
    if (impl_->adaptive() && (!workers || workers>65535 || policy!=WaitPolicy::NoWait))
        throw std::invalid_argument("Adaptive requires 1..65535 workers and no-wait");
    if (!impl_->mixed() && split_latch != SplitLatch::Blocking)
        throw std::invalid_argument("Split latch recheck requires Mixed");
    impl_->gauge = gauge;
    impl_->split_latch = split_latch;
    impl_->workers=workers;
}
Index::~Index() = default;

void Index::observe_failure(std::uint64_t ns, const Transaction* failed) {
    if (!impl_->packed() && !impl_->priced()) return;
    if (failed && impl_->priced()) {
        using Failure = Transaction::State::Failure;
        if (failed->state_->index != impl_.get()) return;
        const auto kind = failed->state_->failure;
        auto& totals = impl_->local_totals();
        if (kind == Failure::OrdinaryInsert) {
            totals.ordinary_failures.fetch_add(1, std::memory_order_relaxed);
            totals.ordinary_failure_ns.fetch_add(ns, std::memory_order_relaxed);
        } else if (kind == Failure::SplitInsert) {
            if (failed->state_->stale_split) totals.stale_splits.fetch_add(1, std::memory_order_relaxed);
            totals.split_failures.fetch_add(1, std::memory_order_relaxed);
            totals.split_failure_ns.fetch_add(ns, std::memory_order_relaxed);
            totals.split_search_ns.fetch_add(failed->state_->split_search_ns, std::memory_order_relaxed);
            totals.split_latch_ns.fetch_add(failed->state_->split_latch_ns, std::memory_order_relaxed);
        }
        if (impl_->marginal() && kind != Failure::OrdinaryInsert) return;
    }
    if (ThreeLevelCost::sample()) ThreeLevelCost::observe(impl_->failure_ns, ns);
}

std::unique_ptr<Index::Transaction> Index::begin(txnid_t age, bool retry) {
    auto state = std::make_unique<Transaction::State>();
    state->index = impl_.get();
    state->retry = retry && impl_->marginal();
    // One path plus both range boundaries typically exceeds the inline pair.
    if (impl_->mixed()) state->held_leaves.spill.reserve(20);
    state->id = age ? age : impl_->next_txn.fetch_add(1);
    return std::unique_ptr<Transaction>(new Transaction(std::move(state)));
}

Status Index::commit(Transaction& transaction) {
    if (!impl_->valid(transaction)) return Status::Invalid;
    auto& tx = *transaction.state_;
    if (impl_->wounded_tx(tx)) {
        for (auto it = tx.undo.rbegin(); it != tx.undo.rend(); ++it)
            if (impl_->remove_undone(tx, *it) != Status::Ok)
                throw std::logic_error("wound rollback failed");
        tx.undo.clear();
        impl_->release_locks(tx);
        impl_->release_held_leaves(tx);
        tx.reads.clear();
        tx.writes.clear();
        tx.active = false;
        ++impl_->wound_aborts;
        return Status::Conflict;
    }
    bool valid = true;
    if (impl_->isolation == Isolation::Strict)
        for (const auto& read : tx.reads)
            if (read.page->commit_version.load(std::memory_order_acquire) != read.version &&
                !impl_->written(tx, read.page)) {
                valid = false;
                break;
            }
    if (!valid) {
        for (auto it = tx.undo.rbegin(); it != tx.undo.rend(); ++it)
            if (impl_->remove_undone(tx, *it) != Status::Ok)
                throw std::logic_error("validation rollback failed");
        tx.undo.clear();
        impl_->release_locks(tx);
        impl_->release_held_leaves(tx);
        tx.reads.clear();
        tx.writes.clear();
        tx.active = false;
        ++impl_->validation_aborts;
        return Status::Conflict;
    }
    if (impl_->isolation == Isolation::Strict)
        for (auto* page : tx.writes) page->commit_version.fetch_add(1, std::memory_order_release);
    tx.undo.clear();
    impl_->release_locks(tx);
    impl_->release_held_leaves(tx);
    tx.reads.clear();
    tx.writes.clear();
    tx.active = false;
    return Status::Ok;
}

Status Index::abort(Transaction& transaction) {
    if (!impl_->valid(transaction)) return Status::Invalid;
    auto& tx = *transaction.state_;
    for (auto it = tx.undo.rbegin(); it != tx.undo.rend(); ++it) {
        const auto status = impl_->remove_undone(tx, *it);
        if (status != Status::Ok) throw std::logic_error("logical undo failed");
    }
    tx.undo.clear();
    impl_->release_locks(tx);
    impl_->release_held_leaves(tx);
    tx.reads.clear();
    tx.writes.clear();
    tx.active = false;
    return Status::Ok;
}

Status Index::insert(Transaction& tx, Entry entry) {
    ScopeNs insert_timer(impl_->local_totals().insert_ns);
    return impl_->valid(tx) ? impl_->insert(*tx.state_, entry) : Status::Invalid;
}

Status Index::open(Transaction& transaction, idx_key_t start, Start kind, idx_key_t end, Stop stop,
                   Cursor& cursor, Entry& result) {
    if (!impl_->valid(transaction)) return Status::Invalid;
    cursor = {};
    cursor.txn = transaction.id();
    cursor.stop_key = end;
    cursor.stop = stop;
    Entry probe{start, kind == Start::Greater ? std::numeric_limits<rid_t>::max() : 0, 0};
    if (impl_->mixed()) {
        constexpr auto max = std::numeric_limits<idx_key_t>::max();
        if ((kind == Start::Greater && start == max) || (stop == Stop::Less && !end))
            return Status::NotFound;
        const auto lo = start + (kind == Start::Greater);
        const auto hi = end - (stop == Stop::Less);
        if (lo > hi) return Status::NotFound;
        const auto rc = impl_->lock_range(*transaction.state_, lo, hi);
        if (rc != Status::Ok) return rc;
    }
    const auto status = impl_->fetch(*transaction.state_, probe, kind == Start::Greater, result, &cursor);
    if (status == Status::Ok && ((kind == Start::Equal && result.key != start) ||
                                 stopped(result.key, end, stop))) {
        cursor.done = true;
        return Status::NotFound;
    }
    return status;
}

Status Index::next(Transaction& transaction, Cursor& cursor, Entry& result) {
    if (!impl_->valid(transaction) || cursor.txn != transaction.id() || !cursor.positioned)
        return Status::Invalid;
    if (cursor.done) return Status::NotFound;
    auto& tx = *transaction.state_;
    Page* page = impl_->page_by_id(cursor.page);
    if (page) {
        Hold first(page, false);
        if (!page->retired && !page->sm &&
            page->version.load(std::memory_order_acquire) == cursor.version &&
            cursor.slot < page->clusters.size() &&
            cursor.rid_slot < page->clusters[cursor.slot].rids.size() &&
            same_pair(impl_->leaf_at(page, cursor.slot, cursor.rid_slot), cursor.current)) {
            const auto& cluster = page->clusters[cursor.slot];
            auto deliver = [&](Page* target, std::size_t slot, std::size_t rid_slot) -> Status {
                // The first key on a new leaf may already be outside the
                // predicate. Its preceding gap can still intersect the scan.
                const bool protect_boundary = target != page && impl_->isolation == Isolation::Strict2PL;
                if (protect_boundary) {
                    const auto rc = impl_->lock_tx(tx, target, false);
                    if (rc != Status::Ok) return rc;
                }
                const auto entry = impl_->leaf_at(target, slot, rid_slot);
                if (cursor.stop == Stop::Equal && entry.key != cursor.current.key) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                if (stopped(entry.key, cursor.stop_key, cursor.stop)) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                const auto locked = protect_boundary ? Status::Ok : impl_->lock_tx(tx, target, false);
                if (locked != Status::Ok) return locked;
                RidLock* rid_lock = target->clusters[slot].rids[rid_slot].lock;
                const auto row_locked = impl_->lock_row_if_double(tx, rid_lock);
                if (row_locked != Status::Ok) {
                    impl_->unlock_tx(tx, target, false);
                    return row_locked;
                }
                if (const auto owner = impl_->lock_owner(rid_lock); owner && owner != tx.id) {
                    impl_->unlock_tx(tx, target, false);
                    return Status::Conflict;
                }
                impl_->note_read(tx, target);
                const auto version = target->version.load(std::memory_order_acquire);
                impl_->unlock_tx(tx, target, false);
                result = entry;
                cursor.current = entry;
                cursor.page = target->id;
                cursor.version = version;
                cursor.slot = slot;
                cursor.rid_slot = rid_slot;
                return Status::Ok;
            };
            if (cursor.rid_slot + 1 < cluster.rids.size())
                return deliver(page, cursor.slot, cursor.rid_slot + 1);
            if (cursor.slot + 1 < page->clusters.size())
                return deliver(page, cursor.slot + 1, 0);
            if (page->next) {
                Hold second(page->next, false);
                Page* next = second.page;
                if (!next->retired && !next->sm && !next->clusters.empty())
                    return deliver(next, 0, 0);
            }
        }
    }
    const auto status = impl_->fetch(tx, cursor.current, true, result, &cursor);
    if (status != Status::Ok) return status;
    if (cursor.stop == Stop::Equal && result.key != cursor.current.key) {
        cursor.done = true;
        return Status::NotFound;
    }
    if (stopped(result.key, cursor.stop_key, cursor.stop)) {
        cursor.done = true;
        return Status::NotFound;
    }
    return Status::Ok;
}

Status Index::scan(Transaction& transaction, idx_key_t start, idx_key_t end, std::vector<Entry>& rows) {
    ScopeNs scan_timer(impl_->local_totals().scan_ns);
    Impl::RowStats stats{*impl_};
    rows.clear();
    if (!impl_->valid(transaction)) return Status::Invalid;
    if (start >= end) return Status::Ok;
    if (impl_->mixed()) {
        const auto rc = impl_->lock_range(*transaction.state_, start, end-1, &rows);
        if (rc != Status::Ok) rows.clear();
        return rc;
    }
    auto& tx = *transaction.state_;
    for (unsigned attempt = 0; attempt < 128; ++attempt) {
        rows.clear();
        // A forward pass visits each RID once. A restart must include locks
        // acquired by the previous pass in its duplicate check.
        const auto prior_count = tx.locks.size();
        Hold hold = impl_->search(Entry{start, 0, 0}, false);
        if (hold.page->sm || hold.page->retired) {
            hold.release();
            impl_->posc();
            continue;
        }
        Page* page = hold.page;
        const auto cluster_index = page->cluster_slot(start, std::less<idx_key_t>{});
        auto cluster = page->clusters.begin() + cluster_index;
        std::size_t key_slot = std::size_t(cluster - page->clusters.begin());
        std::size_t rid_slot = 0;
        bool restart = false;
        for (;;) {
            if (page->retired || page->sm) {
                hold.release();
                return Status::Conflict;
            }
            const auto locked = impl_->lock_tx(tx, page, false,end,key_slot);
            if (locked != Status::Ok) {
                hold.release();
                return locked;
            }
            impl_->note_read(tx, page);
            for (std::size_t ks = key_slot; ks < page->clusters.size(); ++ks) {
                const auto& item = page->clusters[ks];
                const std::size_t begin = ks == key_slot ? rid_slot : 0;
                for (std::size_t r = begin; r < item.rids.size(); ++r) {
                    if (item.key >= end) {
                        impl_->unlock_tx(tx, page, false);
                        return Status::Ok;
                    }
                    RidLock* rid_lock = item.rids[r].lock;
                    const auto row_locked = impl_->granularity == Granularity::Double
                        ? impl_->lock_row(tx, rid_lock, false, stats, prior_count) : Status::Ok;
                    if (row_locked != Status::Ok) {
                        impl_->unlock_tx(tx, page, false);
                        hold.release();
                        return row_locked;
                    }
                    if (const auto owner = impl_->lock_owner(rid_lock); owner && owner != tx.id) {
                        if (impl_->isolation == Isolation::ReadCommitted) continue;
                        impl_->unlock_tx(tx, page, false);
                        hold.release();
                        const auto waited = impl_->wait_lock(tx, rid_lock);
                        if (waited != Status::Ok) return Status::Conflict;
                        restart = true;
                        break;
                    }
                    rows.push_back({item.key, item.rids[r].rid, item.rids[r].value});
                }
                if (restart) break;
            }
            if (restart) break;
            Page* next = page->next;
            impl_->unlock_tx(tx, page, false);
            hold.release();
            if (!next) return Status::Ok;
            hold = Hold(next, false);
            page = next;
            key_slot = 0;
            rid_slot = 0;
        }
    }
    return Status::Conflict;
}

void Index::load(const std::vector<Entry>& entries) {
    auto tx = begin();
    tx->state_->loading=true;
    for (const auto& entry : entries)
        if (impl_->insert(*tx->state_, entry, true) != Status::Ok) throw std::invalid_argument("initial load failed");
    if (commit(*tx) != Status::Ok) throw std::invalid_argument("initial load commit failed");
}

std::vector<Entry> Index::inspect() const {
    std::shared_lock<std::shared_mutex> tree(impl_->tree_latch, std::defer_lock);
    { const auto wb=std::chrono::steady_clock::now(); tree.lock();
      impl_->tree_latch_wait_ns.fetch_add(static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-wb).count()),std::memory_order_relaxed); }
    auto* page = impl_->root;
    while (!page->leaf) page = page->children.front();
    std::vector<Entry> rows;
    for (; page; page = page->next) {
        auto entries = impl_->leaf_entries(page);
        rows.insert(rows.end(), entries.begin(), entries.end());
    }
    return rows;
}

bool Index::validate() const {
    std::shared_lock<std::shared_mutex> tree(impl_->tree_latch, std::defer_lock);
    { const auto wb=std::chrono::steady_clock::now(); tree.lock();
      impl_->tree_latch_wait_ns.fetch_add(static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-wb).count()),std::memory_order_relaxed); }
    std::size_t count = 0, leaf_depth = 0;
    Page* previous = nullptr;
    bool have_leaf = false;
    bool locks_released = true;
    {
        const auto n = impl_->pages.count.load();
        for (std::uint64_t id=1; id<=n; ++id) {
            auto* page = impl_->pages.get(id);
            if (!page) return false;
            if (page->gaps) {
                if (!page->gaps->clear()) return false;
                bool seen[PackedGaps::capacity]{};
                for (auto slot : page->gaps->slots) {
                    if (slot>=PackedGaps::capacity || seen[slot]) return false;
                    seen[slot]=true;
                }
            }
            if (page->stripes && page->stripes->conflicts(true)) return false;
            if (page->intent_lock.load(std::memory_order_acquire) != 0) {
                std::fprintf(stderr, "validate: page %llu intent_lock=%llu\n",
                             (unsigned long long)page->id,
                             (unsigned long long)page->intent_lock.load(std::memory_order_acquire));
                locks_released = false;
            }
        }
    }
    if (!locks_released) return false;
    const auto used = std::min(impl_->lock_next.load(std::memory_order_acquire), kLockArena);
    for (std::size_t n = 0; n < used; ++n)
        if (impl_->lock_arena[n].owner.load(std::memory_order_acquire) != 0 ||
            impl_->lock_arena[n].readers.load(std::memory_order_acquire) != 0) {
            std::fprintf(stderr, "validate: rid lock %zu owner=%llu readers=%lu\n", n,
                         (unsigned long long)impl_->lock_arena[n].owner.load(std::memory_order_acquire),
                         (unsigned long)impl_->lock_arena[n].readers.load(std::memory_order_acquire));
            return false;
        }
    auto fail = [](Page* page, const char* why) {
        std::fprintf(stderr, "validate: page %llu leaf=%d why=%s\n",
                     (unsigned long long)(page ? page->id : 0), page ? page->leaf : 0, why);
        return false;
    };
    auto visit = [&](auto&& self, Page* page, Page* parent, std::size_t depth, std::optional<Entry> low,
                     std::optional<Entry> high) -> bool {
        if (page->parent != parent) return fail(page, "parent");
        if (page->retired) return fail(page, "retired");
        if (page->sm) return fail(page, "sm");
        if (page->leaf ? impl_->leaf_size(page) > impl_->leaf_capacity : page->keys.size() >= impl_->order)
            return fail(page, "overflow");
        if (page->leaf) {
            if (!page->keys.empty()) return fail(page, "leaf keys");
            if (!page->has_duplicates)
                for (const auto& cluster:page->clusters)
                    if (cluster.rids.size()!=1) return fail(page,"incorrect unique count");
            if (page != impl_->root && page->clusters.empty()) return fail(page, "empty leaf");
            if (have_leaf && depth != leaf_depth) return fail(page, "leaf depth");
            have_leaf = true;
            leaf_depth = depth;
            if (page->prev != previous) return fail(page, "prev");
            if (previous && previous->next != page) return fail(page, "next");
            auto entries = impl_->leaf_entries(page);
            if (!std::is_sorted(entries.begin(), entries.end(), less)) return fail(page, "leaf sorted");
            for (const auto& cluster : page->clusters) {
                if (cluster.rids.empty()) return fail(page, "empty cluster");
                if (!std::is_sorted(cluster.rids.begin(), cluster.rids.end(),
                                    [](const Page::RidValue& a, const Page::RidValue& b) { return a.rid < b.rid; }))
                    return fail(page, "rid sorted");
            }
            for (const auto& entry : entries) {
                if ((low && less(entry, *low)) || (high && !less(entry, *high)))
                    return fail(page, "bounds");
                ++count;
            }
            previous = page;
            return true;
        }
        if (!page->clusters.empty()) return fail(page, "internal clusters");
        if (!std::is_sorted(page->keys.begin(), page->keys.end(), less)) return fail(page, "internal sorted");
        if (page->children.size() != page->keys.size() + 1) return fail(page, "children");
        for (std::size_t n = 0; n < page->children.size(); ++n)
            if (!self(self, page->children[n], page, depth + 1,
                      n ? std::optional<Entry>(page->keys[n - 1]) : low,
                      n < page->keys.size() ? std::optional<Entry>(page->keys[n]) : high))
                return false;
        return true;
    };
    if (!visit(visit, impl_->root, nullptr, 0, {}, {})) return false;
    if (count != impl_->records) {
        std::fprintf(stderr, "validate: count=%zu records=%zu\n", count, impl_->records.load());
        return false;
    }
    if (previous && previous->next) {
        std::fprintf(stderr, "validate: tail %llu has next %llu\n",
                     (unsigned long long)previous->id, (unsigned long long)previous->next->id);
        return false;
    }
    return true;
}

std::size_t Index::size() const { return impl_->records; }

std::size_t Index::height() const {
    std::shared_lock<std::shared_mutex> tree(impl_->tree_latch, std::defer_lock);
    { const auto wb=std::chrono::steady_clock::now(); tree.lock();
      impl_->tree_latch_wait_ns.fetch_add(static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-wb).count()),std::memory_order_relaxed); }
    std::size_t height = 1;
    auto* page = impl_->root;
    while (!page->leaf) {
        ++height;
        page = page->children.front();
    }
    return height;
}

Metrics Index::metrics() const {
    Metrics m;
    if (impl_->priced()) m.page_lock_ns=impl_->page_lock_ns.load(std::memory_order_relaxed);
    if (impl_->packed() || impl_->priced()) {
        m.failure_ns=impl_->failure_ns.load(std::memory_order_relaxed);
        m.word_ns=impl_->word_ns.load(std::memory_order_relaxed);
    }
    m.directory_wait_ns = 0; // no directory mutex
    if (impl_->packed()) for (unsigned i=0;i<128;++i) {
        const auto& c=impl_->gap_stats[i];
        m.gap_reads+=c.reads.load(std::memory_order_relaxed);
        m.gap_writes+=c.writes.load(std::memory_order_relaxed);
        m.gap_write_words+=c.write_words.load(std::memory_order_relaxed);
        m.gap_words+=c.words.load(std::memory_order_relaxed);
        m.leaf_is+=c.is.load(std::memory_order_relaxed);
        m.leaf_ix+=c.ix.load(std::memory_order_relaxed);
    }
    // Modular addition permits releases on a different worker. A genuine
    // underflow must remain visible to quiescent leak checks.
    std::uint64_t live = 0;
    for (const auto& c:impl_->totals) {
        live += c.live_delta.load(std::memory_order_relaxed);
        m.ordinary_failures += c.ordinary_failures.load(std::memory_order_relaxed);
        m.ordinary_failure_ns += c.ordinary_failure_ns.load(std::memory_order_relaxed);
        m.split_failures += c.split_failures.load(std::memory_order_relaxed);
        m.split_search_ns += c.split_search_ns.load(std::memory_order_relaxed);
        m.stale_splits += c.stale_splits.load(std::memory_order_relaxed);
        m.full_hint_hits += c.full_hint_hits.load(std::memory_order_relaxed);
        m.full_hint_splits += c.full_hint_splits.load(std::memory_order_relaxed);
        m.detached_waits += c.detached_waits.load(std::memory_order_relaxed);
        m.detached_restarts += c.detached_restarts.load(std::memory_order_relaxed);
        m.split_latch_ns += c.split_latch_ns.load(std::memory_order_relaxed);
        m.split_failure_ns += c.split_failure_ns.load(std::memory_order_relaxed);
        m.partial_parent_s+=c.partial_parent_s.load(std::memory_order_relaxed);
        m.mixed_covers+=c.mixed_covers.load(std::memory_order_relaxed);
        m.adaptive_is+=c.is.load(std::memory_order_relaxed);
        m.adaptive_ix+=c.ix.load(std::memory_order_relaxed);
        m.leaf_s_acquires+=c.s_acquires.load(std::memory_order_relaxed);
        m.leaf_x_acquires+=c.x_acquires.load(std::memory_order_relaxed);
        m.leaf_conflicts+=c.leaf_conflicts.load(std::memory_order_relaxed);
        m.parent_s_acquires+=c.parent_s.load(std::memory_order_relaxed);
        m.parent_x_acquires+=c.parent_x.load(std::memory_order_relaxed);
        m.scan_ns+=c.scan_ns.load(std::memory_order_relaxed);
        m.insert_ns+=c.insert_ns.load(std::memory_order_relaxed);
        m.lock_ns+=c.lock_ns.load(std::memory_order_relaxed);
        m.release_ns+=c.release_ns.load(std::memory_order_relaxed);
    }
    m.adaptive_fallbacks=impl_->adaptive_fallbacks.load();
    m.tree_latch_wait_ns = impl_->tree_latch_wait_ns.load(std::memory_order_relaxed);
    m.key_acquires = impl_->key_acquires.load(std::memory_order_relaxed);
    m.key_conflicts = impl_->key_conflicts.load(std::memory_order_relaxed);
    m.row_s_acquires = impl_->row_s_acquires.load(std::memory_order_relaxed);
    m.row_x_acquires = impl_->row_x_acquires.load(std::memory_order_relaxed);
    m.row_conflicts = impl_->row_conflicts.load(std::memory_order_relaxed);
    m.key_waits = impl_->key_waits.load(std::memory_order_relaxed);
    m.wounds = impl_->wounds.load(std::memory_order_relaxed);
    m.wound_aborts = impl_->wound_aborts.load(std::memory_order_relaxed);
    m.validation_aborts = impl_->validation_aborts.load(std::memory_order_relaxed);
    m.internal_splits = impl_->internal_splits.load(std::memory_order_relaxed);
    m.splits = impl_->splits.load(std::memory_order_relaxed);
    m.physical_inserts = impl_->inserts.load(std::memory_order_relaxed);
    m.physical_deletes = impl_->deletes.load(std::memory_order_relaxed);
    m.undo_actions = impl_->undos.load(std::memory_order_relaxed);
    m.peak_tracked = impl_->gauge == LockGauge::Exact;
    m.live_leaf_locks = m.peak_tracked ? impl_->held_locks.load(std::memory_order_relaxed) :
                        static_cast<std::size_t>(live);
    m.peak_leaf_locks = impl_->peak_locks.load(std::memory_order_relaxed);
    m.pages = impl_->pages.count.load(std::memory_order_relaxed);
    return m;
}

bool Index::wounded(const Transaction& transaction) const {
    return impl_->valid(transaction) && impl_->wounded_tx(*transaction.state_);
}

} // namespace rrl::leaf
