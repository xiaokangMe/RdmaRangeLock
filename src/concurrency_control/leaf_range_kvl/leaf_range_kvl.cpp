#include "storage/index/clustered_page.h"
#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"
#include "common/scope_timer.h"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <limits>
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
struct LeafLockState {
    std::atomic<std::uint64_t> commit_version{0};
    std::atomic<std::uint64_t> intent_lock{0};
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
    struct HeldLeaf {
        Page* page;
        bool exclusive;
    };
    std::vector<HeldLeaf> held_leaves; // Strict2PL: S/X held until commit
};

struct Index::Impl {
    std::size_t order;
    Isolation isolation;
    WaitPolicy policy;
    Granularity granularity;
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
    std::atomic<std::uint64_t> scan_ns{0};
    std::atomic<std::uint64_t> insert_ns{0};
    std::atomic<std::uint64_t> lock_ns{0};
    std::atomic<std::uint64_t> release_ns{0};
    std::atomic<std::uint64_t> tree_latch_wait_ns{0};
    Page* root;
    std::shared_mutex tree_latch;
    std::atomic<txnid_t> next_txn{1};
    std::atomic<std::size_t> records{0};
    std::atomic<std::uint64_t> parent_s{0}, parent_x{0};
    std::atomic<std::uint64_t> s_acquires{0}, x_acquires{0}, leaf_conflicts{0};
    std::atomic<std::uint64_t> key_acquires{0}, key_conflicts{0}, key_waits{0}, wounds{0};
    std::atomic<std::uint64_t> row_s_acquires{0}, row_x_acquires{0}, row_conflicts{0};
    std::atomic<std::uint64_t> wound_aborts{0}, validation_aborts{0};
    std::atomic<std::uint64_t> internal_splits{0};
    std::atomic<std::uint64_t> splits{0}, inserts{0}, deletes{0}, undos{0};
    std::atomic<std::uint64_t> held_locks{0}, peak_locks{0};
    std::unique_ptr<RidLock[]> lock_arena;
    std::atomic<std::size_t> lock_next{0};

    using State = Transaction::State;

    explicit Impl(std::size_t o, Isolation iso, WaitPolicy p, Granularity g,
                  std::chrono::milliseconds t)
        : order(o), isolation(iso), policy(p), granularity(g), wait_timeout(t),
          lock_arena(new RidLock[kLockArena]) {
        if (o < 4) throw std::invalid_argument("leaf-range KVL order >= 4 required");
        if (middle() && iso != Isolation::Strict2PL)
            throw std::invalid_argument("Deneva Middle requires strict 2PL");
        root = make_page(true);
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
        page->keys.reserve(order);
        page->children.reserve(order + 1);
        return pages.publish(std::move(page));
    }

    Page* page_by_id(std::uint64_t id) const { return pages.get(id); }

    std::size_t leaf_size(const Page* page) const {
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
        return left->split_records_into(*right, leaf_size(left));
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
        return granularity == Granularity::Middle;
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
        ScopeNs lock_timer(lock_ns);
        if (write) {
            std::uint64_t expected = 0;
            if (!page->intent_lock.compare_exchange_strong(expected, kLeafX)) {
                ++leaf_conflicts;
                return Status::Conflict;
            }
            ++(parent ? parent_x : x_acquires);
        } else {
            // Atomic S add only while no X bit is present. fetch_add followed
            // by a check races with an X release store(0) and can lose the S
            // count, which later underflows on release.
            std::uint64_t current = page->intent_lock.load(std::memory_order_acquire);
            for (;;) {
                if (current & 0xFFFFull) {
                    ++leaf_conflicts;
                    return Status::Conflict;
                }
                if (page->intent_lock.compare_exchange_weak(
                        current, current + kLeafS, std::memory_order_acq_rel,
                        std::memory_order_acquire))
                    break;
            }
            ++(parent ? parent_s : s_acquires);
        }
        const auto live = ++held_locks;
        auto peak = peak_locks.load(std::memory_order_relaxed);
        while (live > peak && !peak_locks.compare_exchange_weak(peak, live)) {}
        return Status::Ok;
    }

    void unlock_leaf(Page* page, bool write) {
        if (write) page->intent_lock.store(0, std::memory_order_release);
        else page->intent_lock.fetch_sub(kLeafS, std::memory_order_acq_rel);
        held_locks.fetch_sub(1, std::memory_order_relaxed);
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
        ScopeNs release_timer(release_ns);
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
            if (held.exclusive || !write) return Status::Ok;
            // Upgrade without opening a window in which another writer can enter.
            std::uint64_t expected = kLeafS;
            if (page->intent_lock.compare_exchange_strong(expected, kLeafX)) {
                held.exclusive = true;
                ++(parent ? parent_x : x_acquires);
                return Status::Ok;
            }
            ++leaf_conflicts;
            return Status::Conflict;
        }
        const auto status = lock_leaf(page, write, parent);
        if (status == Status::Ok) tx.held_leaves.push_back({page, write});
        return status;
    }

    void release_held_leaves(State& tx) {
        ScopeNs release_timer(release_ns);
        for (auto& held : tx.held_leaves) unlock_leaf(held.page, held.exclusive);
        tx.held_leaves.clear();
    }

    Status lock_tx(State& tx, Page* page, bool write) {
        if (granularity == Granularity::Middle) {
            Page* parent = parent_of(page);
            if (!parent) return acquire_leaf(tx, page, write); // root is still a leaf
            const auto rc = acquire_leaf(tx, parent, write, true);
            if (rc != Status::Ok) return rc;
            // A split might have finished between reading the pointer and CAS.
            // Once this parent is locked, a new split needs its conflicting X.
            if (parent_of(page) != parent) {
                ++leaf_conflicts;
                return Status::Conflict;
            }
            return Status::Ok;
        }
        if (isolation == Isolation::Strict2PL) return acquire_leaf(tx, page, write);
        return lock_leaf(page, write);
    }

    void unlock_tx(State&, Page* page, bool write) {
        if (isolation != Isolation::Strict2PL) unlock_leaf(page, write);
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
            if (ns) index.lock_ns.fetch_add(ns, std::memory_order_relaxed);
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
        if (isolation == Isolation::Strict2PL) return;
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

    // Figure 5-style latch coupling on page latches. Range locks are brief
    // S/X critical sections acquired separately under the target leaf latch.
    Hold search(const Entry& probe, bool write) {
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
                Hold next(page->children[slot], write && page->children[slot]->leaf);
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
        if (page->retired || used < (page->leaf ? order - 1 : order)) {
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
            if (granularity == Granularity::Middle && new_right->children.front()->leaf)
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
            copied->keys.resize(middle);
            copied->children.resize(middle + 1);
            if (granularity == Granularity::Middle && copied->children.front()->leaf) {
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
    Status put(State& tx, Page* leaf, Entry entry) {
        note_write(tx, leaf);
        auto cluster = std::lower_bound(leaf->clusters.begin(), leaf->clusters.end(), entry.key,
            [](const Page::Cluster& item, idx_key_t key) { return item.key < key; });
        if (cluster == leaf->clusters.end() || cluster->key != entry.key)
            cluster = leaf->clusters.insert(cluster, Page::Cluster{entry.key, {}});
        auto& rids = cluster->rids;
        auto position = std::lower_bound(rids.begin(), rids.end(), entry.rid,
            [](const Page::RidValue& item, rid_t rid) { return item.rid < rid; });
        if (position != rids.end() && position->rid == entry.rid) {
            return Status::Duplicate;
        }
        RidLock* lock = allocate_lock(tx.id);
        rids.insert(position, Page::RidValue{entry.rid, entry.value, lock});
        tx.locks.push_back({lock, true});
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
            attach(sibling, frame->above->latch.page);
            if (middle() && sibling->children.front()->leaf) protect_new(tx, sibling);
            for (auto* child : sibling->children) attach(child, sibling);
            parent->keys.resize(mid);
            parent->children.resize(mid+1);
            right = sibling;
            frame = frame->above;
        }
    }

    Status lock_path(State& tx, SplitPath* path, LockedParent* above, const Entry& entry) {
        Page* page = path->page;
        const bool internal = path->child != nullptr;
        // Match ordinary inserts: latch top-down, then try the intent
        // word without waiting. Avoid monopolizing X while queued for a latch.
        Hold latch(page, true);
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
        if (leaf_size(page) != order-1) return Status::Conflict;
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
        probe.release();
        SplitPath bottom{leaf, nullptr};
        return plan_split(tx, parent, &bottom, entry);
    }

    Status insert(State& tx, Entry entry, bool loading = false) {
        for (;;) {
            Hold first = search(entry, true);
            Page* leaf = first.page;
            if (leaf_size(leaf) >= order - 1) {
                if (!loading) return split_insert(tx, first, entry);
                if (middle() && lock_tx(tx, leaf, true) != Status::Ok) return Status::Conflict;
                split_for_load(tx, first);
                continue;
            }
            const auto locked = lock_tx(tx, leaf, true);
            if (locked != Status::Ok) return locked;
            const auto rc = put(tx, leaf, entry);
            unlock_tx(tx, leaf, true);
            return rc;
        }
    }

    Status remove_undone(State& tx, const Entry& entry) {
        for (;;) {
            Hold first = search(entry, true);
            Page* leaf = first.page;
            const auto locked = lock_tx(tx, leaf, true);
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
            if (cluster->rids.empty()) leaf->clusters.erase(cluster);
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
             std::chrono::milliseconds wait_timeout, Granularity granularity)
    : impl_(new Impl(order, isolation, policy, granularity, wait_timeout)) {}
Index::~Index() = default;

std::unique_ptr<Index::Transaction> Index::begin(txnid_t age) {
    auto state = std::make_unique<Transaction::State>();
    state->index = impl_.get();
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
    ScopeNs insert_timer(impl_->insert_ns);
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
                const auto entry = impl_->leaf_at(target, slot, rid_slot);
                if (cursor.stop == Stop::Equal && entry.key != cursor.current.key) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                if (stopped(entry.key, cursor.stop_key, cursor.stop)) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                const auto locked = impl_->lock_tx(tx, target, false);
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
    ScopeNs scan_timer(impl_->scan_ns);
    Impl::RowStats stats{*impl_};
    rows.clear();
    if (start >= end) return Status::Ok;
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
            const auto locked = impl_->lock_tx(tx, page, false);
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
        if ((page->leaf ? impl_->leaf_size(page) : page->keys.size()) >= impl_->order)
            return fail(page, "overflow");
        if (page->leaf) {
            if (!page->keys.empty()) return fail(page, "leaf keys");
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
    m.directory_wait_ns = 0; // no directory mutex
    m.scan_ns = impl_->scan_ns.load(std::memory_order_relaxed);
    m.insert_ns = impl_->insert_ns.load(std::memory_order_relaxed);
    m.lock_ns = impl_->lock_ns.load(std::memory_order_relaxed);
    m.release_ns = impl_->release_ns.load(std::memory_order_relaxed);
    m.tree_latch_wait_ns = impl_->tree_latch_wait_ns.load(std::memory_order_relaxed);
    m.parent_s_acquires = impl_->parent_s.load(std::memory_order_relaxed);
    m.parent_x_acquires = impl_->parent_x.load(std::memory_order_relaxed);
    m.leaf_s_acquires = impl_->s_acquires.load(std::memory_order_relaxed);
    m.leaf_x_acquires = impl_->x_acquires.load(std::memory_order_relaxed);
    m.leaf_conflicts = impl_->leaf_conflicts.load(std::memory_order_relaxed);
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
    m.live_leaf_locks = impl_->held_locks.load(std::memory_order_relaxed);
    m.peak_leaf_locks = impl_->peak_locks.load(std::memory_order_relaxed);
    m.pages = impl_->pages.count.load(std::memory_order_relaxed);
    return m;
}

bool Index::wounded(const Transaction& transaction) const {
    return impl_->valid(transaction) && impl_->wounded_tx(*transaction.state_);
}

} // namespace rrl::leaf
