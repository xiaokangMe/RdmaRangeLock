#include "index/leaf_range_kvl.h"

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <tuple>
#include <stdexcept>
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
// The leaf-range port uses only S (scans) and X (inserts).
constexpr std::uint64_t kLeafS = std::uint64_t(1) << 16;
constexpr std::uint64_t kLeafX = 1;

struct Page {
    struct RidValue {
        rid_t rid;
        std::uint64_t value;
    };
    struct Cluster {
        idx_key_t key;
        std::vector<RidValue> rids;
    };

    std::uint64_t id{0};
    std::atomic<std::uint64_t> version{1};
    std::atomic<std::uint64_t> intent_lock{0};
    bool leaf{true}, sm{false}, retired{false};
    std::vector<Entry> keys;      // internal high keys
    std::vector<Cluster> clusters; // leaf key map
    std::vector<Page*> children;
    Page *parent{nullptr}, *prev{nullptr}, *next{nullptr};
    mutable std::shared_mutex latch;
};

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
    struct LeafHold {
        Page* page;
        bool write;
    };
    std::vector<LeafHold> leaves;
    std::vector<Entry> undo; // insert-only undo log
};

struct Index::Impl {
    std::size_t order;
    std::vector<std::unique_ptr<Page>> pages;
    std::mutex page_directory;
    Page* root;
    std::shared_mutex tree_latch;
    std::atomic<txnid_t> next_txn{1};
    std::atomic<std::size_t> records{0};
    std::atomic<std::uint64_t> s_acquires{0}, x_acquires{0}, conflicts{0};
    std::atomic<std::uint64_t> splits{0}, inserts{0}, deletes{0}, undos{0};
    std::atomic<std::uint64_t> held_locks{0}, peak_locks{0};

    using State = Transaction::State;

    explicit Impl(std::size_t o) : order(o) {
        if (o < 4) throw std::invalid_argument("leaf-range KVL order >= 4 required");
        root = make_page(true);
    }

    Page* make_page(bool leaf) {
        std::lock_guard<std::mutex> guard(page_directory);
        auto page = std::make_unique<Page>();
        page->id = pages.size() + 1;
        page->leaf = leaf;
        page->keys.reserve(order);
        page->children.reserve(order + 1);
        auto* result = page.get();
        pages.push_back(std::move(page));
        return result;
    }

    Page* page_by_id(std::uint64_t id) {
        std::lock_guard<std::mutex> guard(page_directory);
        return id && id <= pages.size() ? pages[id - 1].get() : nullptr;
    }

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

    void assign_leaf(Page* page, const std::vector<Entry>& entries) {
        page->keys.clear();
        page->clusters.clear();
        std::size_t clusters = 0;
        idx_key_t last = 0;
        bool have_last = false;
        for (const auto& entry : entries)
            if (!have_last || entry.key != last) {
                ++clusters;
                last = entry.key;
                have_last = true;
            }
        page->clusters.reserve(clusters);
        for (const auto& entry : entries) {
            if (page->clusters.empty() || page->clusters.back().key != entry.key)
                page->clusters.push_back({entry.key, {}});
            page->clusters.back().rids.push_back({entry.rid, entry.value});
        }
    }

    Entry leaf_at(const Page* page, std::size_t key_slot, std::size_t rid_slot) const {
        const auto& cluster = page->clusters.at(key_slot);
        const auto& rid = cluster.rids.at(rid_slot);
        return {cluster.key, rid.rid, rid.value};
    }

    bool valid(const Transaction& tx) const { return tx.state_ && tx.state_->index == this && tx.state_->active; }

    void posc() {
        std::shared_lock<std::shared_mutex> wait(tree_latch);
    }

    // Figure 5-style latch coupling on page latches. Transaction-range locks
    // are acquired separately, under the target leaf latch.
    Hold search(State&, const Entry& probe, bool write) {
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
                    std::upper_bound(page->keys.begin(), page->keys.end(), probe, less) - page->keys.begin());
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

    State::LeafHold* find_leaf(State& tx, Page* page) {
        for (auto& held : tx.leaves)
            if (held.page == page) return &held;
        return nullptr;
    }

    Status acquire_leaf(State& tx, Page* page, bool write) {
        if (auto* held = find_leaf(tx, page)) {
            if (!write || held->write) return Status::Ok;
            // Shared -> exclusive upgrade only when this transaction is the
            // sole S holder; otherwise abort the attempt instead of queueing.
            std::uint64_t expected = kLeafS;
            if (page->intent_lock.compare_exchange_strong(expected, kLeafX)) {
                held->write = true;
                ++x_acquires;
                return Status::Ok;
            }
            ++conflicts;
            return Status::Conflict;
        }
        if (write) {
            std::uint64_t expected = 0;
            if (!page->intent_lock.compare_exchange_strong(expected, kLeafX)) {
                ++conflicts;
                return Status::Conflict;
            }
            ++x_acquires;
        } else {
            page->intent_lock.fetch_add(kLeafS, std::memory_order_acq_rel);
            if (page->intent_lock.load(std::memory_order_acquire) & 0xFFFFull) {
                page->intent_lock.fetch_sub(kLeafS, std::memory_order_acq_rel);
                ++conflicts;
                return Status::Conflict;
            }
            ++s_acquires;
        }
        tx.leaves.push_back({page, write});
        const auto live = ++held_locks;
        auto peak = peak_locks.load(std::memory_order_relaxed);
        while (live > peak && !peak_locks.compare_exchange_weak(peak, live)) {}
        return Status::Ok;
    }

    void release_all(State& tx) {
        for (auto& held : tx.leaves) {
            if (held.write) held.page->intent_lock.store(0, std::memory_order_release);
            else held.page->intent_lock.fetch_sub(kLeafS, std::memory_order_acq_rel);
            held_locks.fetch_sub(1, std::memory_order_relaxed);
        }
        tx.leaves.clear();
    }

    Status fetch(State& tx, const Entry& probe, bool strict, Entry& result, Cursor* cursor) {
        for (;;) {
            Hold first = search(tx, probe, false);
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
            auto cluster = std::lower_bound(clusters.begin(), clusters.end(), probe.key,
                [](const Page::Cluster& item, idx_key_t key) { return item.key < key; });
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
                    const auto status = acquire_leaf(tx, next, false);
                    if (status != Status::Ok) return status;
                    const auto& first_cluster = next->clusters.front();
                    found = {first_cluster.key, first_cluster.rids.front().rid, first_cluster.rids.front().value};
                    result = found;
                    if (cursor) {
                        cursor->txn = tx.id;
                        cursor->current = found;
                        cursor->page = next_id;
                        cursor->version = next->version.load(std::memory_order_acquire);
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
            const auto status = acquire_leaf(tx, target, false);
            if (status != Status::Ok) return status;
            result = found;
            if (cursor) {
                cursor->txn = tx.id;
                cursor->current = found;
                cursor->page = target->id;
                cursor->version = target->version.load(std::memory_order_acquire);
                cursor->slot = key_slot;
                cursor->rid_slot = rid_slot;
                cursor->positioned = true;
            }
            return Status::Ok;
        }
    }

    // Figure 8/6 adapted to a leaf-range lock: split first, publish, then
    // restart the Insert. The inserting transaction already owns X on the
    // leaf; the new right leaf inherits that X before it is linked so any
    // uncommitted rows moved into it stay invisible until commit/abort.
    void split(State& tx, Hold& leaf) {
        std::unique_lock<std::shared_mutex> tree(tree_latch, std::try_to_lock);
        if (!tree.owns_lock()) {
            leaf.release();
            posc();
            return;
        }
        Page* page = leaf.page;
        const auto used = page->leaf ? leaf_size(page) : page->keys.size();
        if (page->retired || used < (page->leaf ? order - 1 : order)) {
            leaf.release();
            return;
        }
        ++splits;
        if (page == root) {
            split_root(tx, leaf);
            return;
        }
        std::vector<Page*> affected;
        page->sm = true;
        ++page->version;
        affected.push_back(page);
        Page* right = make_page(true);
        right->sm = true;
        right->parent = page->parent;
        const auto original_next = page->next;
        const auto entries = leaf_entries(page);
        const auto middle = entries.size() / 2;
        assign_leaf(right, std::vector<Entry>(entries.begin() + middle, entries.end()));
        assign_leaf(page, std::vector<Entry>(entries.begin(), entries.begin() + middle));
        if (acquire_leaf(tx, right, true) != Status::Ok)
            throw std::logic_error("new split leaf must be lock-free");
        right->prev = page;
        right->next = original_next;
        page->next = right;
        affected.push_back(right);
        if (right->next) {
            Hold sibling(right->next, true);
            sibling.page->prev = right;
            ++sibling.page->version;
        }
        Entry separator = leaf_entries(right).front();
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
            right->parent = parent;
            if (parent->keys.size() < order) {
                held.release();
                break;
            }
            if (parent == root) {
                split_root(tx, held);
                break;
            }
            Page* new_right = make_page(false);
            new_right->sm = true;
            new_right->parent = parent->parent;
            const auto mid = parent->keys.size() / 2;
            separator = parent->keys[mid];
            new_right->keys.assign(parent->keys.begin() + mid + 1, parent->keys.end());
            new_right->children.assign(parent->children.begin() + mid + 1, parent->children.end());
            for (auto* child_page : new_right->children) child_page->parent = new_right;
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

    void split_root(State& tx, Hold& held) {
        Page* page = held.page;
        const bool was_leaf = page->leaf;
        page->sm = true;
        ++page->version;
        Page* copied = make_page(was_leaf);
        Hold copied_hold(copied, true);
        copied->keys = page->keys;
        copied->clusters = page->clusters;
        copied->children = page->children;
        copied->parent = root;
        copied->sm = true;
        copied->version = page->version.load(std::memory_order_acquire) + 1;
        copied->prev = was_leaf ? nullptr : page->prev;
        copied->next = was_leaf ? nullptr : page->next;
        for (auto* child : copied->children) child->parent = copied;
        Page* right = make_page(was_leaf);
        right->parent = root;
        right->sm = true;
        Entry separator;
        Page* old_next = copied->next;
        if (was_leaf) {
            const auto entries = leaf_entries(copied);
            const auto middle = entries.size() / 2;
            separator = entries[middle];
            assign_leaf(copied, std::vector<Entry>(entries.begin(), entries.begin() + middle));
            assign_leaf(right, std::vector<Entry>(entries.begin() + middle, entries.end()));
            copied->next = right;
            right->prev = copied;
            if (acquire_leaf(tx, copied, true) != Status::Ok)
                throw std::logic_error("new root copy must be lock-free");
            if (acquire_leaf(tx, right, true) != Status::Ok)
                throw std::logic_error("new root right must be lock-free");
        } else {
            const auto middle = copied->keys.size() / 2;
            separator = copied->keys[middle];
            right->keys.assign(copied->keys.begin() + middle + 1, copied->keys.end());
            right->children.assign(copied->children.begin() + middle + 1, copied->children.end());
            copied->keys.resize(middle);
            copied->children.resize(middle + 1);
            for (auto* child : right->children) child->parent = right;
        }
        right->next = old_next;
        if (right->next) {
            Hold sibling(right->next, true);
            sibling.page->prev = right;
            ++sibling.page->version;
        }
        copied_hold.release();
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
        held.release();
    }

    void delete_page(State&, Hold& first, std::unique_lock<std::shared_mutex>&) {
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
                        for (auto* grandchild : root->children) grandchild->parent = root;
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

    Status insert(State& tx, Entry entry) {
        for (;;) {
            Hold first = search(tx, entry, true);
            Page* leaf = first.page;
            const auto locked = acquire_leaf(tx, leaf, true);
            if (locked != Status::Ok) return locked;
            if (leaf_size(leaf) >= order - 1) {
                split(tx, first);
                continue;
            }
            auto entries = leaf_entries(leaf);
            auto position = std::lower_bound(entries.begin(), entries.end(), entry, less);
            if (position != entries.end() && same_pair(*position, entry)) return Status::Duplicate;
            entries.insert(position, entry);
            assign_leaf(leaf, entries);
            ++leaf->version;
            ++records;
            ++inserts;
            tx.undo.push_back(entry);
            return Status::Ok;
        }
    }

    Status remove_undone(State& tx, const Entry& entry) {
        for (;;) {
            Hold first = search(tx, entry, true);
            Page* leaf = first.page;
            auto entries = leaf_entries(leaf);
            auto position = std::find(entries.begin(), entries.end(), entry);
            if (position == entries.end()) return Status::Invalid;
            std::unique_lock<std::shared_mutex> tree;
            if (leaf != root && leaf_size(leaf) == 1) {
                tree = std::unique_lock<std::shared_mutex>(tree_latch, std::try_to_lock);
                if (!tree.owns_lock()) {
                    first.release();
                    posc();
                    continue;
                }
            }
            entries.erase(position);
            assign_leaf(leaf, entries);
            ++leaf->version;
            --records;
            ++undos;
            if (tree.owns_lock()) delete_page(tx, first, tree);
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
    tx.index->release_all(tx);
    tx.active = false;
}

txnid_t Index::Transaction::id() const { return state_->id; }
bool Index::Transaction::active() const { return state_->active; }

Index::Index(std::size_t order) : impl_(new Impl(order)) {}
Index::~Index() = default;

std::unique_ptr<Index::Transaction> Index::begin() {
    auto state = std::make_unique<Transaction::State>();
    state->index = impl_.get();
    state->id = impl_->next_txn.fetch_add(1);
    return std::unique_ptr<Transaction>(new Transaction(std::move(state)));
}

Status Index::commit(Transaction& transaction) {
    if (!impl_->valid(transaction)) return Status::Invalid;
    auto& tx = *transaction.state_;
    tx.undo.clear();
    impl_->release_all(tx);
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
    impl_->release_all(tx);
    tx.active = false;
    return Status::Ok;
}

Status Index::insert(Transaction& tx, Entry entry) {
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
            if (cursor.rid_slot + 1 < cluster.rids.size()) {
                const auto entry = impl_->leaf_at(page, cursor.slot, cursor.rid_slot + 1);
                if (cursor.stop == Stop::Equal && entry.key != cursor.current.key) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                if (stopped(entry.key, cursor.stop_key, cursor.stop)) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                const auto status = impl_->acquire_leaf(tx, page, false);
                if (status != Status::Ok) return status;
                result = entry;
                cursor.current = entry;
                cursor.rid_slot += 1;
                return Status::Ok;
            }
            if (cursor.slot + 1 < page->clusters.size()) {
                const auto entry = impl_->leaf_at(page, cursor.slot + 1, 0);
                if (cursor.stop == Stop::Equal && entry.key != cursor.current.key) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                if (stopped(entry.key, cursor.stop_key, cursor.stop)) {
                    cursor.done = true;
                    return Status::NotFound;
                }
                const auto status = impl_->acquire_leaf(tx, page, false);
                if (status != Status::Ok) return status;
                result = entry;
                cursor.current = entry;
                cursor.slot += 1;
                cursor.rid_slot = 0;
                return Status::Ok;
            }
            if (page->next) {
                const auto next_id = page->next->id;
                Hold second(page->next, false);
                Page* next = second.page;
                if (!next->retired && !next->sm && !next->clusters.empty()) {
                    const auto entry = impl_->leaf_at(next, 0, 0);
                    if (cursor.stop == Stop::Equal && entry.key != cursor.current.key) {
                        cursor.done = true;
                        return Status::NotFound;
                    }
                    if (stopped(entry.key, cursor.stop_key, cursor.stop)) {
                        cursor.done = true;
                        return Status::NotFound;
                    }
                    const auto status = impl_->acquire_leaf(tx, next, false);
                    if (status != Status::Ok) return status;
                    result = entry;
                    cursor.current = entry;
                    cursor.page = next_id;
                    cursor.version = next->version.load(std::memory_order_acquire);
                    cursor.slot = 0;
                    cursor.rid_slot = 0;
                    return Status::Ok;
                }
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

Status Index::scan(Transaction& tx, idx_key_t start, idx_key_t end, std::vector<Entry>& rows) {
    rows.clear();
    if (start >= end) return Status::Ok;
    Cursor cursor;
    Entry row;
    auto status = open(tx, start, Start::GreaterEqual, end, Stop::Less, cursor, row);
    while (status == Status::Ok) {
        rows.push_back(row);
        status = next(tx, cursor, row);
    }
    return status == Status::NotFound ? Status::Ok : status;
}

void Index::load(const std::vector<Entry>& entries) {
    auto tx = begin();
    for (const auto& entry : entries)
        if (insert(*tx, entry) != Status::Ok) throw std::invalid_argument("initial load failed");
    if (commit(*tx) != Status::Ok) throw std::invalid_argument("initial load commit failed");
}

std::vector<Entry> Index::inspect() const {
    std::shared_lock<std::shared_mutex> tree(impl_->tree_latch);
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
    std::shared_lock<std::shared_mutex> tree(impl_->tree_latch);
    std::size_t count = 0, leaf_depth = 0;
    Page* previous = nullptr;
    bool have_leaf = false;
    bool locks_released = true;
    {
        std::lock_guard<std::mutex> guard(impl_->page_directory);
        for (const auto& page : impl_->pages)
            if (page->intent_lock.load(std::memory_order_acquire) != 0) locks_released = false;
    }
    if (!locks_released) return false;
    auto visit = [&](auto&& self, Page* page, Page* parent, std::size_t depth, std::optional<Entry> low,
                     std::optional<Entry> high) -> bool {
        if (page->parent != parent || page->retired || page->sm ||
            (page->leaf ? impl_->leaf_size(page) : page->keys.size()) >= impl_->order)
            return false;
        if (page->leaf) {
            if (!page->keys.empty() || (page != impl_->root && page->clusters.empty())) return false;
            if (have_leaf && depth != leaf_depth) return false;
            have_leaf = true;
            leaf_depth = depth;
            if (page->prev != previous || (previous && previous->next != page)) return false;
            auto entries = impl_->leaf_entries(page);
            if (!std::is_sorted(entries.begin(), entries.end(), less)) return false;
            for (const auto& cluster : page->clusters) {
                if (cluster.rids.empty()) return false;
                if (!std::is_sorted(cluster.rids.begin(), cluster.rids.end(),
                                    [](const Page::RidValue& a, const Page::RidValue& b) { return a.rid < b.rid; }))
                    return false;
            }
            for (const auto& entry : entries) {
                if ((low && less(entry, *low)) || (high && !less(entry, *high))) return false;
                ++count;
            }
            previous = page;
            return true;
        }
        if (!page->clusters.empty() || !std::is_sorted(page->keys.begin(), page->keys.end(), less)) return false;
        if (page->children.size() != page->keys.size() + 1) return false;
        for (std::size_t n = 0; n < page->children.size(); ++n)
            if (!self(self, page->children[n], page, depth + 1,
                      n ? std::optional<Entry>(page->keys[n - 1]) : low,
                      n < page->keys.size() ? std::optional<Entry>(page->keys[n]) : high))
                return false;
        return true;
    };
    return visit(visit, impl_->root, nullptr, 0, {}, {}) && count == impl_->records &&
           (!previous || !previous->next);
}

std::size_t Index::size() const { return impl_->records; }

std::size_t Index::height() const {
    std::shared_lock<std::shared_mutex> tree(impl_->tree_latch);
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
    m.leaf_s_acquires = impl_->s_acquires.load(std::memory_order_relaxed);
    m.leaf_x_acquires = impl_->x_acquires.load(std::memory_order_relaxed);
    m.leaf_conflicts = impl_->conflicts.load(std::memory_order_relaxed);
    m.splits = impl_->splits.load(std::memory_order_relaxed);
    m.physical_inserts = impl_->inserts.load(std::memory_order_relaxed);
    m.physical_deletes = impl_->deletes.load(std::memory_order_relaxed);
    m.undo_actions = impl_->undos.load(std::memory_order_relaxed);
    m.live_leaf_locks = impl_->held_locks.load(std::memory_order_relaxed);
    m.peak_leaf_locks = impl_->peak_locks.load(std::memory_order_relaxed);
    return m;
}

} // namespace rrl::leaf
