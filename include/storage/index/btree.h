#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <utility>
#include <stdexcept>
#include <vector>

#include "common/range.h"
#include "common/types.h"

namespace rrl {

enum class LatchMode : std::uint8_t {
    Shared,
    Exclusive,
};

// Actual leaf page identity and its routing fence (including empty gaps).
struct LeafSpan { std::uint64_t id{0}; KeyRangeEnt range; };
// Index metadata only: transaction code decides modes from actual ancestry.
struct IndexNodeSpan {
    std::uint64_t id{0};
    KeyRangeEnt range;
    std::size_t depth{0}, keys{0}, children{0}, max_keys{0};
    bool leaf{false}, start_key_present{false};
};

// Strict neighboring physical index keys. Missing endpoints mean -/+infinity;
// UINT64_MAX remains a normal key. Retained ghost keys participate on RDMA.
struct IndexKeyNeighbors {
    idx_key_t predecessor{0}, successor{0};
    bool has_predecessor{false}, has_successor{false}, present{false};
};
using IndexInsertGuard = std::function<bool(const IndexKeyNeighbors&)>;

struct KeyValue {
    idx_key_t key{0};
    void* value{nullptr};
};
enum class IndexVisitDecision : std::uint8_t { Continue, Stop, Retry };
using IndexRangeVisitor = std::function<IndexVisitDecision(const KeyValue*, bool in_range)>;

// Values are copied by a remote backend; pointers never cross address spaces.
struct IndexMutation {
    idx_key_t key{0};
    const std::uint64_t* value{nullptr};
    bool remove{false};
    bool append_duplicate{false};
};

// Common offset representation for every RDMA protocol. The host BTreePage
// below contains C++ process pointers and cannot itself be registered as a
// portable remote page. Keys use the same unsigned ordering in both formats.
struct OffsetBTreeHeader {
    std::uint64_t latch{0}, poison{0};
    std::uint64_t magic{0}, format{3}, bytes{0}, order{0}, page_bytes{0};
    std::uint64_t page_capacity{0}, record_capacity{0}, record_base{0};
    std::uint64_t root{0}, pages_used{0}, records_used{0}, live_records{0}, height{1};
    std::uint64_t seed_fingerprint{0};
};
struct OffsetBTreePage {
    std::uint64_t leaf{1}, count{0}, next{0}, prev{0};
    // Lehman-Yao remote fence metadata. A zero has_high_key means +infinity.
    std::uint64_t right_link{0}, high_key{0}, has_high_key{0};
    // Followed by order keys and order+1 child/record offsets.
};
struct OffsetBTreeRecord {
    std::uint64_t key{0}, value{0}, valid{0}, latch{0};
};
static_assert(sizeof(OffsetBTreeHeader) == 128, "stable RDMA header");
static_assert(sizeof(OffsetBTreePage) == 56, "stable RDMA page prefix");
static_assert(sizeof(OffsetBTreeRecord) == 32, "stable RDMA record");

// Common page layout for v1 and v2. v1 leaves latch unused; v2 uses it for
// parent-to-child latch coupling.
struct BTreePage {
    std::uint64_t identity{0};
    bool is_leaf{true};
    std::vector<idx_key_t> keys;
    std::vector<void*> values;
    std::vector<std::unique_ptr<BTreePage>> children;
    BTreePage* parent{nullptr};
    BTreePage* prev{nullptr};
    BTreePage* next{nullptr};
    // Lehman-Yao B-link metadata. Non-B-link implementations leave these
    // fields at their defaults; the common page layout is shared.
    BTreePage* right_link{nullptr};
    idx_key_t high_key{0};
    bool has_high_key{false};
    mutable std::shared_mutex latch;
};

class BTreeIndex {
public:
    virtual ~BTreeIndex() = default;
    virtual RC init(std::size_t order) = 0;
    virtual RC insert(idx_key_t key, void* value) = 0;
    // Deneva's dynamic Insert appends a physical entry even for an existing key.
    // Unsupported backends fail explicitly rather than silently performing upsert.
    virtual RC insert_duplicate(idx_key_t, void*) { return ERROR; }
    // Executes the guard under the destination leaf latch immediately before
    // appending the duplicate. The guard must not block.
    virtual RC insert_duplicate_guarded(idx_key_t, void*, const IndexInsertGuard&) {
        return ERROR;
    }
    virtual RC erase(idx_key_t key) = 0;
    virtual RC erase_value(idx_key_t key, void* value) {
        void* found = nullptr;
        return lookup(key, found) && found == value ? erase(key) : Abort;
    }
    virtual bool lookup(idx_key_t key, void*& value) const = 0;
    virtual std::vector<KeyValue> scan_range(const KeyRangeEnt& range) const = 0;
    virtual std::size_t size() const = 0;
    // Structural metadata only; transaction locking belongs to src/txn.
    // Unsupported test/custom backends fail explicitly, never full-table scan.
    virtual bool key_neighbors(idx_key_t, IndexKeyNeighbors&) const { return false; }
    virtual bool key_range_into(const KeyRangeEnt&, std::vector<idx_key_t>&) const { return false; }
    // Snapshot uses short index latches. Callers revalidate after locking IDs.
    virtual bool leaf_cover_into(const KeyRangeEnt&,std::vector<LeafSpan>&) const { return false; }
    virtual bool hierarchy_cover_into(const KeyRangeEnt&,std::vector<IndexNodeSpan>&) const { return false; }
    // Backend lifecycle hooks run before Begin/after End, outside txn locks.
    virtual bool preloaded() const { return false; }
    virtual void prepare_thread(std::size_t, std::size_t) {}
    virtual void finish_thread() noexcept {}
    virtual void prepare_write_capacity(std::size_t) {}
    virtual bool healthy() const { return true; }
    virtual void scan_count_into(idx_key_t, std::size_t, std::vector<KeyValue>&) const {
        throw std::logic_error("index does not support count scans");
    }
    virtual void scan_range_into(const KeyRangeEnt& range, std::vector<KeyValue>& out) const {
        out = scan_range(range);
    }
    // Calls the visitor while the relevant leaf page is shared-latched.
    // The visitor must not block. Retry releases all latches and returns false.
    // A null entry marks EOF, while in_range=false marks the first key beyond
    // the requested interval.
    virtual bool visit_range_latched(const KeyRangeEnt&,
                                     const IndexRangeVisitor&) const { return false; }
    virtual RC apply_batch(const std::vector<IndexMutation>& changes) {
        for (const auto& change : changes) {
            const auto rc = change.remove ? erase(change.key) : change.append_duplicate ?
                insert_duplicate(change.key, const_cast<std::uint64_t*>(change.value)) :
                insert(change.key, const_cast<std::uint64_t*>(change.value));
            if (rc != RCOK && !(change.remove && rc == Abort)) return rc;
        }
        return RCOK;
    }
};

class BTreeSingle final : public BTreeIndex {
public:
    BTreeSingle() = default;
    ~BTreeSingle() override = default;
    RC init(std::size_t order) override;
    RC insert(idx_key_t key, void* value) override;
    RC erase(idx_key_t key) override;
    bool lookup(idx_key_t key, void*& value) const override;
    std::vector<KeyValue> scan_range(const KeyRangeEnt& range) const override;
    std::size_t size() const override { return size_; }
    bool key_neighbors(idx_key_t, IndexKeyNeighbors&) const override;
    bool key_range_into(const KeyRangeEnt&, std::vector<idx_key_t>&) const override;
    bool leaf_cover_into(const KeyRangeEnt&,std::vector<LeafSpan>&) const override;
    bool hierarchy_cover_into(const KeyRangeEnt&,std::vector<IndexNodeSpan>&) const override;
    bool validate() const;
    std::size_t height() const;
    std::size_t order() const { return order_; }

private:
    using Page = BTreePage;
    std::unique_ptr<Page> make_page(bool leaf) const;
    Page* find_leaf(idx_key_t key) const;
    std::unique_ptr<Page> insert_recursive(Page& page, idx_key_t key, void* value, idx_key_t& separator);
    void split_leaf(Page& page, std::unique_ptr<Page>& right, idx_key_t& separator);
    void split_internal(Page& page, std::unique_ptr<Page>& right, idx_key_t& separator);
    bool refresh_separators(Page& page, idx_key_t& first_key);
    bool validate_page(const Page* page, const Page* expected_parent, idx_key_t* min_key,
                       idx_key_t* max_key, std::size_t* leaf_count) const;
    static bool range_ended(const KeyRangeEnt& range, idx_key_t key);
    mutable std::atomic<std::uint64_t> next_page_identity_{2};
    std::size_t order_{0};
    std::size_t size_{0};
    std::unique_ptr<Page> root_;
};

// v2: concurrent B+ tree using shared/exclusive page latches and crabbing.
// Writers are serialized only at the root-update boundary; ordinary readers
// use shared latch coupling and do not take the writer mutex.
class BTreeLatch final : public BTreeIndex {
public:
    BTreeLatch() = default;
    ~BTreeLatch() override = default;
    RC init(std::size_t order) override;
    RC insert(idx_key_t key, void* value) override;
    RC insert_duplicate(idx_key_t key, void* value) override;
    RC insert_duplicate_guarded(idx_key_t key, void* value,
                                const IndexInsertGuard& guard) override;
    RC erase(idx_key_t key) override;
    RC erase_value(idx_key_t key, void* value) override;
    bool lookup(idx_key_t key, void*& value) const override;
    std::vector<KeyValue> scan_range(const KeyRangeEnt& range) const override;
    void scan_range_into(const KeyRangeEnt&, std::vector<KeyValue>&) const override;
    bool visit_range_latched(const KeyRangeEnt&, const IndexRangeVisitor&) const override;
    bool visit_range_with_predecessor(const KeyRangeEnt&, const IndexRangeVisitor&,
                                      IndexKeyNeighbors* lower) const;
    std::size_t size() const override;
    bool key_neighbors(idx_key_t, IndexKeyNeighbors&) const override;
    bool key_range_into(const KeyRangeEnt&, std::vector<idx_key_t>&) const override;
    bool leaf_cover_into(const KeyRangeEnt&,std::vector<LeafSpan>&) const override;
    bool hierarchy_cover_into(const KeyRangeEnt&,std::vector<IndexNodeSpan>&) const override;
    bool validate() const;
    std::size_t height() const;
    std::size_t order() const { return order_; }

private:
    using Page = BTreePage;
    std::unique_ptr<Page> make_page(bool leaf) const;
    RC insert_new(idx_key_t key, void* value, bool duplicate = false,
                  const IndexInsertGuard* guard = nullptr);
    RC insert_descent(idx_key_t key, void* value, bool duplicate = false,
                      const IndexInsertGuard* guard = nullptr);
    RC insert_pessimistic(idx_key_t key, void* value, bool duplicate = false,
                          const IndexInsertGuard* guard = nullptr);
    RC insert_forcing_root_split(idx_key_t key, void* value, bool duplicate = false,
                                 const IndexInsertGuard* guard = nullptr);
    std::unique_ptr<Page> insert_recursive(Page& page, idx_key_t key, void* value,
                                           idx_key_t& separator, bool duplicate = false,
                                           const IndexInsertGuard* guard = nullptr,
                                           bool* guard_failed = nullptr);
    bool insertion_neighbors(Page& page, idx_key_t key,
                             IndexKeyNeighbors& neighbors) const;
    void split_leaf(Page& page, std::unique_ptr<Page>& right, idx_key_t& separator);
    void split_internal(Page& page, std::unique_ptr<Page>& right, idx_key_t& separator);
    static bool range_ended(const KeyRangeEnt& range, idx_key_t key);
    static idx_key_t first_key(const Page& page);
    static std::size_t page_slot(const Page& parent, const Page* child);
    bool validate_page(const Page* page, const Page* expected_parent, std::size_t depth,
                       idx_key_t* min_key, idx_key_t* max_key, std::size_t* leaf_count,
                       std::size_t* leaf_depth) const;

    mutable std::atomic<std::uint64_t> next_page_identity_{2};
    std::size_t order_{0};
    // Writers increment under different leaf latches, so the count must be
    // atomic; readers only need a relaxed load.
    std::atomic<std::size_t> size_{0};
    std::atomic<bool> duplicates_{false};
    std::unique_ptr<Page> root_;
    // Guards the root pointer only. Structural writes latch pages, and the
    // exclusive mode is used just for root creation, root split and root
    // collapse. There is no tree-wide writer mutex any more.
    mutable std::shared_mutex root_guard_;
};

// Local Lehman-Yao B-link B+ tree. Every node has a right link and an
// exclusive high fence. Readers follow right links after a concurrent split;
// ordinary inserts use a shared root guard and only serialize the split path.
class BTreeBlink final : public BTreeIndex {
public:
    BTreeBlink() = default;
    ~BTreeBlink() override = default;
    RC init(std::size_t order) override;
    RC insert(idx_key_t, void*) override;
    RC erase(idx_key_t) override;
    bool lookup(idx_key_t, void*&) const override;
    std::vector<KeyValue> scan_range(const KeyRangeEnt&) const override;
    std::size_t size() const override;
    bool key_neighbors(idx_key_t, IndexKeyNeighbors&) const override;
    bool key_range_into(const KeyRangeEnt&, std::vector<idx_key_t>&) const override;
    bool leaf_cover_into(const KeyRangeEnt&,std::vector<LeafSpan>&) const override;
    bool hierarchy_cover_into(const KeyRangeEnt&,std::vector<IndexNodeSpan>&) const override;
    bool validate() const;
    std::size_t height() const;
    std::size_t order() const { return order_; }

private:
    using Page=BTreePage;
    std::unique_ptr<Page> make_page(bool leaf) const;
    Page* find_leaf_blink(idx_key_t) const;
    RC insert_fast(idx_key_t,void*);
    RC insert_exclusive(idx_key_t,void*);
    std::unique_ptr<Page> insert_recursive(Page&,idx_key_t,void*,idx_key_t&);
    void rebuild_links();
    static std::size_t page_slot(const Page&,const Page*);
    static idx_key_t first_key(const Page&);
    static bool range_ended(const KeyRangeEnt&,idx_key_t);
    bool validate_page(const Page*,const Page*,std::size_t,idx_key_t*,std::size_t*,std::size_t*,std::size_t*) const;

    mutable std::atomic<std::uint64_t> next_page_identity_{2};
    std::size_t order_{0};
    std::atomic<std::size_t> size_{0};
    std::unique_ptr<Page> root_;
    mutable std::shared_mutex root_guard_;
};

}  // namespace rrl
