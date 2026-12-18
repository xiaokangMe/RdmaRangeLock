// GPL-3.0. Optional local bridge to iotlpf/ROLEX 016a397 + compatibility patch.
#include "storage/index/rdma_btree.h"
#include <climits>
#include <stdexcept>
#include <atomic>
#include <thread>
#include "rlib/core/nicinfo.hh"
#include "rlib/core/rctrl.hh"
#include "rolex/huge_region.hh"
#include "rolex/trait.hpp"

namespace rrl {
namespace {
struct Region {
    std::shared_ptr<rolex::HugeRegion> mem;
    explicit Region(size_t bytes): mem(rolex::HugeRegion::create(bytes).value()) {}
    ~Region() { munmap(mem->addr, mem->sz); }
    char* data() { return static_cast<char*>(mem->addr); }
};

// Directly use the upstream local allocator ABI, without a listener or MR.
struct LocalMemory {
    Region models{1ULL << 30}, leaves;
    rolex::model_alloc_t model;
    rolex::leaf_alloc_t leaf;
    explicit LocalMemory(size_t n)
        : leaves(16 + n*sizeof(rolex::leaf_t)), model(models.data(), models.mem->sz),
          leaf(leaves.data(), leaves.mem->sz, n) {}
    auto* leaf_allocator() { return &leaf; }
    auto* model_allocator() { return &model; }
};
using Native = rolex::Rolex<uint64_t,uint64_t,rolex::leaf_t,rolex::leaf_alloc_t,LocalMemory,32>;

// Callback for the upstream count-based range traversal. Stop at the
// executor's exclusive endpoint, including keys inserted since generation.
struct Output {
    std::vector<KeyValue>& rows;
    std::vector<uint64_t>& values;
    const KeyRangeEnt& range;
    bool done = false;
    size_t size() const { return done ? INT_MAX : rows.size(); }
    void append(uint64_t key, uint64_t value) {
        if (!range.contains(key)) { done = true; return; }
        rows.push_back({key,nullptr});
        values.push_back(value);
    }
};

// Local structural protection only. A reader visits one segment at a time.
// Slots are registered once per worker and live until the index is destroyed.
class SegmentSlots {
    struct alignas(64) Reader {
        std::atomic<size_t> segment{SIZE_MAX};
        Reader* next = nullptr;
    };
    struct alignas(64) Writer { std::atomic<bool> active{false}; };
    std::unique_ptr<Writer[]> writers;
    static constexpr size_t capacity = 64;
    Reader readers[capacity];
    alignas(64) std::atomic<size_t> registered{0};
    std::atomic<Reader*> overflow{nullptr};
    inline static std::atomic<uint64_t> next_id{1};
    const uint64_t id = next_id.fetch_add(1, std::memory_order_relaxed);

    Reader& local() {
        // An index can be reconstructed at the same address between runs.
        thread_local uint64_t cached_id = 0;
        thread_local Reader* cached = nullptr;
        if (cached_id != id) {
            const auto n = registered.fetch_add(1);
            if (n < capacity) {
                cached = &readers[n];
            } else {
                // Additional workers (e.g. a separate validation thread).
                auto* slot = new Reader;
                slot->next = overflow.load();
                while (!overflow.compare_exchange_weak(slot->next, slot)) {}
                cached = slot;
            }
            cached_id = id;
        }
        return *cached;
    }
    static void pause(unsigned& spins) {
        if (++spins >= 128) {
            spins = 0;
            std::this_thread::yield();
        }
#if defined(__x86_64__) || defined(__i386__)
        else __builtin_ia32_pause();
#endif
    }
public:
    void init(size_t n) { writers.reset(new Writer[n]); }
    ~SegmentSlots() {
        auto* r = overflow.load();
        while (r) {
            auto* next = r->next;
            delete r;
            r = next;
        }
    }

    // SC publication and recheck pair with the writer CAS and slot scan.
    // A concurrent registration missed by a writer sees the closed gate.
    struct Read {
        Reader& slot;
        Read(SegmentSlots& slots, size_t i) : slot(slots.local()) {
            auto& gate = slots.writers[i].active;
            unsigned spins = 0;
            for (;;) {
                while (gate.load(std::memory_order_relaxed)) pause(spins);
                slot.segment.store(i);
                if (!gate.load()) return;
                slot.segment.store(SIZE_MAX, std::memory_order_release);
            }
        }
        Read(const Read&) = delete;
        ~Read() { slot.segment.store(SIZE_MAX, std::memory_order_release); }
    };
    struct Write {
        std::atomic<bool>& gate;
        Write(SegmentSlots& slots, size_t i) : gate(slots.writers[i].active) {
            unsigned spins = 0;
            for (;;) {
                while (gate.load(std::memory_order_relaxed)) pause(spins);
                bool expected = false;
                if (gate.compare_exchange_weak(expected, true)) break;
            }
            const auto n = slots.registered.load();
            for (size_t j = 0; j < n && j < capacity; ++j)
                while (slots.readers[j].segment.load() == i) pause(spins);
            if (n > capacity)
                for (auto* r = slots.overflow.load(); r; r = r->next)
                    while (r->segment.load() == i) pause(spins);
        }
        Write(const Write&) = delete;
        ~Write() { gate.store(false, std::memory_order_release); }
    };
};

class NativeIndex final : public BTreeIndex {
    LocalMemory memory;
    std::unique_ptr<Native> tree;
    mutable SegmentSlots slots;
    std::atomic<size_t> live{0};
public:
    NativeIndex(const TreeSeed& seed, size_t capacity):memory(capacity) {
        std::vector<uint64_t> keys, values;
        keys.reserve(seed.size());
        values.reserve(seed.size());
        for (auto [k,v]:seed) {
            if (k==UINT64_MAX) throw std::invalid_argument("ROLEX sentinel key");
            keys.push_back(k);
            values.push_back(v);
        }
        tree = std::make_unique<Native>(&memory,keys,values);
        slots.init(tree->segments());
        live = keys.size();
    }
    bool preloaded() const override { return true; }
    RC init(size_t) override { return ERROR; }
    size_t size() const override { return live.load(); }
    RC erase(idx_key_t) override { return ERROR; }
    RC insert(idx_key_t key, void* value) override {
        if (!value || key==UINT64_MAX) return ERROR;
        SegmentSlots::Write guard(slots, tree->segment(key));
        const auto v = *static_cast<uint64_t*>(value);
        uint64_t old;
        if (tree->search(key,old)) return tree->update(key,v) ? RCOK : ERROR;
        if (!tree->insert(key,v)) return ERROR; // local address space exhausted or duplicate
        ++live;
        return RCOK;
    }
    bool lookup(idx_key_t key, void*& out) const override {
        thread_local uint64_t value;
        SegmentSlots::Read guard(slots, tree->segment(key));
        const bool found = key!=UINT64_MAX && tree->search(key,value);
        out = found ? &value : nullptr;
        return found;
    }
    void scan_range_into(const KeyRangeEnt& r, std::vector<KeyValue>& rows) const override {
        scan(r,INT_MAX,rows);
    }
    void scan_count_into(idx_key_t start,size_t count,std::vector<KeyValue>& rows) const override {
        if(count>INT_MAX) throw std::length_error("ROLEX scan exceeds native int limit");
        scan(KeyRangeEnt::from_left(start),static_cast<int>(count),rows);
    }
    void scan(const KeyRangeEnt& r,int limit,std::vector<KeyValue>& rows) const {
        rows.clear();
        if (!limit || r.empty()) return;
        auto start = r.has_start ? r.StartKey : 0;
        if (start==UINT64_MAX) return;
        if (r.has_start && r.start_bound==Bound::Open) ++start;
        thread_local std::vector<uint64_t> values;
        values.clear();
        Output output{rows,values,r};
        const auto first = tree->segment(start);
        const auto last = r.has_end ? tree->segment(r.EndKey) : tree->segments()-1;
        for (auto i=first; i<=last && output.size()<static_cast<size_t>(limit); ++i) {
            SegmentSlots::Read guard(slots, i);
            tree->scan_segment(i, i==first ? start : 0, limit, output);
        }
        for (size_t i=0;i<rows.size();++i) rows[i].value=&values[i];
    }
    std::vector<KeyValue> scan_range(const KeyRangeEnt& r) const override {
        std::vector<KeyValue> rows;
        scan_range_into(r,rows);
        return rows;
    }
};
} // namespace

std::unique_ptr<BTreeIndex> make_native_rolex(const TreeSeed& seed, size_t leaves) {
    if (seed.empty() || seed.size()>=INT_MAX || leaves>UINT32_MAX || leaves>(SIZE_MAX-(1ULL<<22))/sizeof(rolex::leaf_t))
        throw std::invalid_argument("invalid ROLEX geometry");
    if (!leaves) leaves = std::max<size_t>(262144,seed.size()/16);
    if (leaves < seed.size()/32+2) throw std::invalid_argument("insufficient ROLEX training space");
    return std::make_unique<NativeIndex>(seed,leaves);
}
} // namespace rrl
