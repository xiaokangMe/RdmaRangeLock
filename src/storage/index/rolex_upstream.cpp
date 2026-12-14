// GPL-3.0. Optional local bridge to iotlpf/ROLEX 016a397 + compatibility patch.
#include "storage/index/rdma_btree.h"
#include <climits>
#include <stdexcept>
#include <shared_mutex>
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

class NativeIndex final : public BTreeIndex {
    LocalMemory memory;
    std::unique_ptr<Native> tree;
    std::unique_ptr<std::shared_mutex[]> guards;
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
        guards.reset(new std::shared_mutex[tree->segments()]);
        live = keys.size();
    }
    bool preloaded() const override { return true; }
    RC init(size_t) override { return ERROR; }
    size_t size() const override { return live.load(); }
    RC erase(idx_key_t) override { return ERROR; }
    RC insert(idx_key_t key, void* value) override {
        if (!value || key==UINT64_MAX) return ERROR;
        std::unique_lock<std::shared_mutex> lock(guards[tree->segment(key)]);
        const auto v = *static_cast<uint64_t*>(value);
        uint64_t old;
        if (tree->search(key,old)) return tree->update(key,v) ? RCOK : ERROR;
        if (!tree->insert(key,v)) return ERROR; // local address space exhausted or duplicate
        ++live;
        return RCOK;
    }
    bool lookup(idx_key_t key, void*& out) const override {
        thread_local uint64_t value;
        std::shared_lock<std::shared_mutex> lock(guards[tree->segment(key)]);
        const bool found = key!=UINT64_MAX && tree->search(key,value);
        out = found ? &value : nullptr;
        return found;
    }
    void scan_range_into(const KeyRangeEnt& r, std::vector<KeyValue>& rows) const override {
        rows.clear();
        if (r.empty()) return;
        auto start = r.has_start ? r.StartKey : 0;
        if (start==UINT64_MAX) return;
        if (r.has_start && r.start_bound==Bound::Open) ++start;
        thread_local std::vector<uint64_t> values;
        values.clear();
        Output output{rows,values,r};
        const auto first = tree->segment(start);
        const auto last = r.has_end ? tree->segment(r.EndKey) : tree->segments()-1;
        for (auto i=first; i<=last && !output.done; ++i) {
            std::shared_lock<std::shared_mutex> lock(guards[i]);
            tree->scan_segment(i, i==first ? start : 0, INT_MAX, output);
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
