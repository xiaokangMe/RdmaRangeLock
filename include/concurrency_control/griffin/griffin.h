#pragma once
#include "storage/index/btree.h"
#include <stdexcept>
#include "common/latency_histogram.h"

namespace rrl {
// Transient structural staleness, not a data/transport fault. The txn driver
// aborts this attempt rather than returning an incomplete range result.
struct IndexSyncPending : std::runtime_error {
    bool active;
    explicit IndexSyncPending(bool a=false):std::runtime_error("Griffin scan overlaps active or unsynchronized Lu"),active(a){}
};

// Historical pending_keys fields count retained Lu changes (including
// repeated keys across different batches), not distinct key cardinality.
struct GriffinDiagnostics {
    std::uint64_t queue_batches{0},queue_peak_batches{0},pending_keys{0},pending_peak_keys{0};
    std::uint64_t committed_batches{0},membership_batches{0},membership_operations{0},value_only_batches{0};
    std::uint64_t capacity_aborts{0},sync_cycles{0},synced_batches{0},tree_operations{0};
    LatencySummary sync_work,sync_lag;
};

// Griffin §III/IV: hash is authoritative; the ordered index stores only keys.
// One Transaction per attempt, including retries. Its destructor aborts on unwind.
class BTreeGriffin final : public BTreeIndex {
    struct Impl;
    struct Entry;
public:
    class Transaction {
        Impl* p;
        Entry* first=nullptr;
        Entry* last=nullptr;
        size_t worker;
        bool doomed=false;
        void publish(Entry*,bool);
    public:
        explicit Transaction(const BTreeGriffin* index,size_t worker=0);
        Transaction(const Transaction&)=delete;
        Transaction& operator=(const Transaction&)=delete;
        ~Transaction();
        RC write(const IndexMutation&,bool unique=false);
        bool published() const{return first!=nullptr;}
        void scan(const KeyRangeEnt&,std::vector<KeyValue>&,size_t key_limit=0);
        void finish(bool commit) noexcept;
    };
    explicit BTreeGriffin(std::size_t queue_capacity=8192,std::size_t sync_batch_limit=64);
    ~BTreeGriffin() override;
    void enable_ppl(size_t workers,bool legacy_batch=false);
    void enable_rescan_baseline();
    void baseline_scan(const KeyRangeEnt&,std::vector<KeyValue>&,size_t limit=100) const;
    RC init(std::size_t) override;
    RC insert(idx_key_t,void*) override;
    RC erase(idx_key_t) override;
    RC apply_batch(const std::vector<IndexMutation>&) override;
    bool lookup(idx_key_t,void*&) const override;
    std::vector<KeyValue> scan_range(const KeyRangeEnt&) const override;
    void scan_range_into(const KeyRangeEnt&,std::vector<KeyValue>&) const override;
    std::size_t size() const override;
    void prepare_thread(std::size_t,std::size_t) override;
    bool healthy() const override;
    bool validate() const;
    void wait_synced() const;
    GriffinDiagnostics diagnostics() const;
    // Caller must quiesce transaction workers before resetting the window.
    void reset_diagnostics();
private:
    friend struct BTreeGriffinTestPeer;
    std::unique_ptr<Impl> impl_;
};
} // namespace rrl
