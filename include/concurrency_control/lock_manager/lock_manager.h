#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "common/range.h"
#include "common/types.h"
#include "concurrency_control/lock_manager/mode_conversion.h"
#include "concurrency_control/lock_manager/range_batch.h"

namespace rrl {

// Lightweight, no-wait range lock table. Locks are copied into every logical
// key shard touched by an interval, so disjoint intervals do not serialize on
// one process-wide mutex. Shard copies are an index detail; public counts and
// snapshots deduplicate them.
class IRangeLockManager {
public:
    virtual ~IRangeLockManager() = default;
    virtual RC lock(txnid_t txn_id, LockMode mode, const KeyRangeEnt& range,
                    LockKind kind = LockKind::Predicate,
                    std::vector<txnid_t>* conflicts = nullptr) = 0;
    virtual RC unlock(txnid_t txn_id, const KeyRangeEnt& range,
                      LockKind kind = LockKind::Predicate) = 0;
    virtual RC unlock_all(txnid_t txn_id) = 0;
    virtual std::size_t get_lock_count(txnid_t txn_id = 0) const = 0;
};

constexpr std::size_t kLocalLockShards = 16;

class LockManager : public IRangeLockManager, public ILockModeConversion {
public:
    RC lock(txnid_t txn_id, LockMode mode, const KeyRangeEnt& range,
            LockKind kind = LockKind::Predicate,
            std::vector<txnid_t>* conflicts = nullptr) override;

    RC convert_lock(txnid_t,LockMode,const KeyRangeEnt&,LockKind,std::vector<txnid_t>* = nullptr) override;
    RC unlock(txnid_t txn_id, const KeyRangeEnt& range,
              LockKind kind = LockKind::Predicate) override;
    RC unlock_all(txnid_t txn_id) override;

    std::size_t get_lock_count(txnid_t txn_id = 0) const override;
    bool detect_conflict(const RangeLock& request) const;
    std::vector<txnid_t> conflicting_txns(const RangeLock& request) const;
    std::vector<RangeLock> snapshot() const;
    void set_bucket_width(std::uint64_t width);
    // Canonical boundary-name sharding. Off by default for callers that keep
    // the legacy interval-split geometry; composite-range runners enable it.
    void set_named_sharding(bool enabled) { named_sharding_ = enabled; }
    bool named_sharding() const { return named_sharding_; }
    // Opt-in flat named-lock table for Lomet/Graefe read/update units.
    void set_named_fast_path(bool enabled) { named_fast_path_ = enabled; }
    bool named_fast_path() const { return named_fast_path_; }
    std::uint64_t shard_hits() const { return shard_hits_.load(std::memory_order_relaxed); }
    std::uint64_t shard_mutex_acquires() const {
        return shard_mutex_acquires_.load(std::memory_order_relaxed);
    }
    std::uint64_t named_lock_calls() const {
        return named_lock_calls_.load(std::memory_order_relaxed);
    }
    std::uint64_t named_shard_mutex_acquires() const {
        return named_shard_mutex_acquires_.load(std::memory_order_relaxed);
    }
    void reset_shard_diagnostics() {
        shard_hits_.store(0, std::memory_order_relaxed);
        shard_mutex_acquires_.store(0, std::memory_order_relaxed);
        named_lock_calls_.store(0, std::memory_order_relaxed);
        named_shard_mutex_acquires_.store(0, std::memory_order_relaxed);
    }

    // Batch path for the opt-in fast manager. It only accepts fully named
    // Lomet/Graefe read/update batches; insert/delete keep the legacy path.
    RC lock_named_batch(txnid_t, LockMode, const std::vector<KeyRangeEnt>&,
                        LockKind, std::vector<txnid_t>* conflicts = nullptr);

private:
    // Bucket index over *currently held* named locks only. The bucket count is
    // a function of concurrency, never of the key space: nodes are recycled as
    // soon as the last holder releases, so neither memory nor lookup cost grows
    // with `keys`.
    static constexpr std::size_t kNamedBuckets = 1024;
    static constexpr std::size_t kNamedChunk = 128;
    struct NamedNode {
        idx_key_t name{0};
        txnid_t txn_id{0};
        LockMode mode{LockMode::S};
        LockKind kind{LockKind::Predicate};
        KeyRangeEnt range{};
        std::uint32_t bucket_next{0};  // node id + 1, 0 terminates
        std::uint32_t all_prev{0};     // shard-wide list of live named nodes
        std::uint32_t all_next{0};
        std::uint32_t txn_next{0};     // per-transaction intrusive list
        std::uint32_t next_free{0};    // free-list link, node id + 1
        std::uint16_t shard{0};
        bool released{false};
    };
    struct Shard {
        mutable std::mutex mutex;
        // Exact point locks are indexed by key so record/point requests do
        // not scan unrelated locks. Non-point intervals retain a compact
        // vector because overlap checks still need their interval semantics.
        std::map<idx_key_t, std::vector<RangeLock>> point_locks;
        std::vector<RangeLock> range_locks;
        // Named fast table: fixed bucket array plus a recycled node pool.
        // std::deque keeps node addresses stable while the pool grows, so a
        // thread holding only its own shard mutex can follow a node pointer.
        std::vector<std::uint32_t> buckets;
        std::deque<NamedNode> nodes;
        std::uint32_t free_head{0};  // node id + 1
        std::uint32_t all_head{0};   // node id + 1
    };
    // Per-transaction accounting: a shard bitmask plus one chain head per
    // shard. Node ids stay shard-local, and release is O(#locks).
    struct TxnRecord {
        std::uint32_t shard_mask{0};
        std::array<std::uint32_t, kLocalLockShards> named_head{};
    };

    std::vector<std::size_t> shard_ids(const KeyRangeEnt& range) const;
    std::vector<std::size_t> shard_ids(const KeyRangeEnt& range,
                                        LockKind kind, LockMode mode) const;
    std::size_t shard_for_key(idx_key_t key) const;
    bool uses_named_shard(const KeyRangeEnt& range) const {
        return named_sharding_ && range.has_name;
    }
    void remember_shards(txnid_t txn_id, const std::vector<std::size_t>& ids) const;
    std::vector<std::size_t> tracked_shards(txnid_t txn_id) const;
    void forget_shard(txnid_t txn_id, std::size_t shard) const;
    void forget_txn(txnid_t txn_id) const;
    static bool same_range(const KeyRangeEnt& lhs, const KeyRangeEnt& rhs);
    static bool same_lock(const RangeLock& lhs, const RangeLock& rhs);
    static std::size_t named_bucket(idx_key_t name);
    static void link_named(Shard& shard, std::uint32_t id);
    static void unlink_named(Shard& shard, std::uint32_t id);
    std::uint32_t alloc_named_node(Shard& shard, std::size_t shard_id);
    static void free_named_node(Shard& shard, std::uint32_t id);
    static std::uint32_t find_named_id(Shard& shard, idx_key_t name, txnid_t txn,
                                       LockKind kind, const KeyRangeEnt& range);
    void remember_named(txnid_t txn_id, const std::uint8_t* owners,
                        const std::uint32_t* ids, std::size_t count, std::uint32_t mask);
    bool named_eligible(const KeyRangeEnt& range, LockKind kind, LockMode mode) const;
    static void combine_named(Shard& shard, idx_key_t name, RangeLock& request);
    static void conflict_named(const Shard& shard, idx_key_t name, const RangeLock& request,
                               std::vector<txnid_t>* conflicts, bool& blocked);
    void combine_legacy(const Shard& shard, RangeLock& request);
    void conflict_legacy(const Shard& shard, const RangeLock& request,
                         std::vector<txnid_t>* conflicts, bool& blocked);
    static void add_conflict(std::vector<txnid_t>* conflicts, txnid_t txn, bool& blocked);
    static void insert_legacy(Shard& shard, const RangeLock& request);
    RC lock_named_single(txnid_t, LockMode, const KeyRangeEnt&, LockKind,
                         std::vector<txnid_t>* conflicts);
    void remember_shards(txnid_t txn_id, const std::size_t* ids, std::size_t count) const;
    std::array<Shard, kLocalLockShards> shards_;
    std::uint64_t bucket_width_{64};
    bool named_sharding_{false};
    bool named_fast_path_{false};
    std::atomic<std::uint64_t> shard_hits_{0}, shard_mutex_acquires_{0};
    std::atomic<std::uint64_t> named_lock_calls_{0}, named_shard_mutex_acquires_{0};
    struct alignas(64) TxnPartition {
        std::mutex mutex;
        std::unordered_map<txnid_t, TxnRecord> records;
    };
    mutable std::array<TxnPartition, kLocalLockShards> txn_partitions_;
};

// Opt-in fast manager used by the Kimura runner. LocalNativePolicyClient
// discovers IRangeLockBatch through dynamic_cast, so only this subclass
// changes the batch path; plain LockManager keeps the legacy per-range path.
class NamedFastLockManager final : public LockManager, public IRangeLockBatch {
public:
    NamedFastLockManager() { set_named_fast_path(true); }
    RC lock_batch(txnid_t txn_id, LockMode mode,
                  const std::vector<KeyRangeEnt>& ranges, LockKind kind,
                  std::vector<txnid_t>* conflicts = nullptr) override {
        return lock_named_batch(txn_id, mode, ranges, kind, conflicts);
    }
};

// Compatibility facade for deneva code that uses KeyXidCache's method names.
class KeyXidCache {
public:
    void init() {}

    RC addReadXidWithMutex(idx_key_t start, idx_key_t end, txnid_t txn,
                           std::int32_t isolation);
    std::vector<txnid_t> addWriteXidWithMutex(idx_key_t start, idx_key_t end,
                                              txnid_t txn,
                                              std::int32_t isolation,
                                              bool is_delete);
    RC removeReadXidWithMutex(idx_key_t start, idx_key_t end, txnid_t txn,
                              std::int32_t isolation);
    RC removeWriteXidWithMutex(idx_key_t start, idx_key_t end, txnid_t txn,
                               std::int32_t isolation);

    std::vector<txnid_t> getReadXid(idx_key_t start, idx_key_t end,
                                    bool is_delete) const;
    std::vector<txnid_t> getWriteXid(idx_key_t start, idx_key_t end,
                                     bool is_delete) const;
    std::size_t getKeyXidSize() const { return manager_.get_lock_count(); }

    LockManager& manager() { return manager_; }
    const LockManager& manager() const { return manager_; }

private:
    static KeyRangeEnt deneva_range(idx_key_t start, idx_key_t end);
    LockManager manager_;
};

}  // namespace rrl
