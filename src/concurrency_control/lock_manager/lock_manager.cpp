#include "concurrency_control/lock_manager/lock_manager.h"

#include <algorithm>

namespace rrl {
namespace {

std::vector<std::size_t> all_shards() {
    std::vector<std::size_t> ids(kLocalLockShards);
    for (std::size_t i = 0; i < ids.size(); ++i) ids[i] = i;
    return ids;
}

}  // namespace

bool LockManager::same_range(const KeyRangeEnt& lhs, const KeyRangeEnt& rhs) {
    return lhs.StartKey == rhs.StartKey && lhs.EndKey == rhs.EndKey &&
           lhs.name_key == rhs.name_key && lhs.has_name == rhs.has_name &&
           lhs.has_start == rhs.has_start && lhs.has_end == rhs.has_end &&
           lhs.start_bound == rhs.start_bound && lhs.end_bound == rhs.end_bound;
}

bool LockManager::same_lock(const RangeLock& lhs, const RangeLock& rhs) {
    return lhs.txn_id == rhs.txn_id && lhs.mode == rhs.mode && lhs.kind == rhs.kind &&
           same_range(lhs.range, rhs.range);
}

void LockManager::set_bucket_width(std::uint64_t width) {
    if (width != 0) bucket_width_ = width;
}

std::size_t LockManager::shard_for_key(idx_key_t key) const {
    return static_cast<std::size_t>((key / bucket_width_) % kLocalLockShards);
}

std::vector<std::size_t> LockManager::shard_ids(const KeyRangeEnt& range,
                                                  LockKind kind, LockMode mode) const {
    // Lomet insert/delete intention ranges may overlap a KRL with a different
    // upper name. Keep them visible in every shard so a later named scan still
    // detects them. This is the only named-safety exception.
    if (kind == LockKind::LometKeyRange) {
        const auto parts = lomet_mode_parts(mode);
        if (parts.range == LometRangeMode::IIn || parts.range == LometRangeMode::ID ||
            parts.range == LometRangeMode::X) return all_shards();
    }
    // A canonical boundary name pins the resource to one shard. Inserts and
    // deletes deliberately carry no name (see key_plan), so their full-range
    // conflict checks still visit every shard.
    if (uses_named_shard(range)) return {shard_for_key(range.name_key)};
    // Hierarchical intention locks describe the logical root. They need one
    // metadata shard; their compatibility with descendant locks is handled by
    // RangeLock::conflicts, so copying them to every shard only adds mutex
    // traffic.
    if (kind == LockKind::Node && range.is_unbounded() &&
        lock_mode_is_intent(mode)) return {0};
    return shard_ids(range);
}

void LockManager::remember_shards(txnid_t txn_id,
                                   const std::vector<std::size_t>& ids) const {
    remember_shards(txn_id, ids.data(), ids.size());
}

void LockManager::remember_shards(txnid_t txn_id, const std::size_t* ids,
                                  std::size_t count) const {
    if (!count) return;
    std::uint32_t mask = 0;
    for (std::size_t i = 0; i < count; ++i) mask |= 1u << ids[i];
    auto& partition = txn_partitions_[txn_id % txn_partitions_.size()];
    std::lock_guard<std::mutex> guard(partition.mutex);
    partition.records[txn_id].shard_mask |= mask;
}

std::vector<std::size_t> LockManager::tracked_shards(txnid_t txn_id) const {
    std::uint32_t mask = 0;
    {
        auto& partition = txn_partitions_[txn_id % txn_partitions_.size()];
        std::lock_guard<std::mutex> guard(partition.mutex);
        const auto it = partition.records.find(txn_id);
        if (it != partition.records.end()) mask = it->second.shard_mask;
    }
    std::vector<std::size_t> ids;
    for (std::size_t i = 0; i < kLocalLockShards; ++i)
        if (mask & (1u << i)) ids.push_back(i);
    return ids;
}

void LockManager::forget_shard(txnid_t txn_id, std::size_t shard) const {
    auto& partition = txn_partitions_[txn_id % txn_partitions_.size()];
    std::lock_guard<std::mutex> guard(partition.mutex);
    const auto it = partition.records.find(txn_id);
    if (it == partition.records.end()) return;
    it->second.shard_mask &= ~(1u << shard);
    // The record is the only handle on the transaction's named chains, so it
    // may only be dropped once every shard chain is empty as well.
    bool empty = it->second.shard_mask == 0;
    if (empty)
        for (std::size_t i = 0; i < kLocalLockShards; ++i)
            if (it->second.named_head[i] != 0) { empty = false; break; }
    if (empty) partition.records.erase(it);
}

void LockManager::forget_txn(txnid_t txn_id) const {
    auto& partition = txn_partitions_[txn_id % txn_partitions_.size()];
    std::lock_guard<std::mutex> guard(partition.mutex);
    partition.records.erase(txn_id);
}

std::vector<std::size_t> LockManager::shard_ids(const KeyRangeEnt& range) const {
    if (uses_named_shard(range)) return {shard_for_key(range.name_key)};
    if (!range.has_start || !range.has_end) return all_shards();
    const std::uint64_t first = range.StartKey / bucket_width_;
    std::uint64_t last = range.EndKey / bucket_width_;
    if (range.end_bound == Bound::Open && range.EndKey != 0 &&
        range.EndKey % bucket_width_ == 0) {
        --last;
    }
    if (last < first || last - first + 1 >= kLocalLockShards) return all_shards();
    std::vector<std::size_t> ids;
    for (std::uint64_t bucket = first;; ++bucket) {
        const auto shard = static_cast<std::size_t>(bucket % kLocalLockShards);
        if (std::find(ids.begin(), ids.end(), shard) == ids.end()) ids.push_back(shard);
        if (bucket == last) break;
    }
    std::sort(ids.begin(), ids.end());
    return ids;
}

namespace {

bool is_point_range(const KeyRangeEnt& range) {
    return range.has_start && range.has_end && range.StartKey == range.EndKey &&
           range.start_bound == Bound::Closed && range.end_bound == Bound::Closed;
}

}  // namespace

std::size_t LockManager::named_bucket(idx_key_t name) {
    return static_cast<std::size_t>(
        ((name * 11400714819323198485ULL) >> 54u) & (kNamedBuckets - 1));
}

void LockManager::link_named(Shard& shard, std::uint32_t id) {
    if (shard.buckets.empty()) shard.buckets.assign(kNamedBuckets, 0);
    NamedNode& node = shard.nodes[id - 1];
    const std::size_t bucket = named_bucket(node.name);
    node.bucket_next = shard.buckets[bucket];
    shard.buckets[bucket] = id;
    node.all_prev = 0;
    node.all_next = shard.all_head;
    if (shard.all_head) shard.nodes[shard.all_head - 1].all_prev = id;
    shard.all_head = id;
    node.released = false;
}

void LockManager::unlink_named(Shard& shard, std::uint32_t id) {
    NamedNode& node = shard.nodes[id - 1];
    std::uint32_t* link = &shard.buckets[named_bucket(node.name)];
    while (*link && *link != id) link = &shard.nodes[*link - 1].bucket_next;
    if (*link == id) *link = node.bucket_next;
    if (node.all_prev) shard.nodes[node.all_prev - 1].all_next = node.all_next;
    else shard.all_head = node.all_next;
    if (node.all_next) shard.nodes[node.all_next - 1].all_prev = node.all_prev;
    node.bucket_next = node.all_prev = node.all_next = 0;
}

bool LockManager::named_eligible(const KeyRangeEnt& range, LockKind kind, LockMode mode) const {
    if (!named_fast_path_ || !range.has_name) return false;
    if (kind != LockKind::LometKeyRange && kind != LockKind::GraefeKeyRange) return false;
    if (kind == LockKind::LometKeyRange) {
        const auto parts = lomet_mode_parts(mode);
        // Insert/delete intention ranges stay one the legacy all-shard path.
        if (parts.range == LometRangeMode::IIn || parts.range == LometRangeMode::ID ||
            parts.range == LometRangeMode::X) return false;
    }
    return true;
}

void LockManager::add_conflict(std::vector<txnid_t>* conflicts, txnid_t txn, bool& blocked) {
    blocked = true;
    if (!conflicts) return;
    if (std::find(conflicts->begin(), conflicts->end(), txn) == conflicts->end())
        conflicts->push_back(txn);
}

void LockManager::combine_named(Shard& shard, idx_key_t name, RangeLock& request) {
    if (shard.buckets.empty()) return;
    for (std::uint32_t id = shard.buckets[named_bucket(name)]; id;
         id = shard.nodes[id - 1].bucket_next) {
        const NamedNode& held = shard.nodes[id - 1];
        if (held.name != name || held.txn_id != request.txn_id || held.kind != request.kind)
            continue;
        if (!same_range(held.range, request.range)) continue;
        request.mode = lock_mode_join_for_kind(request.mode, held.mode, request.kind);
    }
}

void LockManager::conflict_named(const Shard& shard, idx_key_t name, const RangeLock& request,
                                 std::vector<txnid_t>* conflicts, bool& blocked) {
    if (shard.buckets.empty()) return;
    for (std::uint32_t id = shard.buckets[named_bucket(name)]; id;
         id = shard.nodes[id - 1].bucket_next) {
        const NamedNode& held = shard.nodes[id - 1];
        if (held.name != name || held.txn_id == request.txn_id) continue;
        if (request.conflicts(RangeLock{held.txn_id, held.mode, held.kind, held.range}))
            add_conflict(conflicts, held.txn_id, blocked);
    }
}

void LockManager::combine_legacy(const Shard& shard, RangeLock& request) {
    auto combine = [&](const RangeLock& held) {
        if (held.txn_id == request.txn_id && held.kind == request.kind &&
            same_range(held.range, request.range))
            request.mode = lock_mode_join_for_kind(request.mode, held.mode, request.kind);
    };
    for (const auto& entry : shard.point_locks)
        for (const auto& held : entry.second) combine(held);
    for (const auto& held : shard.range_locks) combine(held);
}

void LockManager::conflict_legacy(const Shard& shard, const RangeLock& request,
                                  std::vector<txnid_t>* conflicts, bool& blocked) {
    auto inspect = [&](const RangeLock& held) {
        if (request.conflicts(held)) add_conflict(conflicts, held.txn_id, blocked);
    };
    for (const auto& entry : shard.point_locks)
        for (const auto& held : entry.second) inspect(held);
    for (const auto& held : shard.range_locks) inspect(held);
}

std::uint32_t LockManager::alloc_named_node(Shard& shard, std::size_t shard_id) {
    if (shard.free_head == 0) {
        const std::size_t base = shard.nodes.size();
        shard.nodes.resize(base + kNamedChunk);
        for (std::size_t i = kNamedChunk; i-- > 0;) {
            NamedNode& node = shard.nodes[base + i];
            node = NamedNode{};
            node.shard = static_cast<std::uint16_t>(shard_id);
            node.next_free = shard.free_head;
            shard.free_head = static_cast<std::uint32_t>(base + i + 1);
        }
    }
    const std::uint32_t id = shard.free_head;
    NamedNode& node = shard.nodes[id - 1];
    shard.free_head = node.next_free;
    node = NamedNode{};
    node.shard = static_cast<std::uint16_t>(shard_id);
    return id;
}

void LockManager::free_named_node(Shard& shard, std::uint32_t id) {
    NamedNode& node = shard.nodes[id - 1];
    node.next_free = shard.free_head;
    shard.free_head = id;
}

std::uint32_t LockManager::find_named_id(Shard& shard, idx_key_t name, txnid_t txn,
                                         LockKind kind, const KeyRangeEnt& range) {
    if (shard.buckets.empty()) return 0;
    for (std::uint32_t id = shard.buckets[named_bucket(name)]; id;
         id = shard.nodes[id - 1].bucket_next) {
        const NamedNode& held = shard.nodes[id - 1];
        if (held.name == name && held.txn_id == txn && held.kind == kind &&
            same_range(held.range, range)) return id;
    }
    return 0;
}

void LockManager::remember_named(txnid_t txn_id, const std::uint8_t* owners,
                                 const std::uint32_t* ids, std::size_t count) {
    if (!count) return;
    auto& partition = txn_partitions_[txn_id % txn_partitions_.size()];
    std::lock_guard<std::mutex> guard(partition.mutex);
    auto& record = partition.records[txn_id];
    for (std::size_t i = 0; i < count; ++i) {
        const std::size_t owner = owners[i];
        NamedNode& node = shards_[owner].nodes[ids[i] - 1];
        node.txn_next = record.named_head[owner];
        record.named_head[owner] = ids[i];
    }
}

void LockManager::insert_legacy(Shard& shard, const RangeLock& request) {
    if (is_point_range(request.range)) {
        auto& table = shard.point_locks[request.range.StartKey];
        auto it = std::find_if(table.begin(), table.end(), [&](const RangeLock& held) {
            return held.txn_id == request.txn_id && held.kind == request.kind &&
                   same_range(held.range, request.range);
        });
        if (it != table.end()) it->mode = lock_mode_join_for_kind(it->mode, request.mode, request.kind);
        else table.push_back(request);
        return;
    }
    auto it = std::find_if(shard.range_locks.begin(), shard.range_locks.end(),
        [&](const RangeLock& held) {
            return held.txn_id == request.txn_id && held.kind == request.kind &&
                   same_range(held.range, request.range);
        });
    if (it != shard.range_locks.end())
        it->mode = lock_mode_join_for_kind(it->mode, request.mode, request.kind);
    else shard.range_locks.push_back(request);
}

RC LockManager::lock_named_single(txnid_t txn_id, LockMode mode, const KeyRangeEnt& range,
                                  LockKind kind, std::vector<txnid_t>* conflicts) {
    const auto id = shard_for_key(range.name_key);
    RangeLock request{txn_id, mode, kind, range};
    bool blocked = false;
    std::uint32_t fresh = 0;
    {
        std::lock_guard<std::mutex> guard(shards_[id].mutex);
        shard_mutex_acquires_.fetch_add(1, std::memory_order_relaxed);
        named_shard_mutex_acquires_.fetch_add(1, std::memory_order_relaxed);
        combine_named(shards_[id], range.name_key, request);
        combine_legacy(shards_[id], request);
        conflict_named(shards_[id], range.name_key, request, conflicts, blocked);
        conflict_legacy(shards_[id], request, conflicts, blocked);
        if (blocked) return AbortConflict;
        const std::uint32_t existing =
            find_named_id(shards_[id], range.name_key, txn_id, kind, range);
        if (existing) {
            NamedNode& held = shards_[id].nodes[existing - 1];
            held.mode = lock_mode_join_for_kind(held.mode, request.mode, kind);
        } else {
            fresh = alloc_named_node(shards_[id], id);
            NamedNode& node = shards_[id].nodes[fresh - 1];
            node.name = range.name_key;
            node.txn_id = txn_id;
            node.mode = request.mode;
            node.kind = kind;
            node.range = range;
            link_named(shards_[id], fresh);
        }
        named_lock_calls_.fetch_add(1, std::memory_order_relaxed);
        shard_hits_.fetch_add(1, std::memory_order_relaxed);
        if (fresh) {
            const std::uint8_t owner = static_cast<std::uint8_t>(id);
            remember_named(txn_id, &owner, &fresh, 1);
        }
    }
    const std::size_t ids[1] = {id};
    remember_shards(txn_id, ids, 1);
    return RCOK;
}

RC LockManager::lock_named_batch(txnid_t txn_id, LockMode mode,
                                 const std::vector<KeyRangeEnt>& ranges, LockKind kind,
                                 std::vector<txnid_t>* conflicts) {
    if (ranges.empty()) return RCOK;
    for (const auto& range : ranges)
        if (!named_eligible(range, kind, mode)) return ERROR;

    std::uint32_t mask = 0;
    for (const auto& range : ranges) mask |= 1u << shard_for_key(range.name_key);
    std::array<std::unique_lock<std::mutex>, kLocalLockShards> guards;
    std::array<std::size_t, kLocalLockShards> involved{};
    std::size_t involved_count = 0;
    for (std::size_t id = 0; id < kLocalLockShards; ++id) {
        if (!(mask & (1u << id))) continue;
        guards[id] = std::unique_lock<std::mutex>(shards_[id].mutex);
        involved[involved_count++] = id;
    }
    shard_mutex_acquires_.fetch_add(involved_count, std::memory_order_relaxed);
    named_shard_mutex_acquires_.fetch_add(involved_count, std::memory_order_relaxed);

    constexpr std::size_t kInlineModes = 256;
    std::array<LockMode, kInlineModes> inline_modes{};
    std::vector<LockMode> heap_modes;
    LockMode* modes = nullptr;
    if (ranges.size() <= kInlineModes) {
        for (std::size_t i = 0; i < ranges.size(); ++i) inline_modes[i] = mode;
        modes = inline_modes.data();
    } else {
        heap_modes.assign(ranges.size(), mode);
        modes = heap_modes.data();
    }

    bool blocked = false;
    for (std::size_t i = 0; i < ranges.size(); ++i) {
        const auto& range = ranges[i];
        const auto id = shard_for_key(range.name_key);
        RangeLock request{txn_id, modes[i], kind, range};
        combine_named(shards_[id], range.name_key, request);
        combine_legacy(shards_[id], request);
        conflict_named(shards_[id], range.name_key, request, conflicts, blocked);
        conflict_legacy(shards_[id], request, conflicts, blocked);
        modes[i] = request.mode;
    }
    if (blocked) return AbortConflict;

    // New nodes are queued and threaded onto the per-transaction chain only
    // after the shard mutexes drop: the global record mutex is never nested
    // inside a shard mutex, so the two can never form a deadlock cycle.
    static thread_local std::vector<std::uint32_t> fresh_ids;
    static thread_local std::vector<std::uint8_t> fresh_owners;
    fresh_ids.clear();
    fresh_owners.clear();
    for (std::size_t i = 0; i < ranges.size(); ++i) {
        const auto& range = ranges[i];
        const auto id = shard_for_key(range.name_key);
        const std::uint32_t existing =
            find_named_id(shards_[id], range.name_key, txn_id, kind, range);
        if (existing) {
            NamedNode& held = shards_[id].nodes[existing - 1];
            held.mode = lock_mode_join_for_kind(held.mode, modes[i], kind);
            continue;
        }
        const std::uint32_t node_id = alloc_named_node(shards_[id], id);
        NamedNode& node = shards_[id].nodes[node_id - 1];
        node.name = range.name_key;
        node.txn_id = txn_id;
        node.mode = modes[i];
        node.kind = kind;
        node.range = range;
        link_named(shards_[id], node_id);
        fresh_ids.push_back(node_id);
        fresh_owners.push_back(static_cast<std::uint8_t>(id));
    }
    named_lock_calls_.fetch_add(ranges.size(), std::memory_order_relaxed);
    shard_hits_.fetch_add(ranges.size(), std::memory_order_relaxed);
    remember_named(txn_id, fresh_owners.data(), fresh_ids.data(), fresh_ids.size());
    for (auto& guard : guards)
        if (guard.owns_lock()) guard.unlock();
    remember_shards(txn_id, involved.data(), involved_count);
    return RCOK;
}

RC LockManager::lock(txnid_t txn_id, LockMode mode, const KeyRangeEnt& range,
                     LockKind kind, std::vector<txnid_t>* conflicts) {
    if (!txn_id || !valid_lock_mode_for_kind(mode,kind) || kind>LockKind::GraefeKeyRange ||
        range.empty() || !range.valid() || !valid_precision_request(mode,kind,range)) return ERROR;
    if (conflicts) conflicts->clear();
    if (named_eligible(range, kind, mode)) return lock_named_single(txn_id, mode, range, kind, conflicts);
    const auto ids = shard_ids(range, kind, mode);
    shard_mutex_acquires_.fetch_add(ids.size(), std::memory_order_relaxed);
    if (uses_named_shard(range) && ids.size() == 1)
        shard_hits_.fetch_add(1, std::memory_order_relaxed);
    std::vector<std::unique_lock<std::mutex>> guards;
    guards.reserve(ids.size());
    for (const auto id : ids) guards.emplace_back(shards_[id].mutex);

    RangeLock request{txn_id, mode, kind, range};
    for (const auto id : ids) {
        const auto& shard = shards_[id];
        auto combine = [&](const RangeLock& held) {
            if (held.txn_id == txn_id && held.kind == kind && same_range(held.range, range))
                request.mode = lock_mode_join_for_kind(request.mode, held.mode, kind);
        };
        if (is_point_range(range)) {
            const auto it = shard.point_locks.find(range.StartKey);
            if (it != shard.point_locks.end()) for (const auto& held : it->second) combine(held);
        } else for (const auto& held : shard.range_locks) combine(held);
        if (named_fast_path_)
            for (std::uint32_t nid = shard.all_head; nid;
                 nid = shard.nodes[nid - 1].all_next) {
                const NamedNode& held = shard.nodes[nid - 1];
                if (held.released) continue;
                if (held.txn_id == txn_id && held.kind == kind && same_range(held.range, range))
                    request.mode = lock_mode_join_for_kind(request.mode, held.mode, kind);
            }
    }
    mode = request.mode;
    std::vector<txnid_t> found;
    auto inspect = [&](const RangeLock& held) {
        if (!request.conflicts(held)) return;
        if (std::find(found.begin(), found.end(), held.txn_id) == found.end())
            found.push_back(held.txn_id);
    };
    for (const auto id : ids) {
        const auto& shard = shards_[id];
        if (is_point_range(range)) {
            const auto it = shard.point_locks.find(range.StartKey);
            if (it != shard.point_locks.end())
                for (const auto& held : it->second) inspect(held);
        } else {
            auto it = range.has_start ? shard.point_locks.lower_bound(range.StartKey)
                                      : shard.point_locks.begin();
            for (; it != shard.point_locks.end(); ++it) {
                if (range.has_end && it->first > range.EndKey) break;
                for (const auto& held : it->second) inspect(held);
            }
        }
        for (const auto& held : shard.range_locks) inspect(held);
        if (named_fast_path_)
            for (std::uint32_t nid = shard.all_head; nid;
                 nid = shard.nodes[nid - 1].all_next) {
                const NamedNode& holder = shard.nodes[nid - 1];
                if (holder.released) continue;
                inspect({holder.txn_id, holder.mode, holder.kind, holder.range});
            }
    }
    if (conflicts) *conflicts = found;
    if (!found.empty()) return AbortConflict;

    for (const auto id : ids) {
        auto& shard = shards_[id];
        if (is_point_range(range)) {
            auto& table = shard.point_locks[range.StartKey];
            auto it = std::find_if(table.begin(), table.end(), [&](const RangeLock& held) {
                return held.txn_id == txn_id && held.kind == kind && same_range(held.range, range);
            });
            if (it != table.end()) it->mode = lock_mode_join_for_kind(it->mode, mode, kind);
            else table.push_back(request);
        } else {
            auto& table = shard.range_locks;
            auto it = std::find_if(table.begin(), table.end(), [&](const RangeLock& held) {
                return held.txn_id == txn_id && held.kind == kind && same_range(held.range, range);
            });
            if (it != table.end()) it->mode = lock_mode_join_for_kind(it->mode, mode, kind);
            else table.push_back(request);
        }
    }
    remember_shards(txn_id, ids);
    return RCOK;
}

RC LockManager::convert_lock(txnid_t txn_id,LockMode mode,const KeyRangeEnt& range,
                                 LockKind kind,std::vector<txnid_t>* conflicts) {
    if(!txn_id || !valid_lock_mode(mode) || kind!=LockKind::Node ||
       !range.has_start || !range.has_end || range.empty() || !range.valid())return ERROR;
    const auto ids=shard_ids(range);
    std::vector<std::unique_lock<std::mutex>> guards;guards.reserve(ids.size());
    for(auto id:ids)guards.emplace_back(shards_[id].mutex);
    if(conflicts)conflicts->clear();
    RangeLock request{txn_id,mode,kind,range};bool owned=false,blocked=false;
    for(auto id:ids) {
        const auto inspect=[&](const RangeLock& held) {
            if(held.txn_id==txn_id && held.kind==kind && same_range(held.range,range))owned=true;
            if(!request.conflicts(held))return;
            blocked=true;
            if(conflicts && std::find(conflicts->begin(),conflicts->end(),held.txn_id)==conflicts->end())conflicts->push_back(held.txn_id);
        };
        for(const auto& entry:shards_[id].point_locks)for(const auto& held:entry.second)inspect(held);
        for(const auto& held:shards_[id].range_locks)inspect(held);
    }
    if(!owned)return ERROR;
    if(blocked)return AbortConflict;
    for(auto id:ids) {
        auto replace=[&](RangeLock& held) {
            if(held.txn_id==txn_id && held.kind==kind && same_range(held.range,range))held.mode=mode;
        };
        for(auto& entry:shards_[id].point_locks)for(auto& held:entry.second)replace(held);
        for(auto& held:shards_[id].range_locks)replace(held);
    }
    return RCOK;
}

RC LockManager::unlock(txnid_t txn_id, const KeyRangeEnt& range, LockKind kind) {
    if (named_fast_path_ && range.has_name) {
        const auto id = shard_for_key(range.name_key);
        std::lock_guard<std::mutex> guard(shards_[id].mutex);
        const std::uint32_t node_id =
            find_named_id(shards_[id], range.name_key, txn_id, kind, range);
        if (node_id) {
            // Drop the holder now; unlock_all recycles the node when the
            // transaction ends, so the chain is never mutated here.
            unlink_named(shards_[id], node_id);
            shards_[id].nodes[node_id - 1].released = true;
            return RCOK;
        }
    }
    auto ids = tracked_shards(txn_id);
    if (ids.empty()) ids = shard_ids(range);
    bool removed = false;
    for (const auto id : ids) {
        bool shard_empty_for_txn = true;
        {
            std::lock_guard<std::mutex> guard(shards_[id].mutex);
            auto& shard = shards_[id];
            if (is_point_range(range)) {
                const auto it = shard.point_locks.find(range.StartKey);
                if (it != shard.point_locks.end()) {
                    const auto before = it->second.size();
                    it->second.erase(std::remove_if(it->second.begin(), it->second.end(), [&](const RangeLock& held) {
                        return held.txn_id == txn_id && held.kind == kind && same_range(held.range, range);
                    }), it->second.end());
                    removed = removed || it->second.size() != before;
                    if (it->second.empty()) shard.point_locks.erase(it);
                }
            } else {
                const auto before = shard.range_locks.size();
                shard.range_locks.erase(std::remove_if(shard.range_locks.begin(), shard.range_locks.end(), [&](const RangeLock& held) {
                    return held.txn_id == txn_id && held.kind == kind && same_range(held.range, range);
                }), shard.range_locks.end());
                removed = removed || shard.range_locks.size() != before;
            }
            for (const auto& entry : shard.point_locks)
                for (const auto& held : entry.second)
                    if (held.txn_id == txn_id) shard_empty_for_txn = false;
            if (shard_empty_for_txn)
                for (const auto& held : shard.range_locks)
                    if (held.txn_id == txn_id) shard_empty_for_txn = false;
        }
        if (shard_empty_for_txn) forget_shard(txn_id, id);
    }
    return removed ? RCOK : Abort;
}

RC LockManager::unlock_all(txnid_t txn_id) {
    std::uint32_t mask = 0;
    std::array<std::uint32_t, kLocalLockShards> heads{};
    {
        auto& partition = txn_partitions_[txn_id % txn_partitions_.size()];
        std::lock_guard<std::mutex> guard(partition.mutex);
        const auto it = partition.records.find(txn_id);
        if (it != partition.records.end()) {
            mask = it->second.shard_mask;
            heads = it->second.named_head;
            partition.records.erase(it);
        }
    }
    std::vector<std::size_t> ids;
    for (std::size_t i = 0; i < kLocalLockShards; ++i)
        if ((mask & (1u << i)) || heads[i] != 0) ids.push_back(i);
    if (ids.empty()) ids = all_shards();
    for (const auto id : ids) {
        std::lock_guard<std::mutex> guard(shards_[id].mutex);
        auto& shard = shards_[id];
        for (auto it = shard.point_locks.begin(); it != shard.point_locks.end();) {
            auto& table = it->second;
            table.erase(std::remove_if(table.begin(), table.end(), [&](const RangeLock& held) {
                return held.txn_id == txn_id;
            }), table.end());
            if (table.empty()) it = shard.point_locks.erase(it);
            else ++it;
        }
        shard.range_locks.erase(std::remove_if(shard.range_locks.begin(), shard.range_locks.end(), [&](const RangeLock& held) {
            return held.txn_id == txn_id;
        }), shard.range_locks.end());
        // Named holders: walk only this transaction's chain, then recycle.
        std::uint32_t node_id = heads[id];
        while (node_id) {
            NamedNode& node = shard.nodes[node_id - 1];
            const std::uint32_t next = node.txn_next;
            if (!node.released) unlink_named(shard, node_id);
            free_named_node(shard, node_id);
            node_id = next;
        }
    }
    return RCOK;
}

std::size_t LockManager::get_lock_count(txnid_t txn_id) const {
    auto ids = txn_id == 0 ? all_shards() : tracked_shards(txn_id);
    if (ids.empty()) ids = all_shards();
    std::vector<std::unique_lock<std::mutex>> guards;
    guards.reserve(ids.size());
    for (const auto id : ids) guards.emplace_back(shards_[id].mutex);
    std::vector<RangeLock> unique;
    auto add = [&](const RangeLock& lock) {
        if (txn_id != 0 && lock.txn_id != txn_id) return;
        if (std::find_if(unique.begin(), unique.end(), [&](const RangeLock& other) {
                return same_lock(lock, other);
            }) == unique.end()) unique.push_back(lock);
    };
    for (const auto id : ids) {
        const auto& shard = shards_[id];
        for (const auto& entry : shard.point_locks)
            for (const auto& lock : entry.second) add(lock);
        for (const auto& lock : shard.range_locks) add(lock);
        if (named_fast_path_)
            for (std::uint32_t nid = shard.all_head; nid;
                 nid = shard.nodes[nid - 1].all_next) {
                const NamedNode& node = shard.nodes[nid - 1];
                if (node.released) continue;
                add({node.txn_id, node.mode, node.kind, node.range});
            }
    }
    return unique.size();
}

bool LockManager::detect_conflict(const RangeLock& request) const {
    const auto ids = shard_ids(request.range, request.kind, request.mode);
    std::vector<std::unique_lock<std::mutex>> guards;
    guards.reserve(ids.size());
    for (const auto id : ids) guards.emplace_back(shards_[id].mutex);
    auto inspect = [&](const RangeLock& held) { return request.conflicts(held); };
    for (const auto id : ids) {
        const auto& shard = shards_[id];
        if (is_point_range(request.range)) {
            const auto it = shard.point_locks.find(request.range.StartKey);
            if (it != shard.point_locks.end())
                for (const auto& held : it->second) if (inspect(held)) return true;
        } else {
            auto it = request.range.has_start ? shard.point_locks.lower_bound(request.range.StartKey)
                                              : shard.point_locks.begin();
            for (; it != shard.point_locks.end(); ++it) {
                if (request.range.has_end && it->first > request.range.EndKey) break;
                for (const auto& held : it->second) if (inspect(held)) return true;
            }
        }
        for (const auto& held : shard.range_locks) if (inspect(held)) return true;
        if (named_fast_path_)
            for (std::uint32_t nid = shard.all_head; nid;
                 nid = shard.nodes[nid - 1].all_next) {
                const NamedNode& held = shard.nodes[nid - 1];
                if (held.released) continue;
                if (inspect({held.txn_id, held.mode, held.kind, held.range})) return true;
            }
    }
    return false;
}

std::vector<txnid_t> LockManager::conflicting_txns(const RangeLock& request) const {
    const auto ids = shard_ids(request.range, request.kind, request.mode);
    std::vector<std::unique_lock<std::mutex>> guards;
    guards.reserve(ids.size());
    for (const auto id : ids) guards.emplace_back(shards_[id].mutex);
    std::vector<txnid_t> result;
    auto inspect = [&](const RangeLock& held) {
        if (request.conflicts(held) &&
            std::find(result.begin(), result.end(), held.txn_id) == result.end())
            result.push_back(held.txn_id);
    };
    for (const auto id : ids) {
        const auto& shard = shards_[id];
        if (is_point_range(request.range)) {
            const auto it = shard.point_locks.find(request.range.StartKey);
            if (it != shard.point_locks.end()) for (const auto& held : it->second) inspect(held);
        } else {
            auto it = request.range.has_start ? shard.point_locks.lower_bound(request.range.StartKey)
                                              : shard.point_locks.begin();
            for (; it != shard.point_locks.end(); ++it) {
                if (request.range.has_end && it->first > request.range.EndKey) break;
                for (const auto& held : it->second) inspect(held);
            }
        }
        for (const auto& held : shard.range_locks) inspect(held);
        if (named_fast_path_)
            for (std::uint32_t nid = shard.all_head; nid;
                 nid = shard.nodes[nid - 1].all_next) {
                const NamedNode& held = shard.nodes[nid - 1];
                if (held.released) continue;
                inspect({held.txn_id, held.mode, held.kind, held.range});
            }
    }
    return result;
}

std::vector<RangeLock> LockManager::snapshot() const {
    const auto ids = all_shards();
    std::vector<std::unique_lock<std::mutex>> guards;
    guards.reserve(ids.size());
    for (const auto id : ids) guards.emplace_back(shards_[id].mutex);
    std::vector<RangeLock> result;
    auto add = [&](const RangeLock& lock) {
        if (std::find_if(result.begin(), result.end(), [&](const RangeLock& other) {
                return same_lock(lock, other);
            }) == result.end()) result.push_back(lock);
    };
    for (const auto id : ids) {
        const auto& shard = shards_[id];
        for (const auto& entry : shard.point_locks)
            for (const auto& lock : entry.second) add(lock);
        for (const auto& lock : shard.range_locks) add(lock);
        if (named_fast_path_)
            for (std::uint32_t nid = shard.all_head; nid;
                 nid = shard.nodes[nid - 1].all_next) {
                const NamedNode& node = shard.nodes[nid - 1];
                if (node.released) continue;
                add({node.txn_id, node.mode, node.kind, node.range});
            }
    }
    return result;
}

KeyRangeEnt KeyXidCache::deneva_range(idx_key_t start, idx_key_t end) {
    return KeyRangeEnt(start, end);
}

RC KeyXidCache::addReadXidWithMutex(idx_key_t start, idx_key_t end,
                                    txnid_t txn, std::int32_t isolation) {
    (void)isolation;
    return manager_.lock(txn, LockMode::S, deneva_range(start, end), LockKind::Predicate);
}

std::vector<txnid_t> KeyXidCache::addWriteXidWithMutex(
    idx_key_t start, idx_key_t end, txnid_t txn, std::int32_t isolation, bool is_delete) {
    (void)isolation; (void)is_delete;
    std::vector<txnid_t> conflicts;
    const auto range = deneva_range(start, end);
    if (manager_.lock(txn, LockMode::X, range, LockKind::Predicate, &conflicts) == RCOK)
        conflicts.clear();
    return conflicts;
}

RC KeyXidCache::removeReadXidWithMutex(idx_key_t start, idx_key_t end,
                                      txnid_t txn, std::int32_t isolation) {
    (void)isolation;
    return manager_.unlock(txn, deneva_range(start, end), LockKind::Predicate);
}

RC KeyXidCache::removeWriteXidWithMutex(idx_key_t start, idx_key_t end,
                                       txnid_t txn, std::int32_t isolation) {
    (void)isolation;
    return manager_.unlock(txn, deneva_range(start, end), LockKind::Predicate);
}

std::vector<txnid_t> KeyXidCache::getReadXid(idx_key_t start, idx_key_t end, bool is_delete) const {
    (void)is_delete;
    return manager_.conflicting_txns({0, LockMode::S, LockKind::Predicate,
                                      deneva_range(start, end)});
}

std::vector<txnid_t> KeyXidCache::getWriteXid(idx_key_t start, idx_key_t end, bool is_delete) const {
    (void)is_delete;
    return manager_.conflicting_txns({0, LockMode::X, LockKind::Predicate,
                                      deneva_range(start, end)});
}

}  // namespace rrl
