#pragma once
#include "concurrency_control/lock_manager/lock_manager.h"
#include <algorithm>
#include <memory>
#include <stdexcept>

namespace rrl {

// Standalone YCSB-E: one scan or one insert per transaction. Native local
// IDs are generation * contexts + slot. Only the owning client mutates a
// slot. Other clients inspect its plan under that slot's mutex alone.
class StreamKeyLocks final : public IRangeLockManager, public IRangeLockBatch {
    enum State : unsigned { Idle, Scan, Insert };
    struct alignas(64) Slot {
        std::atomic<unsigned> state{Idle};
        mutable std::mutex guard;
        txnid_t owner{};
        std::vector<RangeLock> held;
        idx_key_t low{}, high{};
        void append(const RangeLock& r) {
            const auto lo = r.range.has_start ? r.range.StartKey : 0;
            const auto hi = r.range.has_end ? r.range.EndKey : UINT64_MAX;
            low = held.empty() ? lo : std::min(low, lo);
            high = held.empty() ? hi : std::max(high, hi);
            held.push_back(r);
        }
    };
    const std::size_t count_;
    const LockKind kind_;
    std::unique_ptr<Slot[]> slots_;

    RC publish(txnid_t id, LockMode mode, const KeyRangeEnt* ranges,
               std::size_t n, LockKind kind, std::vector<txnid_t>* conflicts) {
        const bool kvl=kind_==LockKind::NextKey;
        const bool rid=kvl && kind==LockKind::Record && mode==LockMode::X;
        if (!id || !n || (kind != kind_ && !rid) || !valid_lock_mode_for_kind(mode, kind))
            return ERROR;
        const bool scan = (kvl && mode==LockMode::S) || mode == LockMode::LometS_N ||
            mode == LockMode::GraefeNS || mode == LockMode::GraefeS;
        if (kvl && !scan && !rid && mode!=LockMode::IX) return ERROR;
        if (!kvl && !scan && mode != LockMode::GraefeNX && mode != LockMode::GraefeXN &&
            mode != LockMode::LometIIn_N && mode != LockMode::LometIIn_X)
            return ERROR;
        for (std::size_t i = 0; i < n; ++i)
            if (!ranges[i].valid()) return ERROR;

        auto& mine = slots_[id % count_];
        const auto next = scan ? Scan : Insert;
        const auto prior = mine.state.load();
        if (prior != Idle && (mine.owner != id || prior != next)) return ERROR;
        const auto old_size = mine.held.size();
        const auto low = mine.low, high = mine.high;
        {
            std::lock_guard<std::mutex> lock(mine.guard);
            mine.owner = id;
            for (std::size_t i = 0; i < n; ++i)
                mine.append({id, mode, kind, ranges[i]});
            // SC store before SC peer loads prevents two conflicting first
            // publications both observing Idle. Extensions also take guard.
            mine.state.store(next);
        }
        bool blocked = false;
        for (std::size_t i = 0; i < count_; ++i) {
            auto& peer = slots_[i];
            if (&peer == &mine) continue;
            const auto seen = peer.state.load();
            if (seen == Idle || (scan && seen == Scan)) continue;
            std::lock_guard<std::mutex> lock(peer.guard);
            if (peer.held.empty() || mine.high < peer.low || peer.high < mine.low)
                continue;
            // The envelope only rejects disjoint pairs. Always use the
            // original component matrix for touching/overlapping resources.
            for (std::size_t j = old_size; j < mine.held.size(); ++j) {
                const auto& req = mine.held[j];
                if (std::any_of(peer.held.begin(), peer.held.end(),
                                [&](const RangeLock& r){ if(kvl) {
                                    // Separate RID, finite key and EOF namespaces.
                                    return req.kind==r.kind &&
                                        req.range.has_start==r.range.has_start &&
                                        (!r.range.has_start || req.range.StartKey==r.range.StartKey) &&
                                        lock_modes_conflict(req.mode,r.mode);
                                }
                                return req.conflicts(r); })) {
                    blocked = true;
                    if (conflicts) conflicts->push_back(peer.owner);
                    break;
                }
            }
            if (blocked && !conflicts) break;
        }
        if (!blocked) return RCOK;
        std::lock_guard<std::mutex> lock(mine.guard);
        mine.held.resize(old_size);
        mine.low = low;
        mine.high = high;
        if (!old_size) mine.owner = 0;
        mine.state.store(prior);
        return AbortConflict;
    }

public:
    StreamKeyLocks(std::size_t contexts, LockKind kind, std::size_t reserve)
        : count_(contexts), kind_(kind), slots_(new Slot[contexts]) {
        if (!contexts || (kind != LockKind::NextKey && kind != LockKind::LometKeyRange && kind != LockKind::GraefeKeyRange))
            throw std::invalid_argument("invalid stream key lock geometry");
        for (std::size_t i = 0; i < count_; ++i)
            slots_[i].held.reserve(reserve);
    }
    RC lock(txnid_t id, LockMode mode, const KeyRangeEnt& r, LockKind kind,
            std::vector<txnid_t>* conflicts) override {
        return publish(id, mode, &r, 1, kind, conflicts);
    }
    RC lock_batch(txnid_t id, LockMode mode, const std::vector<KeyRangeEnt>& ranges,
                  LockKind kind, std::vector<txnid_t>* conflicts) override {
        return publish(id, mode, ranges.data(), ranges.size(), kind, conflicts);
    }
    // The only early release in this workload is KRL's instant intention.
    RC unlock(txnid_t id, const KeyRangeEnt& r, LockKind kind) override {
        auto& s = slots_[id % count_];
        std::lock_guard<std::mutex> lock(s.guard);
        if (s.owner != id || s.held.size() != 1 || kind != kind_ ||
            s.held.front().mode != LockMode::LometIIn_N) return ERROR;
        const auto& held = s.held.front().range;
        if (r.has_start != held.has_start || r.has_end != held.has_end ||
            r.StartKey != held.StartKey || r.EndKey != held.EndKey ||
            r.start_bound != held.start_bound || r.end_bound != held.end_bound)
            return ERROR;
        s.held.clear();
        s.owner = 0;
        s.state.store(Idle);
        return RCOK;
    }
    RC unlock_all(txnid_t id) override {
        auto& s = slots_[id % count_];
        std::lock_guard<std::mutex> lock(s.guard);
        if (s.owner && s.owner != id) return ERROR;
        s.held.clear();
        s.owner = 0;
        s.state.store(Idle);
        return RCOK;
    }
    std::size_t get_lock_count(txnid_t id = 0) const override {
        std::size_t total = 0;
        for (std::size_t i = 0; i < count_; ++i) {
            const auto& s = slots_[i];
            std::lock_guard<std::mutex> lock(s.guard);
            if (!id || s.owner == id) total += s.held.size();
        }
        return total;
    }
};
} // namespace rrl
