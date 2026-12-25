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
public:
    struct Rejections { uint64_t scan_writer{},writer_scan{},writer_writer{}; };
private:
    struct alignas(64) Slot {
        Rejections rejected{}; // owner-only, read at phase barriers
        std::atomic<unsigned> state{Idle};
        // One atomic snapshot of the high 32 bits of the interval or
        // extreme KVL names. An inverted span means RID only.
        static constexpr uint64_t no_names = uint64_t{UINT32_MAX} << 32;
        std::atomic<uint64_t> names{no_names};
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
    const bool filter_;
    const bool serialize_precision_;
    std::mutex admission_;
    std::unique_ptr<Slot[]> slots_;

    RC publish(txnid_t id, LockMode mode, const KeyRangeEnt* ranges,
               std::size_t n, LockKind kind, std::vector<txnid_t>* conflicts,
               bool leading_gap=false) {
        // Precision's one operation publishes either the scan predicate
        // or the existing fused point Lp+Lu. Both use RangeLock::conflicts.
        const bool precision = kind_ == LockKind::PrecisionPredicate;
        const bool write = precision && kind == LockKind::PrecisionWrite;
        const bool kvl=kind_==LockKind::NextKey;
        const bool rid=kvl && kind==LockKind::Record && mode==LockMode::X;
        if (!id || !n || (kind != kind_ && !rid && !write) || !valid_lock_mode_for_kind(mode, kind))
            return ERROR;
        if (precision && (n != 1 || ranges[0].empty() ||
                          !valid_precision_request(mode, kind, ranges[0]))) return ERROR;
        const bool scan = ((kvl || precision) && mode==LockMode::S) || mode == LockMode::LometS_N ||
            mode == LockMode::GraefeNS || mode == LockMode::GraefeS;
        if (kvl && !scan && !rid && mode!=LockMode::IX) return ERROR;
        if (!kvl && !precision && !scan && mode != LockMode::GraefeNX && mode != LockMode::GraefeXN &&
            mode != LockMode::LometIIn_N && mode != LockMode::LometIIn_X)
            return ERROR;
        for (std::size_t i = 0; i < n; ++i)
            if (!ranges[i].valid()) return ERROR;

        // Experimental Precision admission. Finish grant or withdrawal
        // before a peer publishes, so two incompatible proposals cannot
        // reject each other. No index access or transaction wait under
        // this mutex. Unlock still takes only the slot guard.
        std::unique_lock<std::mutex> admission(admission_, std::defer_lock);
        if (serialize_precision_) admission.lock();
        auto& mine = slots_[id % count_];
        const auto next = scan ? Scan : Insert;
        const auto prior = mine.state.load();
        if (prior != Idle && (precision || mine.owner != id || prior != next)) return ERROR;
        const auto old_size = mine.held.size();
        const auto low = mine.low, high = mine.high;
        const auto old_names = !precision && prior != Idle ? mine.names.load() : Slot::no_names;
        auto names = old_names;
        if (kvl && !rid) {
            auto lo = names >> 32, hi = names & UINT32_MAX;
            for (std::size_t j=0;j<n;++j) {
                const auto name = (ranges[j].has_start ? ranges[j].StartKey : UINT64_MAX) >> 32;
                lo = std::min(lo,name);
                hi = std::max(hi,name);
            }
            names = (lo << 32) | hi;
        }
        {
            std::lock_guard<std::mutex> lock(mine.guard);
            mine.owner = id;
            for (std::size_t i = 0; i < n; ++i)
                mine.append({id, leading_gap && i==0 ? LockMode::GraefeNS : mode, kind, ranges[i]});
            // Include both endpoints (even open ones) and every previous
            // component. Touching intervals still need the full mode matrix.
            if (!precision && !kvl)
                names = (uint64_t(mine.low >> 32) << 32) | (mine.high >> 32);
            // SC store before SC peer loads prevents two conflicting first
            // publications both observing Idle. Extensions also take guard.
            if (!precision) mine.names.store(names);
            mine.state.store(next);
        }
        bool blocked = false;
        for (std::size_t i = 0; i < count_; ++i) {
            auto& peer = slots_[i];
            if (&peer == &mine) continue;
            const auto seen = peer.state.load();
            if (seen == Idle || (scan && seen == Scan)) continue;
            if (kvl) {
                // RID and next-key never conflict, and IX/IX is compatible.
                // The snapshot may reject only disjoint names. A later
                // extension publishes before checking us in the reverse direction.
                if (rid && seen == Scan) continue;
                if (!scan && !rid && seen == Insert) continue;
            }
            if (filter_ && !precision && !rid) {
                const auto other = peer.names.load();
                if (other == Slot::no_names ||
                    (other >> 32) > (names & UINT32_MAX) ||
                    (names >> 32) > (other & UINT32_MAX)) continue;
            }
            std::lock_guard<std::mutex> lock(peer.guard);
            if (peer.held.empty() || (filter_ && (mine.high < peer.low || peer.high < mine.low)))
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
                    if(!blocked){
                        if(scan)++mine.rejected.scan_writer;
                        else if(peer.state.load()==Scan)++mine.rejected.writer_scan;
                        else ++mine.rejected.writer_writer;
                    }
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
        if (!precision) mine.names.store(old_names);
        mine.state.store(prior);
        return AbortConflict;
    }

public:
    StreamKeyLocks(std::size_t contexts, LockKind kind, std::size_t reserve, bool filter=true,
                   bool serialize_precision=false)
        : count_(contexts), kind_(kind), filter_(filter),
          serialize_precision_(serialize_precision), slots_(new Slot[contexts]) {
        if (serialize_precision && kind != LockKind::PrecisionPredicate)
            throw std::invalid_argument("serialized admission requires Precision");
        if (!contexts || (kind != LockKind::PrecisionPredicate && kind != LockKind::NextKey && kind != LockKind::LometKeyRange && kind != LockKind::GraefeKeyRange))
            throw std::invalid_argument("invalid stream key lock geometry");
        for (std::size_t i = 0; i < count_; ++i)
            slots_[i].held.reserve(reserve);
    }
    Rejections rejections() const {
        Rejections total;
        for(std::size_t i=0;i<count_;++i){
            const auto& x=slots_[i].rejected;
            total.scan_writer+=x.scan_writer;
            total.writer_scan+=x.writer_scan;
            total.writer_writer+=x.writer_writer;
        }
        return total;
    }
    RC lock(txnid_t id, LockMode mode, const KeyRangeEnt& r, LockKind kind,
            std::vector<txnid_t>* conflicts) override {
        return publish(id, mode, &r, 1, kind, conflicts);
    }
    RC lock_batch(txnid_t id, LockMode mode, const std::vector<KeyRangeEnt>& ranges,
                  LockKind kind, std::vector<txnid_t>* conflicts) override {
        return publish(id, mode, ranges.data(), ranges.size(), kind, conflicts);
    }
    // Publish NS on the leading gap and S on each following key/gap
    // unit in one slot. Keep their distinct modes in the held plan.
    RC lock_graefe_scan(txnid_t id, const std::vector<KeyRangeEnt>& ranges) {
        if (ranges.size()<2 || (ranges.front().has_start && ranges.front().start_bound!=Bound::Open)) return ERROR;
        return publish(id,LockMode::GraefeS,ranges.data(),ranges.size(),
                       LockKind::GraefeKeyRange,nullptr,true);
    }
    // Single-operation No-Wait KVL only. The caller holds the insertion
    // leaf exclusively through validation and publication. A reader which
    // acquires S after this check MUST re-read under the leaf latch. A
    // pessimistic split retry repeats the probe with its new latch set.
    RC instant_successor(txnid_t id,const KeyRangeEnt& name) {
        auto& s=slots_[id%count_];
        if(kind_!=LockKind::NextKey || !name.has_name || s.owner!=id ||
           s.held.size()!=2 || s.held[0].kind!=LockKind::Record ||
           s.held[1].kind!=LockKind::NextKey || s.held[1].mode!=LockMode::IX)
            return ERROR;
        const auto low=s.low,high=s.high,old=s.names.load();
        const auto rc=publish(id,LockMode::IX,&name,1,kind_,nullptr);
        if(rc!=RCOK)return rc;
        std::lock_guard<std::mutex> lock(s.guard);
        s.held.pop_back();
        s.low=low;s.high=high;s.names.store(old);
        return RCOK;
    }
    // The generic early release is KRL's instant intention.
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
