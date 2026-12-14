#pragma once

#include <cstdint>
#include <limits>
#include <string>

#include "common/types.h"

namespace rrl {

enum class Bound : std::uint8_t { Open, Closed };

// A key interval with explicit endpoint presence and inclusiveness.
// The two-argument constructor preserves deneva's EndKey==0 point convention.
class KeyRangeEnt {
public:
    idx_key_t StartKey{0};
    idx_key_t EndKey{0};
    // Optional canonical boundary-key lock name used by the local sharded lock
    // table. It never changes RangeLock::conflicts; it only selects the shard.
    idx_key_t name_key{0};
    bool has_name{false};
    bool has_start{false};
    bool has_end{false};
    Bound start_bound{Bound::Closed};
    Bound end_bound{Bound::Open};

    KeyRangeEnt() = default;
    KeyRangeEnt(idx_key_t start, idx_key_t end)
        : StartKey(start), EndKey(end == 0 ? start : end), has_start(true), has_end(true),
          start_bound(Bound::Closed), end_bound(end == 0 ? Bound::Closed : Bound::Open) {}

    static KeyRangeEnt point(idx_key_t key) {
        KeyRangeEnt r; r.StartKey = key; r.EndKey = key; r.has_start = r.has_end = true;
        r.start_bound = Bound::Closed; r.end_bound = Bound::Closed; return r;
    }
    static KeyRangeEnt closed(idx_key_t start, idx_key_t end) {
        KeyRangeEnt r; r.StartKey = start; r.EndKey = end; r.has_start = r.has_end = true;
        r.start_bound = Bound::Closed; r.end_bound = Bound::Closed; return r;
    }
    static KeyRangeEnt half_open(idx_key_t start, idx_key_t end) {
        KeyRangeEnt r; r.StartKey = start; r.EndKey = end; r.has_start = r.has_end = true;
        r.start_bound = Bound::Closed; r.end_bound = Bound::Open; return r;
    }
    static KeyRangeEnt open(idx_key_t start, idx_key_t end) {
        KeyRangeEnt r; r.StartKey = start; r.EndKey = end; r.has_start = r.has_end = true;
        r.start_bound = Bound::Open; r.end_bound = Bound::Open; return r;
    }
    static KeyRangeEnt from_left(idx_key_t start, Bound bound = Bound::Closed) {
        KeyRangeEnt r; r.StartKey = start; r.has_start = true; r.start_bound = bound; return r;
    }
    static KeyRangeEnt to_right(idx_key_t end, Bound bound = Bound::Open) {
        KeyRangeEnt r; r.EndKey = end; r.has_end = true; r.end_bound = bound; return r;
    }
    static KeyRangeEnt unbounded() { return KeyRangeEnt(); }
    bool is_unbounded() const { return !has_start && !has_end; }

    bool valid() const {
        if (!has_start || !has_end) return true;
        if (StartKey < EndKey) return true;
        if (StartKey > EndKey) return false;
        return start_bound == Bound::Closed && end_bound == Bound::Closed;
    }
    bool empty() const {
        if (!valid()) return true;
        return has_start && has_end && StartKey == EndKey &&
               (start_bound == Bound::Open || end_bound == Bound::Open);
    }
    bool contains(idx_key_t key) const {
        if (empty()) return false;
        if (has_start && (key < StartKey || (key == StartKey && start_bound == Bound::Open))) return false;
        if (has_end && (key > EndKey || (key == EndKey && end_bound == Bound::Open))) return false;
        return true;
    }
    bool getOverlaps(const KeyRangeEnt& other) const {
        if (empty() || other.empty()) return false;
        return !ends_before(*this, other) && !ends_before(other, *this);
    }
    bool overlaps(const KeyRangeEnt& other) const { return getOverlaps(other); }
    std::string to_string() const {
        std::string result;
        result += has_start && start_bound == Bound::Closed ? "[" : "(";
        result += has_start ? std::to_string(StartKey) : "-inf";
        result += ",";
        result += has_end ? std::to_string(EndKey) : "+inf";
        result += has_end && end_bound == Bound::Closed ? "]" : ")";
        return result;
    }
private:
    static bool ends_before(const KeyRangeEnt& lhs, const KeyRangeEnt& rhs) {
        if (!lhs.has_end || !rhs.has_start) return false;
        if (lhs.EndKey < rhs.StartKey) return true;
        if (lhs.EndKey > rhs.StartKey) return false;
        return lhs.end_bound == Bound::Open || rhs.start_bound == Bound::Open;
    }
};

// Jordan1981 section 4.1: Lu contains actual tuples, never write ranges.
inline bool valid_precision_request(LockMode mode, LockKind kind, const KeyRangeEnt& range) {
    const bool point=range.has_start && range.has_end &&
        range.StartKey==range.EndKey && range.start_bound==Bound::Closed &&
        range.end_bound==Bound::Closed;
    if(kind==LockKind::PrecisionPredicate || kind==LockKind::GriffinPredicate)
        return mode==LockMode::S;
    if(kind==LockKind::PrecisionUpdate || kind==LockKind::GriffinUpdate ||
       kind==LockKind::PrecisionWrite)
        return mode==LockMode::X && point;
    return true;
}

struct RangeLock;
inline bool lomet_lock_conflict(const RangeLock& lhs, const RangeLock& rhs);
inline bool graefe_lock_conflict(const RangeLock& lhs, const RangeLock& rhs);

struct RangeLock {
    txnid_t txn_id{0};
    LockMode mode{LockMode::S};
    LockKind kind{LockKind::Predicate};
    KeyRangeEnt range{};

    // Eswaran et al. (CACM 1976), section 3, condition (14):
    // same relation + at least one writer + jointly satisfiable predicates.
    // Here the language is a single ordered-key interval; all records share
    // one relation. Node intentions below implement the separate MGL subset.
    // LockKind labels for non-Node locks do not isolate conflict namespaces.
    bool conflicts(const RangeLock& other) const {
        if(txn_id==other.txn_id)return false;
        if(kind==LockKind::LometKeyRange || other.kind==LockKind::LometKeyRange) {
            if(kind!=other.kind)return true;
            return lomet_lock_conflict(*this,other);
        }
        if(kind==LockKind::GraefeKeyRange || other.kind==LockKind::GraefeKeyRange) {
            if(kind!=other.kind)return true;
            return graefe_lock_conflict(*this,other);
        }
        // Shared/shared never conflicts in any mode table or lock kind.
        // This is the dominant pair in scan-heavy workloads; skipping the
        // interval overlap test here keeps the shard scan cheap.
        if(mode==LockMode::S && other.mode==LockMode::S)return false;
        const auto predicate=[](LockKind k) {
            return k==LockKind::PrecisionPredicate || k==LockKind::GriffinPredicate ||
                k==LockKind::PrecisionWrite;
        };
        const auto update=[](LockKind k) {
            return k==LockKind::PrecisionUpdate || k==LockKind::GriffinUpdate ||
                k==LockKind::PrecisionWrite;
        };
        if((predicate(kind) || update(kind)) &&
           (predicate(other.kind) || update(other.kind))) {
            // PrecisionWrite atomically represents its implicit Lp plus Lu.
            // Explicit Lu/Lu pairs retain the paper's compatibility.
            if(predicate(kind) && update(other.kind) &&
               range.contains(other.range.StartKey))return true;
            if(predicate(other.kind) && update(kind) &&
               other.range.contains(range.StartKey))return true;
            return false;
        }
        const auto griffin=[](LockKind k) {
            return k==LockKind::GriffinPredicate || k==LockKind::GriffinUpdate;
        };
        // Griffin protects key membership; record locks protect contents.
        // A value-only update cannot cause a phantom (Griffin §V-A).
        if((griffin(kind) && other.kind==LockKind::Record) ||
           (griffin(other.kind) && kind==LockKind::Record))return false;
        if (!range.overlaps(other.range) || !lock_modes_conflict(mode, other.mode)) return false;
        // MySQL 8.4 17.7.1: gap guards are purely inhibitive.
        // They coexist regardless of S/X and do not lock existing records.
        // InsertIntent reserves an actual insert position; distinct positions
        // coexist through ordinary geometric point intersection.
        if(kind==LockKind::Gap || other.kind==LockKind::Gap) {
            if(kind==LockKind::Gap && other.kind==LockKind::Gap)return false;
            const auto counterpart=kind==LockKind::Gap?other.kind:kind;
            if(counterpart==LockKind::Record)return false;
        }
        const bool this_parent_intention = kind == LockKind::Node &&
            range.is_unbounded() && lock_mode_is_intent(mode);
        const bool other_parent_intention = other.kind == LockKind::Node &&
            other.range.is_unbounded() &&
            lock_mode_is_intent(other.mode);
        if (this_parent_intention && !other.range.is_unbounded()) return false;
        if (other_parent_intention && !range.is_unbounded()) return false;
        // A bucket intention announces descendant access; it does not lock
        // every record in that bucket. Bucket S/X versus record locks still
        // conflicts, as do bucket S versus bucket IX and record S versus X.
        const auto bucket_intention = [](const RangeLock& a, const RangeLock& b) {
            return a.kind == LockKind::Node && (b.kind == LockKind::Record || b.kind==LockKind::HierarchyPredicate) &&
                lock_mode_is_intent(a.mode);
        };
        if (bucket_intention(*this, other) || bucket_intention(other, *this)) return false;
        // Composite parent intent is not an additional conflicting row
        // lock. Only its covering S/U/X component protects descendants.
        if(kind==LockKind::Node && (other.kind==LockKind::Record || other.kind==LockKind::HierarchyPredicate))
            return lock_modes_conflict(lock_mode_record_cover(mode),other.mode);
        if((kind==LockKind::Record || kind==LockKind::HierarchyPredicate) && other.kind==LockKind::Node)
            return lock_modes_conflict(mode,lock_mode_record_cover(other.mode));
        return true;
    }
};

// Composite key-range lock conflicts. Each lock carries one resource range
// whose geometry is interpreted by the lock kind:
//  - Lomet: the range is the KRL (k_{i-1}, k_i]; the key component is k_i.
//  - Graefe: key-only modes use a point, gap-only modes use the open gap,
//    full modes use [k, next(k)) with the gap part (k, next(k)).
inline bool lomet_lock_conflict(const RangeLock& lhs, const RangeLock& rhs) {
    // Identical self-compatible modes: the scan/shared-intention pairs that
    // dominate a scan-heavy shard. They need no component or overlap work.
    if(lhs.mode==rhs.mode) {
        switch(lhs.mode) {
        case LockMode::LometIS_S:
        case LockMode::LometIIn_N:
        case LockMode::LometID_N:
        case LockMode::LometS_N:
        case LockMode::LometSIX_N:
            return false;
        default:
            break;
        }
    }
    const auto a=lomet_mode_parts(lhs.mode), b=lomet_mode_parts(rhs.mode);
    if(!lomet_range_compatible(a.range,b.range) && lhs.range.overlaps(rhs.range))
        return true;
    const auto key_a=lomet_effective_key(a), key_b=lomet_effective_key(b);
    if((key_a==LockComponent::Exclusive || key_b==LockComponent::Exclusive) &&
       lhs.range.has_end && rhs.range.has_end &&
       lhs.range.EndKey==rhs.range.EndKey &&
       lock_component_conflicts(key_a,key_b))
        return true;
    return false;
}
inline KeyRangeEnt graefe_gap_range(const RangeLock& lock) {
    KeyRangeEnt gap=lock.range;
    // Full modes cover the key plus the following gap; exclude the key so a
    // gap lock and a key lock are independent, as in Figure 8.
    if(graefe_key_component(lock.mode)!=LockComponent::None && gap.has_start)
        gap.start_bound=Bound::Open;
    return gap;
}
inline bool graefe_lock_conflict(const RangeLock& lhs, const RangeLock& rhs) {
    // N, SS, NS and SN contain no exclusive component, so every pair among
    // them is compatible. Scan-heavy workloads hit this path on every pair.
    const auto shared_only=[](LockMode mode) {
        return mode==LockMode::GraefeN || mode==LockMode::GraefeS ||
               mode==LockMode::GraefeNS || mode==LockMode::GraefeSN;
    };
    if(shared_only(lhs.mode) && shared_only(rhs.mode))return false;
    const auto key_a=graefe_key_component(lhs.mode), key_b=graefe_key_component(rhs.mode);
    if((key_a==LockComponent::Exclusive || key_b==LockComponent::Exclusive) &&
       lhs.range.has_start && rhs.range.has_start &&
       lhs.range.StartKey==rhs.range.StartKey &&
       lock_component_conflicts(key_a,key_b))
        return true;
    const auto gap_a=graefe_gap_component(lhs.mode), gap_b=graefe_gap_component(rhs.mode);
    if((gap_a==LockComponent::Exclusive || gap_b==LockComponent::Exclusive) &&
       graefe_gap_range(lhs).overlaps(graefe_gap_range(rhs)) &&
       lock_component_conflicts(gap_a,gap_b))
        return true;
    return false;
}

}  // namespace rrl
