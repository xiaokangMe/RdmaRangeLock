#pragma once

#include <cstddef>
#include <cstdint>

namespace rrl {

using UInt32 = std::uint32_t;
using UInt64 = std::uint64_t;
using txnid_t = std::uint64_t;
using txn_t = std::uint64_t;
using rid_t = std::uint64_t;
using idx_key_t = std::uint64_t;

enum RC {
    RCOK = 0,
    Commit,
    Abort,
    AbortConflict = Abort,
    AbortCapacity,
    AbortGate,
    WAIT,
    WAIT_REM,
    ERROR,
    FINISH,
    NONE,
};

enum access_t { RD, WR, XP, SCAN };
enum lock_t { DLOCK_EX = 0, DLOCK_SH, LOCK_NONE };

enum class LockMode : std::uint8_t {
    IS, IX, S, X, SIX, U, IU, SIU, UIX,
    // Lomet VLDB 1993 Table 8 (RangeMode, KeyMode) combinations.
    // The range is the next-key KRL (k_{i-1}, k_i]; the key mode locks k_i.
    LometIS_S,
    LometIIn_N,
    LometID_N,
    LometIU_X,
    LometIIn_X,
    LometS_N,     // covering range S (renamed S- in Table 9)
    LometSIX_N,
    LometX_X,     // Table 9 X = (ID-X, SIX-X)
    LometS_X,     // range S plus key X (update/insert inside a scanned KRL)
    // Graefe TODS 2010 Figure 8: (KeyMode, GapMode) on the prior key and
    // the open gap (k, next(k)). N never conflicts.
    GraefeN,
    GraefeS,
    GraefeX,
    GraefeNS,
    GraefeNX,
    GraefeSN,
    GraefeSX,
    GraefeXN,
    GraefeXS,
};

enum class LockKind : std::uint8_t {
    Record,
    Gap,
    NextKey,
    Predicate,
    Node,
    // Compatibility tag for the same 1-D predicate-lock mechanism.
    // It does not define a second algorithm or a different representation.
    // Keep the wire value/cache identity for existing configs and results.
    // Provenance: docs/notes/paper-reproduction-audit-2026-11-07.md.
    ExactRange,
    InsertIntent, // InnoDB-style insertion at one key, distinct from gap guard
    PriorKey,
    HierarchyPredicate, // exact descendant predicate used during granularity conversion
    PrecisionPredicate, // Jordan1981 Lp: read predicate, mode S
    PrecisionUpdate,    // Jordan1981 Lu: actual tuple key, mode X
    GriffinPredicate,   // Griffin Lp: membership-only scan guard
    GriffinUpdate,      // Griffin Lu: insert/delete membership key
    LometKeyRange,      // (RangeMode, KeyMode) on the next-key KRL
    GraefeKeyRange,     // (KeyMode, GapMode) on the prior key/gap unit
    PrecisionWrite,     // Internal point X encoding the writer's implicit Lp + Lu
};

// Gray1976 Table 1: IS/IX/S/SIX/X. Microsoft SQL Server locking guide,
// full compatibility chart: U/IU/SIU/UIX extensions (IU is page/bucket intent).
// Preserve the original four wire values; all new modes are appended.
inline bool valid_lock_mode(LockMode mode) {return mode<=LockMode::UIX;}
inline bool lock_mode_is_intent(LockMode mode) {
    return mode==LockMode::IS || mode==LockMode::IX || mode==LockMode::IU;
}
inline bool lock_modes_conflict(LockMode lhs, LockMode rhs) {
    // Rows and columns: IS IX S X SIX U IU SIU UIX.
    static constexpr bool compatible[9][9]={
        {1,1,1,0,1,1,1,1,1},
        {1,1,0,0,0,0,1,0,0},
        {1,0,1,0,0,1,1,1,0},
        {0,0,0,0,0,0,0,0,0},
        {1,0,0,0,0,0,1,0,0},
        {1,0,1,0,0,0,0,0,0},
        {1,1,1,0,1,0,1,1,0},
        {1,0,1,0,0,0,1,1,0},
        {1,0,0,0,0,0,0,0,0}
    };
    return !valid_lock_mode(lhs) || !valid_lock_mode(rhs) ||
        !compatible[static_cast<unsigned>(lhs)][static_cast<unsigned>(rhs)];
}
inline LockMode lock_mode_join(LockMode held, LockMode requested) {
    // Capability lattice: SIU=S+IU, SIX=S+IX, UIX=U+IX. This is a
    // permission join, not an ordering of enum values or compatibility rows.
    static constexpr unsigned capabilities[9]={1,7,9,63,15,27,3,11,31};
    if(!valid_lock_mode(held) || !valid_lock_mode(requested))return LockMode::X;
    const auto combined=capabilities[static_cast<unsigned>(held)] |
                        capabilities[static_cast<unsigned>(requested)];
    for(unsigned i=0;i<9;++i)if(capabilities[i]==combined)return static_cast<LockMode>(i);
    return LockMode::X;
}
inline LockMode lock_mode_record_cover(LockMode mode) {
    if(mode==LockMode::SIX || mode==LockMode::SIU)return LockMode::S;
    if(mode==LockMode::UIX)return LockMode::U;
    return mode;
}

// A single component of a composite key/gap lock. None never conflicts.
enum class LockComponent : std::uint8_t { None, Shared, Exclusive };

inline bool valid_lomet_mode(LockMode mode) {
    return mode>=LockMode::LometIS_S && mode<=LockMode::LometS_X;
}
inline bool valid_graefe_mode(LockMode mode) {
    return mode>=LockMode::GraefeN && mode<=LockMode::GraefeXS;
}
inline bool valid_lock_mode_for_kind(LockMode mode, LockKind kind) {
    if(kind==LockKind::LometKeyRange)return valid_lomet_mode(mode);
    if(kind==LockKind::GraefeKeyRange)return valid_graefe_mode(mode);
    return valid_lock_mode(mode);
}
inline bool lock_component_conflicts(LockComponent lhs, LockComponent rhs) {
    if(lhs==LockComponent::None || rhs==LockComponent::None)return false;
    return lhs==LockComponent::Exclusive || rhs==LockComponent::Exclusive;
}
inline LockComponent lock_component_join(LockComponent lhs, LockComponent rhs) {
    if(lhs==LockComponent::Exclusive || rhs==LockComponent::Exclusive)
        return LockComponent::Exclusive;
    if(lhs==LockComponent::Shared || rhs==LockComponent::Shared)
        return LockComponent::Shared;
    return LockComponent::None;
}

// Lomet VLDB 1993 Table 8: (range mode, key mode). IIn and ID exist only as
// range components; they are not general LockMode values.
enum class LometRangeMode : std::uint8_t { IS, IU, IIn, ID, S, SIX, X };
struct LometModeParts {
    LometRangeMode range{LometRangeMode::IS};
    LockComponent key{LockComponent::None};
};
inline LometModeParts lomet_mode_parts(LockMode mode) {
    switch(mode) {
    case LockMode::LometIS_S: return {LometRangeMode::IS, LockComponent::Shared};
    case LockMode::LometIIn_N: return {LometRangeMode::IIn, LockComponent::None};
    case LockMode::LometID_N: return {LometRangeMode::ID, LockComponent::None};
    case LockMode::LometIU_X: return {LometRangeMode::IU, LockComponent::Exclusive};
    case LockMode::LometIIn_X: return {LometRangeMode::IIn, LockComponent::Exclusive};
    case LockMode::LometS_N: return {LometRangeMode::S, LockComponent::None};
    case LockMode::LometSIX_N: return {LometRangeMode::SIX, LockComponent::None};
    case LockMode::LometX_X: return {LometRangeMode::X, LockComponent::Exclusive};
    case LockMode::LometS_X: return {LometRangeMode::S, LockComponent::Exclusive};
    default: return {LometRangeMode::X, LockComponent::Exclusive};
    }
}
// Lomet Table 6 (range modes). x marks compatible pairs; same-mode
// intention/covering locks coexist, X excludes itself.
inline bool lomet_range_compatible(LometRangeMode lhs, LometRangeMode rhs) {
    if(lhs==rhs)return lhs!=LometRangeMode::X;
    const auto pair=[](LometRangeMode a, LometRangeMode b, LometRangeMode x, LometRangeMode y) {
        return (a==x && b==y) || (a==y && b==x);
    };
    return pair(lhs,rhs,LometRangeMode::IS,LometRangeMode::IU) ||
           pair(lhs,rhs,LometRangeMode::IS,LometRangeMode::IIn) ||
           pair(lhs,rhs,LometRangeMode::IS,LometRangeMode::ID) ||
           pair(lhs,rhs,LometRangeMode::IS,LometRangeMode::S) ||
           pair(lhs,rhs,LometRangeMode::IS,LometRangeMode::SIX) ||
           pair(lhs,rhs,LometRangeMode::IU,LometRangeMode::IIn) ||
           pair(lhs,rhs,LometRangeMode::IU,LometRangeMode::ID) ||
           pair(lhs,rhs,LometRangeMode::S,LometRangeMode::SIX);
}
inline LometRangeMode lomet_range_join(LometRangeMode lhs, LometRangeMode rhs) {
    if(lhs==rhs)return lhs;
    if(lhs==LometRangeMode::X || rhs==LometRangeMode::X)return LometRangeMode::X;
    if(lhs==LometRangeMode::SIX || rhs==LometRangeMode::SIX)return LometRangeMode::SIX;
    if(lhs==LometRangeMode::S || rhs==LometRangeMode::S)return LometRangeMode::S;
    if(lhs==LometRangeMode::ID || rhs==LometRangeMode::ID)return LometRangeMode::ID;
    if(lhs==LometRangeMode::IIn || rhs==LometRangeMode::IIn)return LometRangeMode::IIn;
    if(lhs==LometRangeMode::IU || rhs==LometRangeMode::IU)return LometRangeMode::IU;
    return LometRangeMode::IS;
}
inline LockMode lomet_compose(LometRangeMode range, LockComponent key) {
    if(range==LometRangeMode::IS && key==LockComponent::Shared)return LockMode::LometIS_S;
    if(range==LometRangeMode::IIn && key==LockComponent::None)return LockMode::LometIIn_N;
    if(range==LometRangeMode::ID && key==LockComponent::None)return LockMode::LometID_N;
    if(range==LometRangeMode::IU && key==LockComponent::Exclusive)return LockMode::LometIU_X;
    if(range==LometRangeMode::IIn && key==LockComponent::Exclusive)return LockMode::LometIIn_X;
    if(range==LometRangeMode::S && key==LockComponent::None)return LockMode::LometS_N;
    if(range==LometRangeMode::SIX && key==LockComponent::None)return LockMode::LometSIX_N;
    if(range==LometRangeMode::S && key==LockComponent::Exclusive)return LockMode::LometS_X;
    // Unknown component combinations have no distinct Table 8 name; X is
    // the conservative same-transaction join.
    return LockMode::LometX_X;
}
inline LockMode lomet_mode_join(LockMode held, LockMode requested) {
    const auto lhs=lomet_mode_parts(held), rhs=lomet_mode_parts(requested);
    return lomet_compose(lomet_range_join(lhs.range,rhs.range),
                         lock_component_join(lhs.key,rhs.key));
}
// A covering range mode also locks the upper key: range S/SIX cover it in S,
// range X covers it in X. Intention range modes do not cover the key.
inline LockComponent lomet_effective_key(const LometModeParts& parts) {
    if(parts.range==LometRangeMode::X)return LockComponent::Exclusive;
    if(parts.range==LometRangeMode::S || parts.range==LometRangeMode::SIX)
        return parts.key==LockComponent::Exclusive?LockComponent::Exclusive:LockComponent::Shared;
    return parts.key;
}

// Graefe TODS 2010 Figure 8: (key mode, gap mode).
inline LockComponent graefe_key_component(LockMode mode) {
    switch(mode) {
    case LockMode::GraefeS: case LockMode::GraefeSN: case LockMode::GraefeSX:
        return LockComponent::Shared;
    case LockMode::GraefeX: case LockMode::GraefeXN: case LockMode::GraefeXS:
        return LockComponent::Exclusive;
    default: return LockComponent::None;
    }
}
inline LockComponent graefe_gap_component(LockMode mode) {
    switch(mode) {
    case LockMode::GraefeS: case LockMode::GraefeNS: case LockMode::GraefeXS:
        return LockComponent::Shared;
    case LockMode::GraefeX: case LockMode::GraefeNX: case LockMode::GraefeSX:
        return LockComponent::Exclusive;
    default: return LockComponent::None;
    }
}
inline LockMode graefe_compose(LockComponent key, LockComponent gap) {
    if(key==LockComponent::None && gap==LockComponent::None)return LockMode::GraefeN;
    if(key==LockComponent::Shared && gap==LockComponent::None)return LockMode::GraefeSN;
    if(key==LockComponent::Exclusive && gap==LockComponent::None)return LockMode::GraefeXN;
    if(key==LockComponent::None && gap==LockComponent::Shared)return LockMode::GraefeNS;
    if(key==LockComponent::None && gap==LockComponent::Exclusive)return LockMode::GraefeNX;
    if(key==LockComponent::Shared && gap==LockComponent::Shared)return LockMode::GraefeS;
    if(key==LockComponent::Exclusive && gap==LockComponent::Shared)return LockMode::GraefeXS;
    if(key==LockComponent::Shared && gap==LockComponent::Exclusive)return LockMode::GraefeSX;
    return LockMode::GraefeX;
}
inline LockMode graefe_mode_join(LockMode held, LockMode requested) {
    return graefe_compose(lock_component_join(graefe_key_component(held),graefe_key_component(requested)),
                          lock_component_join(graefe_gap_component(held),graefe_gap_component(requested)));
}
inline LockMode lock_mode_join_for_kind(LockMode held, LockMode requested, LockKind kind) {
    if(kind==LockKind::LometKeyRange)return lomet_mode_join(held,requested);
    if(kind==LockKind::GraefeKeyRange)return graefe_mode_join(held,requested);
    return lock_mode_join(held,requested);
}

}  // namespace rrl
