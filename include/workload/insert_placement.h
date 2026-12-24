#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
#include <stdexcept>
#include <vector>

#include "common/types.h"

namespace rrl {

// Where a YCSB-E insert places its new record. This is the single place that
// decides insert placement for every executor: ARIES/KVL, Deneva single/double,
// Lomet KRL, Graefe prior-key and Precision Locks all consume the same request
// stream, so none of them needs its own copy of this logic.
enum class InsertPlacement : std::uint8_t {
    // Official YCSB: insertorder=hashed, keys come from the monotone counter and
    // are spread over the whole keyspace.
    HashedSequence,
    // Non-official: place the record at the physical position of a key drawn from
    // the access distribution, using the right gap in the stream so keys
    // stay unique. Writes land inside the region hot scans cover.
    HotUnique,
    // Non-official: insert directly on the hot key and let the store append a
    // duplicate record (Deneva-style). Keys are no longer unique, so scans
    // return more rows per key.
    HotDuplicate,
    HotUniqueLegacy // pre-alignment, for historical comparisons only
};

inline const char* insert_placement_name(InsertPlacement placement) {
    switch (placement) {
        case InsertPlacement::HashedSequence: return "hashed-sequence";
        case InsertPlacement::HotUniqueLegacy: return "hot-unique-legacy";
        case InsertPlacement::HotUnique: return "hot-unique";
        case InsertPlacement::HotDuplicate: return "hot-duplicate";
    }
    return "hashed-sequence";
}

inline bool parse_insert_placement(const std::string& text, InsertPlacement& placement) {
    if (text == "hashed-sequence" || text == "official") {
        placement = InsertPlacement::HashedSequence;
        return true;
    }
    if (text == "hot-unique" || text == "zipfian") {
        placement = InsertPlacement::HotUnique;
        return true;
    }
    if (text == "hot-unique-legacy") { placement=InsertPlacement::HotUniqueLegacy; return true; }
    if (text == "hot-duplicate") {
        placement = InsertPlacement::HotDuplicate;
        return true;
    }
    return false;
}

// Resolves the physical key of a new record.
//   sequential_physical: physical key of the next logical key (official path)
//   hot_physical: physical key of a zipf-drawn key (non-official paths)
// For HotUnique the caller's `max_advance` bounds the walk; on exhaustion the
// sequential key is the fallback. Runtime HotUnique also checks outstanding
// reservations and skips already occupied fallback positions.
template<class KeySet>
inline idx_key_t place_insert(InsertPlacement placement, idx_key_t hot_physical,
                              idx_key_t sequential_physical,
                              const std::vector<idx_key_t>& initial_keys,
                              const KeySet& inserted_keys,
                              std::size_t max_advance,
                              const std::set<idx_key_t>* reserved = nullptr) {
    switch (placement) {
        case InsertPlacement::HashedSequence:
            return sequential_physical;
        case InsertPlacement::HotDuplicate:
            return hot_physical;
        case InsertPlacement::HotUniqueLegacy:
        case InsertPlacement::HotUnique: {
            const auto taken = [&](idx_key_t key) {
                return std::binary_search(initial_keys.begin(), initial_keys.end(), key) ||
                    inserted_keys.count(key) || (reserved && reserved->count(key));
            };
            idx_key_t candidate = hot_physical;
            for (std::size_t step = 0; ; ++step, ++candidate) {
                if (!taken(candidate)) return candidate;
                if (step == max_advance || candidate == (idx_key_t{1} << 63) - 1) break;
            }
            // In the runtime stream a previous hot insert may already
            // occupy the sequential fallback, even after it committed.
            if (!reserved) return sequential_physical;
            candidate = sequential_physical;
            while (taken(candidate)) {
                if (candidate == (idx_key_t{1} << 63) - 1)
                    throw std::overflow_error("YCSB-E fallback key space exhausted");
                ++candidate;
            }
            return candidate;
        }
    }
    return sequential_physical;
}

}  // namespace rrl
