#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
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
    // the access distribution, walking forward to the first free slot so keys
    // stay unique. Writes land inside the region hot scans cover.
    HotUnique,
    // Non-official: insert directly on the hot key and let the store append a
    // duplicate record (Deneva-style). Keys are no longer unique, so scans
    // return more rows per key.
    HotDuplicate
};

inline const char* insert_placement_name(InsertPlacement placement) {
    switch (placement) {
        case InsertPlacement::HashedSequence: return "hashed-sequence";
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
// record falls back to the sequential frontier so an insert never spins.
inline idx_key_t place_insert(InsertPlacement placement, idx_key_t hot_physical,
                              idx_key_t sequential_physical,
                              const std::vector<idx_key_t>& initial_keys,
                              const std::set<idx_key_t>& inserted_keys,
                              std::size_t max_advance) {
    switch (placement) {
        case InsertPlacement::HashedSequence:
            return sequential_physical;
        case InsertPlacement::HotDuplicate:
            return hot_physical;
        case InsertPlacement::HotUnique: {
            idx_key_t candidate = hot_physical;
            for (std::size_t step = 0; step <= max_advance; ++step, ++candidate) {
                const bool taken =
                    std::binary_search(initial_keys.begin(), initial_keys.end(), candidate) ||
                    inserted_keys.find(candidate) != inserted_keys.end();
                if (!taken) return candidate;
            }
            return sequential_physical;
        }
    }
    return sequential_physical;
}

}  // namespace rrl
