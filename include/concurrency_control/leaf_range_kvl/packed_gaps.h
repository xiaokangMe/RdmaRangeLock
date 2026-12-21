#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace rrl::leaf {

// The remote-facing lock region is 16 aligned words, independent of host pointers.
// Bit 7: X. Bits 0..6: S count. A mask has bit 0 set in each selected lane.
struct alignas(64) PackedGaps {
    using Word = std::uint64_t;
    static constexpr std::size_t capacity = 128;
    static constexpr std::size_t words = capacity / 8;
    std::array<std::atomic<Word>, words> locks{};
    // Ordered directory, protected by the page latch. The last live slot is
    // the gap from the final key up to this page's routing fence.
    std::array<std::uint8_t, capacity> slots{};

    PackedGaps() {
        reset_directory();
        for (auto& w : locks) w.store(0, std::memory_order_relaxed);
    }

    // Only before publication or under split X with all child intents excluded.
    // At half occupancy every word has four neighbouring gaps and four spares.
    void reset_directory() {
        for (unsigned i=0;i<capacity/2;++i) {
            slots[i]=(i/4)*8+i%4;
            slots[capacity/2+i]=(i%words)*8+4+i/words;
        }
    }

    // Called under the leaf X latch. Search only unused directory entries.
    // Prefer a free lane next to the old successor for a single-word split.
    void choose_spare(std::size_t pos, std::size_t keys) {
        const auto word = slots[pos] / 8;
        for (auto i = keys + 1; i < capacity; ++i) {
            if (slots[i] / 8 == word) {
                std::swap(slots[i], slots[keys + 1]);
                return;
            }
        }
    }

    static Word lane(unsigned id) { return Word{1} << (8 * (id % 8)); }

    // Only the directory moves. The old successor keeps its slot and the
    // new key takes a free slot. Both halves are X protected until outcome.
    void insert_before(std::size_t pos, std::size_t keys) {
        auto first = slots.begin() + pos;
        auto spare = slots.begin() + keys + 1;
        std::rotate(first, spare, spare + 1);
    }
    void undo_insert(std::size_t pos, std::size_t keys) {
        auto first = slots.begin() + pos;
        std::rotate(first, first + 1, slots.begin() + keys + 1);
    }

    static bool acquire(std::atomic<Word>& word, Word mask, bool write) {
        const Word delta = write ? mask << 7 : mask;
        Word old = word.load(std::memory_order_relaxed);
        for (;;) {
            if (write) {
                if (old & (mask * 255)) return false;
            } else {
                const Word high = mask << 7;
                // Reject X and 127 readers before incrementing any lane.
                if ((old & high) || ((old + mask) & high)) return false;
            }
            if (word.compare_exchange_weak(old, old + delta,
                                           std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) return true;
        }
    }
    bool clear() const {
        for (const auto& w : locks) if (w.load(std::memory_order_relaxed)) return false;
        return true;
    }
};
static_assert(sizeof(std::atomic<PackedGaps::Word>) == 8);
static_assert(sizeof(PackedGaps) == 256);

} // namespace rrl::leaf
