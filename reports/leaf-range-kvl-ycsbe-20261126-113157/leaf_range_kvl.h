#pragma once

#include "common/types.h"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace rrl::leaf {

// Leaf-granularity next-key locking ported from pgm_deneva_backup:
// concurrency_control/rdma_range_lock.{h,cpp},
// concurrency_control/row_rdma_range_lock.{h,cpp} and the range-scan paths in
// benchmarks/ycsb_txn.cpp. The RDMA FAA/CAS primitives become in-page
// std::atomic operations. Lock state lives in the B+ tree leaf page itself;
// there is no global lock table, no std::map/std::set and no lock-manager mutex.
enum class Status { Ok, NotFound, Duplicate, Conflict, Invalid };
enum class Start { Equal, GreaterEqual, Greater };
enum class Stop { Less, LessEqual, Equal };

struct Entry {
    idx_key_t key{0};
    rid_t rid{0};
    std::uint64_t value{0};
    bool operator==(const Entry& other) const {
        return key == other.key && rid == other.rid && value == other.value;
    }
};

struct Metrics {
    std::uint64_t leaf_s_acquires{0};
    std::uint64_t leaf_x_acquires{0};
    std::uint64_t leaf_conflicts{0};
    std::uint64_t splits{0};
    std::uint64_t physical_inserts{0};
    std::uint64_t physical_deletes{0};
    std::uint64_t undo_actions{0};
    std::size_t live_leaf_locks{0};
    std::size_t peak_leaf_locks{0};
};

class Index {
    struct Impl;
public:
    class Transaction {
        friend class Index;
        friend struct Impl;
        struct State;
        std::unique_ptr<State> state_;
        explicit Transaction(std::unique_ptr<State>);
    public:
        ~Transaction();
        Transaction(const Transaction&) = delete;
        Transaction& operator=(const Transaction&) = delete;
        txnid_t id() const;
        bool active() const;
    };
    struct Cursor {
        txnid_t txn{0};
        Entry current;
        std::uint64_t page{0}, version{0};
        std::size_t slot{0}, rid_slot{0};
        idx_key_t stop_key{0};
        Stop stop{Stop::Less};
        bool positioned{false}, done{false};
    };

    explicit Index(std::size_t order = 128);
    ~Index();
    Index(const Index&) = delete;
    Index& operator=(const Index&) = delete;

    std::unique_ptr<Transaction> begin();
    Status commit(Transaction&);
    Status abort(Transaction&);
    Status insert(Transaction&, Entry);
    Status open(Transaction&, idx_key_t, Start, idx_key_t, Stop, Cursor&, Entry&);
    Status next(Transaction&, Cursor&, Entry&);
    Status scan(Transaction&, idx_key_t, idx_key_t, std::vector<Entry>&);

    // Quiescent inspection/initial-load helpers; not transactional reads.
    void load(const std::vector<Entry>&);
    std::vector<Entry> inspect() const;
    bool validate() const;
    std::size_t size() const;
    std::size_t height() const;
    Metrics metrics() const;
private:
    std::unique_ptr<Impl> impl_;
};

} // namespace rrl::leaf
