#pragma once

#include "common/types.h"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace rrl::leaf {

// Leaf-granularity next-key locking derived from pgm_deneva_backup:
// concurrency_control/rdma_range_lock.{h,cpp},
// concurrency_control/row_rdma_range_lock.{h,cpp} and the range-scan paths in
// benchmarks/ycsb_txn.cpp. The RDMA FAA/CAS primitives become in-page
// std::atomic operations. There is no global lock table, no std::map/std::set
// and no lock-manager mutex.
//
// Structural split X locks are temporary. The inserted record keeps its
// transaction owner until commit/undo. Online splits propagate up to the
// first parent with room or grow the root. Use load() for quiescent construction of a multi-level tree.
enum class Status { Ok, NotFound, Duplicate, Conflict, Invalid };
enum class Start { Equal, GreaterEqual, Greater };
enum class Stop { Less, LessEqual, Equal };
// Strict2PL: scan S and ordinary insert X last until transaction end.
// A split uses parent then leaf X and retains the inserted record owner.
// Strict: brief leaf S/X plus commit-time leaf version validation (OCC).
// ReadCommitted: a scan skips uncommitted keys and commit does not revalidate;
// committed rows are never dirty-read, but concurrent inserts are not blocked.
// LatchOnly is a measurement baseline without transaction isolation.
enum class Isolation { Strict2PL, Strict, ReadCommitted, LatchOnly };
// Transaction-duration key-slot conflict handling.
//   NoWait   : abort the requester immediately.
//   WaitDie  : older requester waits, younger aborts.
//   WoundWait: older requester wounds the younger holder and waits; younger waits.
enum class WaitPolicy { NoWait, WaitDie, WoundWait };

// Deneva's two range-lock layouts:
//   Single: leaf/range S/X only (RDMA_SINGLE_RANGE_LOCK).
//   Double: leaf/range S/X plus per-row S/X (RDMA_DOUBLE_RANGE_LOCK).
// Middle fixes ONE granularity per index. Mixed choices require intent locks.
enum class Granularity { Single, Double, Middle, Adaptive, AdaptiveGap };

struct Entry {
    idx_key_t key{0};
    rid_t rid{0};
    std::uint64_t value{0};
    bool operator==(const Entry& other) const {
        return key == other.key && rid == other.rid && value == other.value;
    }
};

struct Metrics {
    unsigned failure_ns=0, word_ns=0;
    std::uint64_t gap_reads=0, gap_writes=0, gap_words=0, gap_write_words=0, leaf_is=0, leaf_ix=0;
    std::uint64_t adaptive_is{0};
    std::uint64_t adaptive_ix{0};
    std::uint64_t adaptive_fallbacks{0};

    std::uint64_t parent_s_acquires{0}, parent_x_acquires{0};
    std::uint64_t leaf_s_acquires{0};
    std::uint64_t leaf_x_acquires{0};
    std::uint64_t leaf_conflicts{0};
    std::uint64_t key_acquires{0};
    std::uint64_t key_conflicts{0};
    std::uint64_t row_s_acquires{0};
    std::uint64_t row_x_acquires{0};
    std::uint64_t row_conflicts{0};
    std::uint64_t key_waits{0};
    std::uint64_t wounds{0};
    std::uint64_t wound_aborts{0};
    std::uint64_t validation_aborts{0};
    std::uint64_t internal_splits{0};
    std::uint64_t splits{0};
    std::uint64_t physical_inserts{0};
    std::uint64_t physical_deletes{0};
    std::uint64_t undo_actions{0};
    // Instrumentation: where the wall time goes (see docs/instrumentation).
    std::uint64_t directory_wait_ns{0};
    std::uint64_t scan_ns{0};
    std::uint64_t insert_ns{0};
    std::uint64_t lock_ns{0};
    std::uint64_t release_ns{0};
    std::uint64_t tree_latch_wait_ns{0};
    std::size_t live_leaf_locks{0};
    std::size_t peak_leaf_locks{0};
    std::size_t pages{0};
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

    explicit Index(std::size_t order = 128, Isolation isolation = Isolation::Strict,
                   WaitPolicy policy = WaitPolicy::NoWait,
                   std::chrono::milliseconds wait_timeout = std::chrono::milliseconds(100),
                   Granularity granularity = Granularity::Single, unsigned workers = 1);
    ~Index();
    Index(const Index&) = delete;
    Index& operator=(const Index&) = delete;

    std::unique_ptr<Transaction> begin(txnid_t age = 0);
    // Returns Conflict when optimistic revalidation fails; the transaction is
    // already rolled back and can be retried from the beginning.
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
    void observe_failure(std::uint64_t ns);
    bool wounded(const Transaction&) const;
private:
    std::unique_ptr<Impl> impl_;
};

} // namespace rrl::leaf
