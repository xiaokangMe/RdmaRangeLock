#include "txn/workload.h"
#include "storage/index_seed.h"
#include "../concurrency_control/hierarchy/hierarchical_plan.h"
#include "concurrency_control/lock_manager/range_batch.h"
#include <iostream>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cctype>
#include <limits>
#include <random>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace rrl {

namespace {

// Statistics are accumulated per thread and merged once at the end. Every
// counter used to be a std::atomic incremented per operation, which put a
// shared cache line on the critical path of exactly the runs whose scaling was
// being measured.
// Cache-line aligned and padded so neighbouring threads never write into the
// same line; without this the per-thread counters reintroduce false sharing.
struct alignas(64) LocalAcc {
    std::uint64_t tx{0}, committed{0}, aborted{0}, ops{0};
    std::uint64_t reads{0}, updates{0}, inserts{0}, deletes{0};
    std::uint64_t ranges{0}, found{0}, scanned{0}, rechecked{0};
    std::uint64_t acquires{0}, conflicts{0}, capacity{0}, gate{0};
    std::uint64_t checksum{0};
    std::uint64_t lock_errors{0}, index_errors{0}, release_errors{0}, failed_tx{0};
    std::uint64_t held{0};
};
static_assert(sizeof(LocalAcc) % 64 == 0, "per-thread counters must not share a cache line");

RunStats merge_parts(const std::vector<LocalAcc>& parts,
                     std::chrono::steady_clock::time_point begin) {
    RunStats result;
    for (const auto& part : parts) {
        result.transactions += part.tx;
        result.committed += part.committed;
        result.aborted += part.aborted;
        result.operations += part.ops;
        result.reads += part.reads;
        result.updates += part.updates;
        result.inserts += part.inserts;
        result.deletes += part.deletes;
        result.range_reads += part.ranges;
        result.rows_found += part.found;
        result.rows_scanned += part.scanned;
        result.rows_rechecked += part.rechecked;
        result.lock_acquires += part.acquires;
        result.lock_conflicts += part.conflicts;
        result.lock_capacity_aborts += part.capacity;
        result.lock_gate_aborts += part.gate;
        result.checksum += part.checksum;
        result.lock_errors += part.lock_errors;
        result.index_errors += part.index_errors;
        result.lock_release_failures += part.release_errors;
        result.failed_transactions += part.failed_tx;
    }
    result.elapsed_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - begin).count());
    return result;
}



}  // namespace

double RunStats::throughput() const {
    return elapsed_ns ? double(committed) * 1e9 / double(elapsed_ns) : 0;
}

double RunStats::attempt_throughput() const {
    return elapsed_ns ? double(transactions) * 1e9 / double(elapsed_ns) : 0;
}

namespace {

template <typename Acc>
bool record_lock_result(Acc& acc, std::atomic<bool>& stopped, RC rc) {
    if (rc == RCOK) { ++acc.held; return true; }
    if (rc == AbortCapacity) ++acc.capacity;
    else if (rc == AbortGate) ++acc.gate;
    else if (rc == AbortConflict) ++acc.conflicts;
    else { ++acc.lock_errors; stopped.store(true, std::memory_order_relaxed); }
    return false;
}

// A write error invalidates the run: there is no undo log in this harness.
// Do not report a partially applied write set as a committed transaction.
bool apply_write(BTreeIndex& index, const Operation& op, LocalAcc& acc,
                 std::atomic<bool>& stopped, bool deneva = false) {
    const RC rc = op.kind == OperationKind::Delete ? index.erase(op.key)
        : deneva && op.kind == OperationKind::Insert ? index.insert_duplicate(op.key, const_cast<uint64_t*>(&op.value))
        : index.insert(op.key, const_cast<uint64_t*>(&op.value));
    // Delete of a missing key is a workload no-op; other non-RCOK values fail.
    if (rc == RCOK || (op.kind == OperationKind::Delete && rc == Abort)) return true;
    ++acc.index_errors;
    stopped.store(true, std::memory_order_relaxed);
    return false;
}

void finish_transaction(BTreeIndex& index, IRangeLockManager& locks, txnid_t tid,
                        const std::vector<const Operation*>& writes, bool ok,
                        LocalAcc& acc, std::atomic<bool>& stopped,
                        std::uint64_t* release_ns = nullptr, bool deneva = false) {
    if (ok) for (const auto* op : writes)
        if (!apply_write(index, *op, acc, stopped, deneva)) { ok = false; break; }
    // The commit/abort decision precedes strict-2PL release. A release failure
    // invalidates measurement even when the writes were already committed.
    if (acc.held || acc.lock_errors) {
        const auto release_start = release_ns ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        const RC rc = locks.unlock_all(tid);
        if (release_ns) *release_ns = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - release_start).count());
        if (rc != RCOK && !(acc.held == 0 && rc == Abort)) {
            ++acc.release_errors;
            stopped.store(true, std::memory_order_relaxed);
        }
    }
    if (acc.lock_errors || acc.index_errors || acc.release_errors) ++acc.failed_tx;
    else if (ok) ++acc.committed;
    else ++acc.aborted;
    ++acc.tx;
}

}  // namespace

RunStats run_workload(BTreeIndex& index, const WorkloadTrace& trace, size_t threads) {
    if (!threads) threads = 1;
    SeedValues seed;
    if (!seed_index(index, trace, seed)) { RunStats failed; failed.index_errors = 1; return failed; }
    if (trace.transactions().empty()) return {};
    std::atomic<bool> stopped{false};
    const size_t worker_count = std::min(threads, std::max<size_t>(1, trace.transactions().size()));
    std::vector<LocalAcc> parts(worker_count);
    const auto begin = std::chrono::steady_clock::now();
    const size_t total_txns = trace.transactions().size();
    const bool timed = trace.config().duration_seconds != 0;
    const auto deadline = timed ? std::chrono::steady_clock::now() +
        std::chrono::seconds(trace.config().duration_seconds)
        : std::chrono::steady_clock::time_point::max();
    std::vector<std::thread> workers;
    for (size_t worker = 0; worker < worker_count; ++worker)
        workers.emplace_back([&, worker] {
            LocalAcc& a = parts[worker];
            for (size_t j = worker, rounds = 0;; j += worker_count, ++rounds) {
                if (stopped.load(std::memory_order_relaxed)) break;
                a.held = 0;
                if (timed) { if ((rounds % 64) == 0 && std::chrono::steady_clock::now() >= deadline) break; }
                else if (j >= total_txns) break;
                bool ok = true;
                for (const Operation& op : trace.transactions()[j % total_txns].operations) {
                    ++a.ops;
                    switch (op.kind) {
                    case OperationKind::Read: {
                        ++a.reads;
                        void* p = nullptr;
                        if (index.lookup(op.key, p)) {
                            ++a.found;
                            a.checksum += op.key ^ *static_cast<uint64_t*>(p);
                        }
                        break;
                    }
                    case OperationKind::Update:
                        ++a.updates;
                        ok = apply_write(index, op, a, stopped, deneva_insert_trace(trace.config()));
                        break;
                    case OperationKind::Insert:
                        ++a.inserts;
                        ok = apply_write(index, op, a, stopped, deneva_insert_trace(trace.config()));
                        break;
                    case OperationKind::Delete:
                        ++a.deletes;
                        ok = apply_write(index, op, a, stopped, deneva_insert_trace(trace.config()));
                        break;
                    case OperationKind::RangeRead: {
                        ++a.ranges;
                        auto out = index.scan_range(KeyRangeEnt::half_open(op.key, op.end_key));
                        a.scanned += out.size();
                        a.found += out.size();
                        for (auto& v : out) a.checksum += v.key ^ *static_cast<uint64_t*>(v.value);
                        break;
                    }
                    }
                    if (!ok) break;
                }
                ++a.tx;
                if (ok) ++a.committed;
                else ++a.failed_tx;
            }
        });
    for (auto& worker : workers) worker.join();
    return merge_parts(parts, begin);
}

RunStats run_record_2pl(BTreeIndex& index, LockManager& locks, const WorkloadTrace& trace,
                        size_t threads) {
    if (!threads) threads = 1;
    SeedValues seed;
    if (!seed_index(index, trace, seed)) { RunStats failed; failed.index_errors = 1; return failed; }
    if (trace.transactions().empty()) return {};
    std::atomic<bool> stopped{false};
    const size_t worker_count = std::min(threads, std::max<size_t>(1, trace.transactions().size()));
    std::vector<LocalAcc> parts(worker_count);
    const auto begin = std::chrono::steady_clock::now();
    const size_t total_txns = trace.transactions().size();
    const bool timed = trace.config().duration_seconds != 0;
    const auto deadline = timed ? std::chrono::steady_clock::now() +
        std::chrono::seconds(trace.config().duration_seconds)
        : std::chrono::steady_clock::time_point::max();
    std::vector<std::thread> workers;
    for (size_t worker = 0; worker < worker_count; ++worker)
        workers.emplace_back([&, worker] {
            LocalAcc& a = parts[worker];
            for (size_t i = worker, rounds = 0;; i += worker_count, ++rounds) {
                if (stopped.load(std::memory_order_relaxed)) break;
                a.held = 0;
                if (timed) { if ((rounds % 64) == 0 && std::chrono::steady_clock::now() >= deadline) break; }
                else if (i >= total_txns) break;
                const auto& txn = trace.transactions()[i % total_txns];
                const txnid_t tid = txn.txn_id +
                    static_cast<txnid_t>(i / total_txns) * static_cast<txnid_t>(total_txns);
                bool ok = true;
                bool stop_after_txn = false;
                std::vector<const Operation*> writes;
                for (const Operation& op : txn.operations) {
                    if (timed && std::chrono::steady_clock::now() >= deadline) { stop_after_txn = true; ok = false; break; }
                    ++a.ops;
                    if (op.kind == OperationKind::RangeRead) {
                        ++a.ranges;
                        const auto rows = index.scan_range(KeyRangeEnt::half_open(op.key, op.end_key));
                        a.scanned += rows.size();
                        a.found += rows.size();
                        for (const auto& row : rows) {
                            if (timed && std::chrono::steady_clock::now() >= deadline) { stop_after_txn = true; ok = false; break; }
                            ++a.acquires;
                            if (!record_lock_result(a, stopped, locks.lock(tid, LockMode::S, KeyRangeEnt::point(row.key), LockKind::Record))) { ok = false; break; }
                            void* value = nullptr;
                            if (!index.lookup(row.key, value)) { ok = false; break; }
                            a.checksum += row.key ^ *static_cast<uint64_t*>(value);
                        }
                    } else {
                        const LockMode mode = (op.kind == OperationKind::Read) ? LockMode::S : LockMode::X;
                        ++a.acquires;
                        if (!record_lock_result(a, stopped, locks.lock(tid, mode, KeyRangeEnt::point(op.key), LockKind::Record))) { ok = false; break; }
                        if (op.kind == OperationKind::Read) {
                            ++a.reads;
                            void* value = nullptr;
                            if (index.lookup(op.key, value)) { ++a.found; a.checksum += op.key ^ *static_cast<uint64_t*>(value); }
                        } else if (op.kind == OperationKind::Update) { ++a.updates; writes.push_back(&op); }
                        else if (op.kind == OperationKind::Insert) { ++a.inserts; writes.push_back(&op); }
                        else if (op.kind == OperationKind::Delete) { ++a.deletes; writes.push_back(&op); }
                    }
                    if (!ok) break;
                }
                finish_transaction(index, locks, tid, writes, ok, a, stopped, nullptr, deneva_insert_trace(trace.config()));
                if (stop_after_txn) break;
            }
        });
    for (auto& worker : workers) worker.join();
    return merge_parts(parts, begin);
}

namespace detail {
RunStats run_classic_workload(BTreeIndex&,IRangeLockManager&,const WorkloadTrace&,std::size_t,PolicyProtocol);
}
RunStats run_gap_lock(BTreeIndex& index,LockManager& locks,const WorkloadTrace& trace,size_t threads) {
    return detail::run_classic_workload(index,locks,trace,threads,PolicyProtocol::Gap);
}
RunStats run_next_key_lock(BTreeIndex& index,IRangeLockManager& locks,const WorkloadTrace& trace,size_t threads) {
    return detail::run_classic_workload(index,locks,trace,threads,PolicyProtocol::NextKey);
}

namespace {
struct HierarchyProgress {
    std::uint64_t max_no_commit_ns{0}, last_commit_ns{0}, abort_streak{0}, max_abort_streak{0};
    std::uint64_t max_acquire_ns{0}, max_release_ns{0};
    std::array<std::uint64_t, 3> conflicts{};
    detail::HierarchyRequest last_conflict{LockMode::IS, KeyRangeEnt::unbounded(), LockKind::Node, 0};
    bool has_conflict{false};
};
}

RunStats run_hierarchical_lock(BTreeIndex& index, IRangeLockManager& locks,
                               const WorkloadTrace& trace, size_t threads) {
    if (!threads) threads = 1;
    SeedValues seed;
    if (!seed_index(index, trace, seed)) { RunStats failed; failed.index_errors = 1; return failed; }
    if (trace.transactions().empty()) return {};
    // Planning, sorting, deduplication and storage allocation precede all locks
    // and the timed window. Both local and RDMA use this exact plan.
    std::vector<std::vector<detail::HierarchyRequest>> plans;
    plans.reserve(trace.transactions().size());
    size_t max_ops = 0;
    for (const auto& txn : trace.transactions()) {
        plans.push_back(detail::hierarchy_plan(txn, workload_bucket_width(trace.config())));
        max_ops = std::max(max_ops, txn.operations.size());
    }
    std::atomic<bool> stopped{false};
    const size_t worker_count = std::min(threads, trace.transactions().size());
    std::vector<LocalAcc> parts(worker_count);
    const bool diagnose = trace.config().hierarchy_diagnostics;
    std::vector<HierarchyProgress> progress(diagnose ? worker_count : 0);
    const auto begin = std::chrono::steady_clock::now();
    const size_t total_txns = trace.transactions().size();
    const bool timed = trace.config().duration_seconds != 0;
    const auto deadline = timed ? begin + std::chrono::seconds(trace.config().duration_seconds)
                               : std::chrono::steady_clock::time_point::max();
    auto elapsed = [&] {
        return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - begin).count());
    };
    std::vector<std::thread> workers;
    for (size_t worker = 0; worker < worker_count; ++worker) {
        workers.emplace_back([&, worker] {
            LocalAcc& a = parts[worker];
            std::vector<const Operation*> writes;
            writes.reserve(max_ops);
            for (size_t i = worker, rounds = 0;; i += worker_count, ++rounds) {
                if (stopped.load(std::memory_order_relaxed)) break;
                a.held = 0;
                if (timed) { if ((rounds % 64) == 0 && std::chrono::steady_clock::now() >= deadline) break; }
                else if (i >= total_txns) break;
                const auto& txn = trace.transactions()[i % total_txns];
                const txnid_t tid = txn.txn_id +
                    static_cast<txnid_t>(i / total_txns) * static_cast<txnid_t>(total_txns);
                bool ok = true, stop_after_txn = false;
                writes.clear();
                for (const auto& request : plans[i % total_txns]) {
                    if (timed && std::chrono::steady_clock::now() >= deadline) { stop_after_txn = true; ok = false; break; }
                    ++a.acquires;
                    const auto started = diagnose ? elapsed() : 0;
                    const auto rc = locks.lock(tid, request.mode, request.range, request.kind);
                    if (diagnose) {
                        auto& d = progress[worker];
                        d.max_acquire_ns = std::max(d.max_acquire_ns, elapsed() - started);
                        if (rc == AbortConflict) {
                            ++d.conflicts[request.phase]; d.last_conflict = request; d.has_conflict = true;
                        }
                    }
                    if (!record_lock_result(a, stopped, rc)) { ok = false; break; }
                }
                if (ok) for (const Operation& op : txn.operations) {
                    if (timed && std::chrono::steady_clock::now() >= deadline) { stop_after_txn = true; ok = false; break; }
                    ++a.ops;
                    if (op.kind == OperationKind::RangeRead) {
                        ++a.ranges;
                        const auto rows = index.scan_range(KeyRangeEnt::half_open(op.key, op.end_key));
                        a.scanned += rows.size(); a.found += rows.size();
                        for (const auto& row : rows) {
                            if (timed && std::chrono::steady_clock::now() >= deadline) { stop_after_txn = true; ok = false; break; }
                            a.checksum += row.key ^ *static_cast<uint64_t*>(row.value);
                        }
                    } else if (op.kind == OperationKind::Read) {
                        ++a.reads;
                        void* value = nullptr;
                        if (index.lookup(op.key, value)) { ++a.found; a.checksum += op.key ^ *static_cast<uint64_t*>(value); }
                    } else {
                        if (op.kind == OperationKind::Update) ++a.updates;
                        else if (op.kind == OperationKind::Insert) ++a.inserts;
                        else ++a.deletes;
                        writes.push_back(&op);
                    }
                    if (!ok) break;
                }
                const auto committed_before = a.committed;
                const auto aborted_before = a.aborted;
                std::uint64_t release_ns = 0;
                finish_transaction(index, locks, tid, writes, ok, a, stopped, diagnose ? &release_ns : nullptr, deneva_insert_trace(trace.config()));
                if (diagnose) {
                    auto& d = progress[worker];
                    const auto now = elapsed();
                    d.max_no_commit_ns = std::max(d.max_no_commit_ns, now - d.last_commit_ns);
                    d.max_release_ns = std::max(d.max_release_ns, release_ns);
                    if (a.committed != committed_before) { d.last_commit_ns = now; d.abort_streak = 0; }
                    else if (a.aborted != aborted_before) {
                        ++d.abort_streak; d.max_abort_streak = std::max(d.max_abort_streak, d.abort_streak);
                    }
                }
                if (stop_after_txn) break;
            }
            if (diagnose) {
                auto& d = progress[worker];
                d.max_no_commit_ns = std::max(d.max_no_commit_ns, elapsed() - d.last_commit_ns);
            }
        });
    }
    for (auto& worker : workers) worker.join();
    const auto result = merge_parts(parts, begin);
    // Emit only after all transactions ended. JSONL stays off the CSV channel.
    if (diagnose) for (size_t worker = 0; worker < worker_count; ++worker) {
        const auto& a = parts[worker]; const auto& d = progress[worker];
        std::cerr << "{\"kind\":\"hierarchy-progress\",\"worker\":" << worker
            << ",\"attempts\":" << a.tx << ",\"committed\":" << a.committed
            << ",\"aborted\":" << a.aborted << ",\"failed_transactions\":" << a.failed_tx
            << ",\"max_no_commit_ns\":" << d.max_no_commit_ns
            << ",\"max_abort_streak\":" << d.max_abort_streak << ",\"upgrade_requests\":0"
            << ",\"root_conflicts\":" << d.conflicts[0] << ",\"bucket_conflicts\":" << d.conflicts[1]
            << ",\"record_conflicts\":" << d.conflicts[2] << ",\"max_acquire_ns\":" << d.max_acquire_ns
            << ",\"max_release_ns\":" << d.max_release_ns << ",\"last_conflict\":";
        if (!d.has_conflict) std::cerr << "null";
        else std::cerr << "{\"phase\":" << d.last_conflict.phase
            << ",\"mode\":" << static_cast<unsigned>(d.last_conflict.mode)
            << ",\"range\":\"" << d.last_conflict.range.to_string() << "\"}";
        std::cerr << "}\n";
    }
    return result;
}

}  // namespace rrl
