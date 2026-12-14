#include "system/standalone/kvl_adapter.h"

#include "common/range.h"
#include "common/types.h"
#include "concurrency_control/aries_kvl/aries_kvl.h"
#include "concurrency_control/aries_kvl/kvl_lock_manager.h"
#include "storage/index/btree.h"
#include "txn/attempt_window.h"
#include "txn/policy_workload.h"
#include "txn/workload.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace rrl {
namespace {

using Clock = std::chrono::steady_clock;

struct Record {
    idx_key_t key;
    rid_t rid;
    std::uint64_t value;
};

using aries::Duration;
using aries::detail::Name;
using aries::Status;
using aries::detail::KvlLockManager;
using aries::detail::eof_name;
using aries::detail::key_name;

struct KvlTransaction {
    txnid_t id{0};
    std::uint64_t lock_partitions{0};
    std::uint64_t timeout_ms{0};
    std::vector<Record*> inserted;
};


struct WorkerStats {
    std::uint64_t commits{0}, late_commits{0}, aborts{0}, late_aborts{0};
    std::uint64_t attempts{0}, exhausted{0}, unfinished{0}, errors{0};
    std::uint64_t scans{0}, inserts{0}, late_inserts{0}, rows{0}, checksum{0};
};

struct RunStats {
    WorkerStats total;
    double elapsed{0}, drain{0};
};

struct Config {
    std::size_t keys{0};
    std::size_t threads{0};
    std::size_t order{0};
    std::uint64_t max_attempts{0};
    std::uint64_t timeout_ms{0};
    double warmup_seconds{0};
    double duration_seconds{0};
};

bool acquire(KvlLockManager& locks, KvlTransaction& transaction, Name name,
             LockMode mode, Duration duration, bool conditional,
             Clock::time_point deadline) {
    const auto lock_deadline = std::min(
        deadline, Clock::now() + std::chrono::milliseconds(transaction.timeout_ms));
    const auto result = locks.request(transaction.lock_partitions, transaction.id, name,
                                      mode, duration, conditional, lock_deadline);
    return result.status == Status::Ok;
}


bool acquire_read_range(BTreeIndex& index, KvlLockManager& locks, KvlTransaction& transaction,
                        const KeyRangeEnt& range, Clock::time_point deadline,
                        std::uint64_t& rows_read, std::uint64_t& checksum) {
    for (;;) {
        std::uint64_t attempt_rows = 0;
        std::uint64_t attempt_checksum = 0;
        std::optional<Name> blocked_name;
        idx_key_t last_locked_key = 0;
        bool have_last_locked_key = false;

        const bool completed = index.visit_range_latched(
            range, [&](const KeyValue* entry, bool in_range) {
                const Name name = entry == nullptr ? eof_name() : key_name(entry->key);
                if (entry == nullptr || !have_last_locked_key ||
                    last_locked_key != entry->key) {
                    const auto reply = locks.request(
                        transaction.lock_partitions, transaction.id, name,
                        LockMode::S, Duration::Commit, true, Clock::now());
                    if (reply.status != Status::Ok) {
                        blocked_name = name;
                        return IndexVisitDecision::Retry;
                    }
                    if (entry != nullptr) {
                        last_locked_key = entry->key;
                        have_last_locked_key = true;
                    }
                }

                if (entry == nullptr || !in_range)
                    return IndexVisitDecision::Stop;
                const auto* record = static_cast<const Record*>(entry->value);
                ++attempt_rows;
                attempt_checksum += record->value + entry->key + record->rid;
                return IndexVisitDecision::Continue;
            });
        if (completed) {
            rows_read = attempt_rows;
            checksum = attempt_checksum;
            return true;
        }
        if (!blocked_name) return false;

        const auto wait_deadline = std::min(
            deadline, Clock::now() + std::chrono::milliseconds(transaction.timeout_ms));
        const auto reply = locks.request(transaction.lock_partitions, transaction.id,
            *blocked_name, LockMode::S, Duration::Commit, false, wait_deadline);
        if (reply.status != Status::Ok || Clock::now() >= deadline) return false;
    }
}

bool insert_record(BTreeIndex& index, KvlLockManager& locks, KvlTransaction& transaction,
                   std::deque<Record>& records, std::mutex& records_mutex,
                   idx_key_t key, rid_t rid, std::uint64_t value,
                   Clock::time_point deadline) {
    if (!acquire(locks, transaction, Name{Name::Record, rid}, LockMode::X,
                 Duration::Commit, false, deadline)) return false;

    Record* record;
    {
        std::lock_guard<std::mutex> guard(records_mutex);
        records.push_back({key, rid, value});
        record = &records.back();
    }

    for (;;) {
        std::optional<Name> blocked_name;
        LockMode blocked_mode = LockMode::IX;
        const IndexInsertGuard guard = [&](const IndexKeyNeighbors& neighbors) {
            if (!neighbors.present) {
                const auto successor = neighbors.has_successor
                    ? key_name(neighbors.successor) : eof_name();
                const auto next_lock = locks.request(
                    transaction.lock_partitions, transaction.id, successor,
                    LockMode::IX, Duration::Commit, true, Clock::now());
                if (next_lock.status != Status::Ok) {
                    blocked_name = successor;
                    blocked_mode = LockMode::IX;
                    return false;
                }
            }

            const auto previous = locks.held(transaction.id, key_name(key));
            const auto key_mode = previous &&
                    (*previous == LockMode::S || *previous == LockMode::SIX ||
                     *previous == LockMode::X)
                ? LockMode::X : LockMode::IX;
            const auto key_lock = locks.request(
                transaction.lock_partitions, transaction.id, key_name(key),
                key_mode, Duration::Commit, true, Clock::now());
            if (key_lock.status != Status::Ok) {
                blocked_name = key_name(key);
                blocked_mode = key_mode;
                return false;
            }
            return true;
        };

        const auto result = index.insert_duplicate_guarded(key, record, guard);
        if (result == RCOK) {
            transaction.inserted.push_back(record);
            return true;
        }
        if (!blocked_name) return false;

        const auto wait_deadline = std::min(
            deadline, Clock::now() + std::chrono::milliseconds(transaction.timeout_ms));
        const auto waited = locks.request(transaction.lock_partitions, transaction.id,
            *blocked_name, blocked_mode, Duration::Commit, false, wait_deadline);
        if (waited.status != Status::Ok || Clock::now() >= deadline) return false;
    }
}

bool rollback(BTreeIndex& index, KvlTransaction& transaction) {
    bool okay = true;
    for (auto it = transaction.inserted.rbegin(); it != transaction.inserted.rend(); ++it) {
        if (index.erase_value((*it)->key, *it) != RCOK) okay = false;
    }
    transaction.inserted.clear();
    return okay;
}

RunStats run(BTreeIndex& index, const WorkloadTrace& trace, const Config& config,
             KvlLockManager& locks, std::deque<Record>& records, std::mutex& records_mutex,
             std::atomic<txnid_t>& next_txn, std::atomic<rid_t>& next_rid,
             double seconds, OfficialYcsbEStream* stream) {
    if (seconds <= 0) return {};
    std::atomic<unsigned> ready{0};
    std::atomic<bool> go{false};
    Clock::time_point deadline;
    std::vector<WorkerStats> local(config.threads);
    std::vector<std::thread> workers;
    workers.reserve(config.threads);

    for (std::size_t worker = 0; worker < config.threads; ++worker) {
        workers.emplace_back([&, worker] {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
            auto& stats = local[worker];
            std::size_t position = worker;
            try {
                run_transactions(stream, worker, deadline, [] { return true; },
                    [&](const TransactionTrace* streamed) {
                        const auto& request = streamed ? *streamed :
                            trace.transactions()[position % trace.transactions().size()];
                        KvlTransaction transaction;
                        bool done = false;
                        bool committed = false;
                        std::uint64_t attempts = 0;
                        transaction.inserted.reserve(request.operations.size());

                        AttemptWindow{deadline, config.max_attempts}.run(
                            [&](std::uint64_t, Clock::time_point) {
                                ++attempts;
                                transaction.lock_partitions = 0;
                                transaction.timeout_ms = config.timeout_ms;
                                transaction.inserted.clear();
                                transaction.id = next_txn.fetch_add(1, std::memory_order_relaxed);
                                ++stats.attempts;
                                bool okay = true;
                                std::uint64_t scans = 0, inserts = 0, rows_read = 0, checksum = 0;
                                const auto rid_base = next_rid.fetch_add(
                                    request.operations.size(), std::memory_order_relaxed);
                                std::size_t operation_index = 0;

                                for (const auto& operation : request.operations) {
                                    if (Clock::now() >= deadline) {
                                        okay = false;
                                        break;
                                    }
                                    if (operation.kind == OperationKind::Insert) {
                                        const auto rid = rid_base + operation_index;
                                        okay = insert_record(index, locks, transaction, records,
                                            records_mutex, operation.key, rid, operation.value, deadline);
                                        if (okay) ++inserts;
                                    } else {
                                        const auto range = KeyRangeEnt::half_open(
                                            operation.key, operation.end_key);
                                        std::uint64_t operation_rows = 0;
                                        std::uint64_t operation_checksum = 0;
                                        okay = acquire_read_range(index, locks, transaction,
                                            range, deadline, operation_rows, operation_checksum);
                                        if (okay) {
                                            rows_read += operation_rows;
                                            checksum += operation_checksum;
                                            ++scans;
                                        }
                                    }
                                    ++operation_index;
                                    if (!okay || locks.wounded(transaction.lock_partitions, transaction.id))
                                        break;
                                }

                                const bool wounded = locks.wounded(
                                    transaction.lock_partitions, transaction.id);
                                // Each scan consumes rows during its latch-coupled traversal
                                // after acquiring their S locks and the predicate's successor lock.
                                // Only a lock conflict restarts that operation after waiting.
                                if (okay && !wounded && Clock::now() < deadline) {
                                    committed = true;
                                    locks.finish(transaction.lock_partitions, transaction.id);
                                    if (Clock::now() < deadline) {
                                        ++stats.commits;
                                        stats.scans += scans;
                                        stats.inserts += inserts;
                                        stats.rows += rows_read;
                                        stats.checksum += checksum;
                                    } else {
                                        ++stats.late_commits;
                                        stats.late_inserts += inserts;
                                    }
                                    done = true;
                                    return false;
                                }

                                if (!rollback(index, transaction)) {
                                    ++stats.errors;
                                    throw std::runtime_error("KVL rollback failed");
                                }
                                locks.finish(transaction.lock_partitions, transaction.id);
                                if (Clock::now() < deadline) ++stats.aborts;
                                else ++stats.late_aborts;
                                if (Clock::now() >= deadline) {
                                    ++stats.unfinished;
                                    done = true;
                                    return false;
                                }
                                return true;
                            });

                        if (!done && attempts >= config.max_attempts) ++stats.exhausted;
                        else if (!done) ++stats.unfinished;
                        position += config.threads;
                        return committed;
                    });
            } catch (...) {
                ++stats.errors;
            }
        });
    }

    while (ready.load(std::memory_order_acquire) != config.threads) std::this_thread::yield();
    const auto begin = Clock::now();
    deadline = begin + std::chrono::duration_cast<Clock::duration>(
        std::chrono::duration<double>(seconds));
    go.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    const auto end = Clock::now();

    RunStats result;
    result.elapsed = seconds;
    result.drain = std::max(0.0, std::chrono::duration<double>(end - deadline).count());
    for (const auto& stats : local) {
#define SUM(field) result.total.field += stats.field
        SUM(commits); SUM(late_commits); SUM(aborts); SUM(late_aborts);
        SUM(attempts); SUM(exhausted); SUM(unfinished); SUM(errors);
        SUM(scans); SUM(inserts); SUM(late_inserts); SUM(rows); SUM(checksum);
#undef SUM
    }
    return result;
}

void write_stats(const RunStats& stats) {
    std::cout << "{\"commits\":" << stats.total.commits
              << ",\"tps\":" << (stats.elapsed > 0 ? stats.total.commits / stats.elapsed : 0)
              << ",\"late_commits\":" << stats.total.late_commits
              << ",\"attempts\":" << stats.total.attempts
              << ",\"aborted\":" << stats.total.aborts
              << ",\"late_aborts\":" << stats.total.late_aborts
              << ",\"exhausted\":" << stats.total.exhausted
              << ",\"unfinished\":" << stats.total.unfinished
              << ",\"errors\":" << stats.total.errors
              << ",\"committed_scans\":" << stats.total.scans
              << ",\"committed_inserts\":" << stats.total.inserts
              << ",\"late_inserts\":" << stats.total.late_inserts
              << ",\"committed_scan_rows\":" << stats.total.rows
              << ",\"checksum\":" << stats.total.checksum
              << ",\"window_s\":" << stats.elapsed
              << ",\"drain_s\":" << stats.drain << "}";
}

} // namespace

int run_aries_kvl_adapter(BTreeIndex& index, const std::string& index_name,
                          const WorkloadTrace& trace, const WorkloadConfig& workload,
                          const PolicyRunConfig& policy, std::size_t order,
                          OfficialYcsbEStream* stream) try {
    Config config;
    config.keys = workload.key_count;
    config.threads = workload.threads;
    config.order = order;
    config.max_attempts = policy.max_attempts;
    config.timeout_ms = policy.wait_timeout_ms;
    config.warmup_seconds = static_cast<double>(policy.warmup_seconds);
    config.duration_seconds = static_cast<double>(workload.duration_seconds);
    if (config.keys == 0 || trace.transactions().empty() || config.threads == 0)
        throw std::invalid_argument("ARIES/KVL shared index requires nonempty workload geometry");
    if (config.duration_seconds <= 0)
        throw std::invalid_argument("ARIES/KVL requires --duration");

    std::deque<Record> records;
    records.resize(config.keys);
    for (std::uint64_t rank = 0; rank < config.keys; ++rank) {
        const auto key = workload_seed_key(trace.config(), rank);
        records[rank] = {key, rank + 1, rank};
        if (index.insert(key, &records[rank]) != RCOK)
            throw std::runtime_error("shared-index initial load failed");
    }
    if (index.size() != config.keys)
        throw std::runtime_error("shared-index initial size mismatch");

    KvlLockManager locks(policy.wait_policy);
    std::mutex records_mutex;
    std::atomic<txnid_t> next_txn{1};
    std::atomic<rid_t> next_rid{config.keys + 1};
    auto warmup = run(index, trace, config, locks, records, records_mutex,
                      next_txn, next_rid, config.warmup_seconds, stream);
    auto measurement = run(index, trace, config, locks, records, records_mutex,
                           next_txn, next_rid, config.duration_seconds, stream);

    std::cout << std::setprecision(12)
              << "{\"algorithm\":\"aries-kvl-shared-index\",\"index\":\"" << index_name
              << "\",\"policy\":\"" << wait_policy_name(policy.wait_policy) << "\""
              << ",\"theta\":" << workload.zipf_theta
              << ",\"keys\":" << config.keys
              << ",\"threads\":" << config.threads
              << ",\"transaction_source\":\"" << (stream ? "generated-stream" : "finite-trace") << "\""
              << ",\"warmup\":";
    write_stats(warmup);
    std::cout << ",\"measurement\":";
    write_stats(measurement);
    const auto lock_metrics = locks.metrics();
    std::cout << ",\"lock_metrics\":{\"requests\":" << lock_metrics.requests
              << ",\"waits\":" << lock_metrics.waits << "}}\n";
    return measurement.total.errors ? 1 : 0;
} catch (const std::exception& error) {
    std::cerr << "ERROR: " << error.what() << "\n";
    return 1;
}

} // namespace rrl
