// Kimura, Graefe, Kuno (ADMS 2012) Figure 3 pilot.
//
// TPC-B teller table with sparse integer keys: 200 records use even keys
// 0,2,...,398 and odd keys are the gaps between them. A transaction performs
// four range scans followed by one value-only update of an existing key.
// The Exact Hit Ratio P chooses, independently for every scan, whether both
// endpoints are existing keys (hit) or both endpoints are gap keys (miss).
//
// ARIES/KVL uses the independent rrl::aries::Index action routines. Lomet KRL
// and Graefe prior-key modes use BTreeLatch plus the local LockManager through
// run_policy_workload. The trace is fixed (duration_seconds == 0); the run
// always executes exactly --txns logical transactions.

#include "common/types.h"
#include "concurrency_control/aries_kvl/aries_kvl.h"
#include "concurrency_control/lock_manager/lock_manager.h"
#include "storage/index/btree.h"
#include "txn/policy_workload.h"
#include "txn/workload.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace rrl;

namespace {

using Clock = std::chrono::steady_clock;

struct Config {
    std::string cc{"aries-kvl"};
    std::string wait_policy{"no-wait"};
    int p{0};
    std::size_t threads{6};
    std::size_t txns{100000};
    std::size_t keys{200};
    std::size_t seed{8};
    std::size_t runs{3};
    std::size_t range_keys{10};
    std::size_t order{128};
    std::uint64_t wait_timeout_ms{1000};
    std::uint64_t max_attempts{1000};
    std::string csv;
};

struct RunResult {
    std::uint64_t committed{0};
    std::uint64_t aborted{0};
    std::uint64_t attempts{0};
    std::uint64_t errors{0};
    double elapsed{0};
    double lock_calls_per_commit{0};
    double lock_call_ns_per_commit{0};
    double observe_calls_per_commit{0};
    double scan_calls_per_commit{0};
    double rows_scanned_per_commit{0};
    double tree_latch_wait_ns_per_commit{0};
    double named_lock_calls_per_commit{0};
    double named_shard_mutex_acquires_per_commit{0};
    bool valid{true};
};

WaitPolicy parse_wait_policy_arg(const std::string& value) {
    if (value == "no-wait") return WaitPolicy::NoWait;
    if (value == "wait-die") return WaitPolicy::WaitDie;
    if (value == "wound-wait") return WaitPolicy::WoundWait;
    throw std::invalid_argument("--wait-policy must be no-wait, wait-die, or wound-wait");
}

std::uint64_t parse_u64(const std::string& name, const std::string& value) {
    try {
        std::size_t used = 0;
        const auto parsed = std::stoull(value, &used);
        if (used != value.size()) throw std::invalid_argument("trailing input");
        return parsed;
    } catch (const std::exception&) {
        throw std::invalid_argument("invalid value for " + name + ": " + value);
    }
}

Config parse(int argc, char** argv) {
    Config c;
    for (int i = 1; i < argc; i += 2) {
        if (i + 1 >= argc) throw std::invalid_argument("missing value for " + std::string(argv[i]));
        const std::string key = argv[i];
        const std::string value = argv[i + 1];
        if (key == "--cc") c.cc = value;
        else if (key == "--wait-policy") c.wait_policy = value;
        else if (key == "--p") c.p = static_cast<int>(parse_u64(key, value));
        else if (key == "--threads") c.threads = parse_u64(key, value);
        else if (key == "--txns") c.txns = parse_u64(key, value);
        else if (key == "--keys") c.keys = parse_u64(key, value);
        else if (key == "--seed") c.seed = parse_u64(key, value);
        else if (key == "--runs") c.runs = parse_u64(key, value);
        else if (key == "--range-keys") c.range_keys = parse_u64(key, value);
        else if (key == "--order") c.order = parse_u64(key, value);
        else if (key == "--lock-timeout-ms") c.wait_timeout_ms = parse_u64(key, value);
        else if (key == "--max-attempts") c.max_attempts = parse_u64(key, value);
        else if (key == "--csv") c.csv = value;
        else throw std::invalid_argument("unknown option " + key);
    }
    if (c.cc != "aries-kvl" && c.cc != "lomet-krl" && c.cc != "graefe-modes")
        throw std::invalid_argument("--cc must be aries-kvl, lomet-krl, or graefe-modes");
    (void)parse_wait_policy_arg(c.wait_policy);
    if (c.p < 0 || c.p > 100) throw std::invalid_argument("--p must be 0..100");
    if (!c.threads || !c.txns || !c.runs || !c.order) throw std::invalid_argument("nonzero threads/txns/runs/order required");
    if (c.keys < 2 || !c.range_keys || c.keys <= c.range_keys + 1)
        throw std::invalid_argument("--keys must leave interior gaps around --range-keys");
    if (!c.wait_timeout_ms || !c.max_attempts) throw std::invalid_argument("nonzero lock timeout and retry bound required");
    return c;
}

std::uint64_t value_for(std::size_t txn, std::size_t op) {
    return (static_cast<std::uint64_t>(txn) + 1) * 0x9e3779b97f4a7c15ULL ^
           (static_cast<std::uint64_t>(op) + 1);
}

WorkloadTrace build_trace(const Config& c) {
    WorkloadConfig wc;
    wc.kind = WorkloadKind::YcsbA;
    wc.key_count = c.keys;
    wc.transaction_count = c.txns;
    wc.operations_per_transaction = 5;
    wc.range_length = c.range_keys;
    wc.threads = c.threads;
    wc.duration_seconds = 0;
    wc.seed = c.seed;

    std::mt19937_64 rng(c.seed);
    std::bernoulli_distribution exact(static_cast<double>(c.p) / 100.0);
    // Existing keys have ranks 0..keys-1 and physical key 2*rank.
    std::uniform_int_distribution<std::size_t> exact_start(0, c.keys - c.range_keys);
    // A gap query must stay strictly between existing keys: ranks 1..keys-2
    // bound both endpoints in odd (missing) keys.
    std::uniform_int_distribution<std::size_t> gap_start(1, c.keys - c.range_keys - 1);
    std::uniform_int_distribution<std::size_t> update_rank(0, c.keys - 1);

    std::vector<TransactionTrace> txns;
    txns.reserve(c.txns);
    for (std::size_t t = 0; t < c.txns; ++t) {
        TransactionTrace txn;
        txn.txn_id = t;
        txn.operations.reserve(5);
        for (std::size_t op = 0; op < 4; ++op) {
            const bool hit = exact(rng);
            const auto start_rank = hit ? exact_start(rng) : gap_start(rng);
            const auto end_rank = start_rank + c.range_keys;
            const idx_key_t start = 2 * start_rank + (hit ? 0 : 1);
            const idx_key_t end = 2 * end_rank + (hit ? 0 : 1);
            txn.operations.push_back({OperationKind::RangeRead, start, end, 0});
        }
        const auto rank = update_rank(rng);
        txn.operations.push_back({OperationKind::Update, 2 * rank, 0, value_for(t, 4)});
        txns.push_back(std::move(txn));
    }
    return WorkloadTrace::from_transactions(wc, std::move(txns));
}

struct ThreadStats {
    std::uint64_t committed{0}, aborted{0}, attempts{0}, errors{0};
};

RunResult run_aries(const WorkloadTrace& trace, const Config& c) {
    rrl::aries::Index index(c.order, false, std::chrono::milliseconds(c.wait_timeout_ms));
    std::vector<rrl::aries::Entry> initial;
    initial.reserve(c.keys);
    for (std::size_t rank = 0; rank < c.keys; ++rank)
        initial.push_back({2 * rank, rank + 1, 2 * rank});
    index.load(initial);
    if (!index.validate() || index.size() != c.keys)
        throw std::runtime_error("ARIES/KVL initial load validation failed");

    std::atomic<std::size_t> ready{0};
    std::atomic<bool> go{false};
    std::vector<ThreadStats> local(c.threads);
    std::vector<std::exception_ptr> failures(c.threads);
    std::vector<std::thread> workers;
    workers.reserve(c.threads);
    const auto& txns = trace.transactions();
    for (std::size_t id = 0; id < c.threads; ++id) {
        workers.emplace_back([&, id] {
            try {
                ++ready;
                while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
                auto& stats = local[id];
                for (std::size_t i = id; i < txns.size(); i += c.threads) {
                    const auto& txn = txns[i];
                    bool committed = false;
                    for (std::uint64_t attempt = 0; attempt < c.max_attempts; ++attempt) {
                        ++stats.attempts;
                        auto tx = index.begin();
                        rrl::aries::Status status = rrl::aries::Status::Ok;
                        for (const auto& op : txn.operations) {
                            if (op.kind == rrl::OperationKind::RangeRead) {
                                rrl::aries::Index::Cursor cursor;
                                rrl::aries::Entry row;
                                status = index.open(*tx, op.key, rrl::aries::Start::GreaterEqual,
                                                    op.end_key, rrl::aries::Stop::Less, cursor, row);
                                while (status == rrl::aries::Status::Ok)
                                    status = index.next(*tx, cursor, row);
                                if (status == rrl::aries::Status::NotFound) status = rrl::aries::Status::Ok;
                            } else if (op.kind == rrl::OperationKind::Update) {
                                const rid_t rid = static_cast<rid_t>(op.key / 2 + 1);
                                status = index.update(*tx, {op.key, rid, op.value});
                            } else {
                                status = rrl::aries::Status::Invalid;
                            }
                            if (status != rrl::aries::Status::Ok) break;
                        }
                        if (status == rrl::aries::Status::Ok) {
                            if (index.commit(*tx) != rrl::aries::Status::Ok) {
                                ++stats.errors;
                                break;
                            }
                            ++stats.committed;
                            committed = true;
                            break;
                        }
                        if (index.abort(*tx) != rrl::aries::Status::Ok) {
                            ++stats.errors;
                            break;
                        }
                        if (status == rrl::aries::Status::Deadlock || status == rrl::aries::Status::Timeout) {
                            ++stats.aborted;
                            // Fixed worker partitions can reproduce the same wait
                            // cycle on every retry. Back off briefly so the holder
                            // (and other workers) can make progress.
                            if ((attempt & 7u) == 7u)
                                std::this_thread::sleep_for(std::chrono::microseconds(
                                    20 + (id * 37 + attempt * 13) % 80));
                            else
                                std::this_thread::yield();
                        } else {
                            ++stats.errors;
                            break;
                        }
                    }
                    if (!committed) ++stats.errors;
                }
            } catch (...) {
                failures[id] = std::current_exception();
            }
        });
    }
    while (ready.load(std::memory_order_acquire) != c.threads) std::this_thread::yield();
    const auto begin = Clock::now();
    go.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    const auto end = Clock::now();
    for (const auto& failure : failures)
        if (failure) std::rethrow_exception(failure);

    RunResult result;
    result.elapsed = std::chrono::duration<double>(end - begin).count();
    for (const auto& stats : local) {
        result.committed += stats.committed;
        result.aborted += stats.aborted;
        result.attempts += stats.attempts;
        result.errors += stats.errors;
    }

    const auto rows = index.inspect();
    std::set<std::pair<idx_key_t, rid_t>> pairs;
    bool duplicate = false;
    for (const auto& row : rows)
        duplicate = duplicate || !pairs.insert({row.key, row.rid}).second;
    if (!index.validate() || index.size() != c.keys || rows.size() != c.keys || duplicate) {
        ++result.errors;
        result.valid = false;
    }
    if (result.committed != c.txns) {
        ++result.errors;
        result.valid = false;
    }
    return result;
}

RunResult run_policy(const WorkloadTrace& trace, const Config& c, rrl::PolicyProtocol protocol,
                     WaitPolicy wait_policy) {
    rrl::BTreeLatch index;
    if (index.init(c.order) != RCOK) throw std::runtime_error("BTreeLatch init failed");
    std::vector<std::uint64_t> seed_values(c.keys);
    for (std::size_t rank = 0; rank < c.keys; ++rank) {
        seed_values[rank] = 2 * rank;
        if (index.insert(2 * rank, &seed_values[rank]) != RCOK)
            throw std::runtime_error("BTreeLatch seed failed");
    }
    if (index.size() != c.keys || !index.validate())
        throw std::runtime_error("BTreeLatch seed validation failed");

    rrl::NamedFastLockManager locks;
    locks.set_named_sharding(true);
    locks.set_named_fast_path(true);
    rrl::PolicyRunConfig cfg;
    cfg.protocol = protocol;
    cfg.wait_policy = wait_policy;
    cfg.max_attempts = c.max_attempts;
    cfg.wait_timeout_ms = c.wait_timeout_ms;
    cfg.use_coroutines = false;
    cfg.coroutines = 1;
    cfg.index_preloaded = true;
    cfg.kimura_single_cursor = true;
    const auto stats = rrl::run_policy_workload(index, locks, trace, cfg);

    RunResult result;
    result.committed = stats.committed;
    result.aborted = stats.aborted;
    result.attempts = stats.transactions;
    result.errors = stats.lock_errors + stats.index_errors + stats.lock_release_failures +
        stats.policy.logical_failed + stats.policy.unfinished;
    result.elapsed = static_cast<double>(stats.elapsed_ns) / 1e9;
    const double commits = result.committed ? static_cast<double>(result.committed) : 1.0;
    result.lock_calls_per_commit = static_cast<double>(stats.policy.lock_call.count) / commits;
    result.lock_call_ns_per_commit = static_cast<double>(stats.policy.lock_call.total_ns) / commits;
    result.observe_calls_per_commit = static_cast<double>(stats.observe_calls) / commits;
    result.scan_calls_per_commit = static_cast<double>(stats.scan_calls) / commits;
    result.rows_scanned_per_commit = static_cast<double>(stats.rows_scanned) / commits;
    // No per-page latch wait counter exists on BTreeIndex. This is the coarse
    // tree-access time around key_range_into + scan_range_into.
    result.tree_latch_wait_ns_per_commit = static_cast<double>(stats.tree_access_ns) / commits;
    result.named_lock_calls_per_commit = static_cast<double>(locks.named_lock_calls()) / commits;
    result.named_shard_mutex_acquires_per_commit =
        static_cast<double>(locks.named_shard_mutex_acquires()) / commits;
    if (index.size() != c.keys || !index.validate()) {
        ++result.errors;
        result.valid = false;
    }
    if (result.committed != c.txns) {
        ++result.errors;
        result.valid = false;
    }
    return result;
}

void append_csv(const Config& c, const std::string& policy, std::size_t run,
                const RunResult& result) {
    if (c.csv.empty()) return;
    std::ifstream probe(c.csv, std::ios::binary | std::ios::ate);
    const bool header = !probe || probe.tellg() <= 0;
    std::ofstream out(c.csv, std::ios::app);
    if (!out) throw std::runtime_error("cannot append CSV " + c.csv);
    if (header)
        out << "cc,policy,p,run,threads,txns,committed,aborted,abort_rate,tps,attempt_tps,"
               "lock_calls_per_commit,lock_call_ns_per_commit,observe_calls_per_commit,"
               "scan_calls_per_commit,rows_scanned_per_commit,tree_latch_wait_ns_per_commit,"
               "named_lock_calls_per_commit,named_shard_mutex_acquires_per_commit,"
               "errors,elapsed\n";
    const double tps = result.elapsed > 0 ? static_cast<double>(result.committed) / result.elapsed : 0.0;
    const double attempt_tps = result.elapsed > 0 ? static_cast<double>(result.attempts) / result.elapsed : 0.0;
    const double abort_rate = result.attempts ? static_cast<double>(result.aborted) / result.attempts : 0.0;
    out << c.cc << ',' << policy << ',' << c.p << ',' << run << ',' << c.threads << ',' << c.txns << ','
        << result.committed << ',' << result.aborted << ',' << std::fixed << std::setprecision(6)
        << abort_rate << ',' << std::setprecision(3) << tps << ',' << attempt_tps << ','
        << std::setprecision(6) << result.lock_calls_per_commit << ',' << result.lock_call_ns_per_commit
        << ',' << result.observe_calls_per_commit << ',' << result.scan_calls_per_commit
        << ',' << result.rows_scanned_per_commit << ',' << result.tree_latch_wait_ns_per_commit
        << ',' << result.named_lock_calls_per_commit << ','
        << result.named_shard_mutex_acquires_per_commit
        << ',' << result.errors << ',' << std::setprecision(6) << result.elapsed << '\n';
    if (!out) throw std::runtime_error("CSV write failed");
}

}  // namespace

int main(int argc, char** argv) try {
    const auto config = parse(argc, argv);
    const auto wait_policy = parse_wait_policy_arg(config.wait_policy);
    const std::string policy_label = config.cc == "aries-kvl" ? "aries-native" : config.wait_policy;
    const auto trace = build_trace(config);
    bool failed = false;
    for (std::size_t run = 0; run < config.runs; ++run) {
        RunResult result;
        if (config.cc == "aries-kvl") result = run_aries(trace, config);
        else if (config.cc == "lomet-krl")
            result = run_policy(trace, config, rrl::PolicyProtocol::LometKrl, wait_policy);
        else
            result = run_policy(trace, config, rrl::PolicyProtocol::GraefeModes, wait_policy);

        const double tps = result.elapsed > 0 ? static_cast<double>(result.committed) / result.elapsed : 0.0;
        const double attempt_tps = result.elapsed > 0 ? static_cast<double>(result.attempts) / result.elapsed : 0.0;
        const double abort_rate = result.attempts ? static_cast<double>(result.aborted) / result.attempts : 0.0;
        append_csv(config, policy_label, run, result);
        std::cout << std::setprecision(9)
                  << "{\"cc\":\"" << config.cc << "\",\"policy\":\"" << policy_label
                  << "\",\"p\":" << config.p
                  << ",\"run\":" << run << ",\"threads\":" << config.threads
                  << ",\"txns\":" << config.txns << ",\"committed\":" << result.committed
                  << ",\"aborted\":" << result.aborted << ",\"abort_rate\":" << abort_rate
                  << ",\"tps\":" << tps << ",\"attempt_tps\":" << attempt_tps
                  << ",\"lock_calls_per_commit\":" << result.lock_calls_per_commit
                  << ",\"lock_call_ns_per_commit\":" << result.lock_call_ns_per_commit
                  << ",\"observe_calls_per_commit\":" << result.observe_calls_per_commit
                  << ",\"scan_calls_per_commit\":" << result.scan_calls_per_commit
                  << ",\"rows_scanned_per_commit\":" << result.rows_scanned_per_commit
                  << ",\"tree_latch_wait_ns_per_commit\":" << result.tree_latch_wait_ns_per_commit
                  << ",\"named_lock_calls_per_commit\":" << result.named_lock_calls_per_commit
                  << ",\"named_shard_mutex_acquires_per_commit\":"
                  << result.named_shard_mutex_acquires_per_commit
                  << ",\"errors\":" << result.errors << ",\"elapsed\":" << result.elapsed
                  << ",\"valid\":" << (result.valid ? "true" : "false") << "}\n";
        if (!result.valid) failed = true;
    }
    return failed ? 1 : 0;
} catch (const std::exception& error) {
    std::cerr << "ERROR: " << error.what() << '\n';
    return 1;
}
