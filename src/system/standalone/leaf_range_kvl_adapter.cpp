#include <charconv>
#include <cstdlib>
#include "common/latency_histogram.h"
#include "txn/attempt_window.h"
#include "txn/window_metrics.h"
#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"
#include "workload/workload.h"
#include "system/standalone/kvl_adapter.h"
#include "txn/policy_workload.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

using namespace rrl::leaf;
using rrl::txnid_t;
using Clock = std::chrono::steady_clock;
namespace {
struct Config {
    std::uint64_t keys = 2097152, trace_txns = 5000, ops = 1, width = 100, seed = 8;
    unsigned threads = 32, order = 128, max_attempts = 1000, wait_timeout_ms = 100;
    rrl::InsertPlacement placement{};
    double theta = 0.99, warmup = 10, duration = 10;
    std::string isolation = "read-committed";
    std::string wait_policy = "no-wait";
};

struct Op {
    bool insert;
    std::uint64_t key, end, value;
};
using Trace = std::vector<std::vector<Op>>;

void convert_transaction(const rrl::TransactionTrace& source, std::vector<Op>& operations) {
    operations.clear();
    operations.reserve(source.operations.size());
    for(const auto& operation:source.operations)
        operations.push_back({operation.kind==rrl::OperationKind::Insert,
                              operation.key,operation.end_key,operation.value});
}
Trace convert_trace(const rrl::WorkloadTrace& source) {
    Trace trace;
    trace.reserve(source.transactions().size());
    for (const auto& transaction : source.transactions()) {
        auto& operations = trace.emplace_back();
        operations.reserve(transaction.operations.size());
        for (const auto& operation : transaction.operations) {
            operations.push_back({
                operation.kind == rrl::OperationKind::Insert,
                operation.key,
                operation.end_key,
                operation.value,
            });
        }
    }
    return trace;
}


struct alignas(64) Stats {
    rrl::WindowMetrics window;
    rrl::LatencyHistogram attempt, logical, scan, insert;
    std::uint64_t commits = 0, late_commits = 0, attempts = 0;
    std::uint64_t aborted = 0, late_aborts = 0;
    std::uint64_t conflicts = 0, exhausted = 0, unfinished = 0, errors = 0;
    std::uint64_t wound_aborts = 0;
    std::uint64_t scans = 0, inserts = 0, late_inserts = 0, rows = 0, checksum = 0;
    double elapsed = 0, drain = 0;
    Stats& operator+=(const Stats& x) {
#define SUM(f) f += x.f
        window+=x.window;
        attempt.merge(x.attempt);
        logical.merge(x.logical);
        scan.merge(x.scan);
        insert.merge(x.insert);
        SUM(commits); SUM(late_commits); SUM(attempts); SUM(conflicts); SUM(exhausted);
        SUM(aborted); SUM(late_aborts);
        SUM(unfinished); SUM(errors); SUM(wound_aborts);
        SUM(scans); SUM(inserts); SUM(late_inserts);
        SUM(rows); SUM(checksum);
#undef SUM
        return *this;
    }
};

Stats run(Index& index, const Trace& trace, const Config& c, double seconds,
          std::atomic<std::uint64_t>& rid, rrl::OfficialYcsbEStream* stream) {
    if(seconds==0)return {}; // no RPC warmup phase was negotiated
    std::atomic<unsigned> ready{0};
    std::atomic<bool> go{false};
    Clock::time_point deadline;
    std::vector<Stats> local(c.threads);
    std::vector<std::thread> workers;
    std::vector<std::exception_ptr> exceptions(c.threads);
    // Stable logical transaction ages: retries of the same trace transaction
    // keep the original age, so wait-die/wound-wait do not make a retried
    // transaction younger on every attempt.
    std::vector<txnid_t> age_order(trace.size());
    for (std::size_t i = 0; i < age_order.size(); ++i) age_order[i] = i;
    std::mt19937_64 age_rng(0x5eed5eed);
    std::shuffle(age_order.begin(), age_order.end(), age_rng);
    std::vector<txnid_t> ages(trace.size());
    for (std::size_t i = 0; i < ages.size(); ++i) ages[i] = (1ull << 32) + age_order[i];
    for (unsigned id = 0; id < c.threads; ++id)
        workers.emplace_back([&, id] {
            ++ready;
            while (!go.load(std::memory_order_acquire)) std::this_thread::yield();

            try {
                auto& s = local[id];
                std::size_t pos = id;
                std::vector<Entry> scan_rows;
                std::vector<Op> streamed_operations;
                rrl::run_transactions(stream,id,deadline,[]{return true;},[&](const rrl::TransactionTrace* request) {
                    const std::vector<Op>* operations=nullptr;
                    if(request) {
                        convert_transaction(*request,streamed_operations);
                        operations=&streamed_operations;
                    } else operations=&trace[pos];
                    const auto& ops=*operations;
                    // Read-only requests never publish a RID.
                    const auto rid_base = ops.size()==1 && !ops.front().insert ? 0 :
                        rid.fetch_add(ops.size(), std::memory_order_relaxed);
                    bool done = false, committed = false;
                    unsigned attempts = 0;
                    // Exclude generation and trace conversion. Include every abort,
                    // retry and yield through the successful in-window commit.
                    const auto logical_start = Clock::now();
                    rrl::AttemptWindow{deadline,c.max_attempts}.run([&](std::uint64_t, Clock::time_point started) {
                        ++attempts;
                        auto tx = index.begin(request ? request->txn_id : ages[pos], attempts > 1);
                        ++s.attempts;
                        Status status = Status::Ok;
                        bool expired = false;
                        std::uint64_t scans = 0, inserts = 0, rows = 0, checksum = 0;
                        for (std::size_t j = 0; j < ops.size(); ++j) {
                            if (Clock::now() >= deadline) {
                                expired = true;
                                break;
                            }
                            const auto& op = ops[j];
                            if (op.insert) {
                                status = index.insert(*tx, {op.key, rid_base + j, op.value});
                                if (status == Status::Ok) ++inserts;
                            } else {
                                status = index.scan(*tx, op.key, op.end, scan_rows);
                                if (status == Status::Ok) {
                                    ++scans;
                                    rows += scan_rows.size();
                                    for (const auto& entry : scan_rows)
                                        checksum += entry.value + entry.key + entry.rid;
                                }
                                if (Clock::now() >= deadline) expired = true;
                            }
                            if (status == Status::Ok && index.wounded(*tx)) {
                                ++s.wound_aborts;
                                status = Status::Conflict;
                            }
                            if (status != Status::Ok || expired) break;
                        }
                        if (status == Status::Ok && !expired && Clock::now() < deadline) {
                            const auto commit_status = index.commit(*tx);
                            if (commit_status == Status::Conflict) {
                                const auto ended=Clock::now();
                                if (ended < deadline) {
                                    ++s.aborted;
                                    if(request)s.window.finish(*request,c.placement,false,attempts==c.max_attempts,0,ended-started);
                                } else ++s.late_aborts;
                                ++s.conflicts;
                                if (ended >= deadline) {
                                    ++s.unfinished;
                                    done = true;
                                    return false;
                                }
                                std::this_thread::yield();
                                return true;
                            }
                            if (commit_status != Status::Ok)
                                throw std::runtime_error("commit failed");
                            committed = true;
                            const auto ended=Clock::now();
                            if (ended < deadline) {
                                ++s.commits;
                                const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    ended - logical_start).count();
                                s.logical.add(elapsed);
                                s.attempt.add(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    ended - started).count());
                                if (ops.size() == 1) (inserts ? s.insert : s.scan).add(elapsed);
                                if(request)s.window.finish(*request,c.placement,true,false,rows,ended-started);
                                s.scans += scans;
                                s.inserts += inserts;
                                s.rows += rows;
                                s.checksum += checksum;
                            } else {
                                ++s.late_commits;
                                s.late_inserts += inserts;
                            }
                            done = true;
                            return false;
                        }
                        if (index.abort(*tx) != Status::Ok)
                            throw std::runtime_error("abort failed");
                        const auto ended=Clock::now();
                        if (ended < deadline) {
                            ++s.aborted;
                            if(request)s.window.finish(*request,c.placement,false,attempts==c.max_attempts,0,ended-started);
                            if (status==Status::Conflict && !expired)
                                index.observe_failure(std::chrono::duration_cast<std::chrono::nanoseconds>(ended-started).count(), tx.get());
                        } else ++s.late_aborts;
                        if (status == Status::Conflict) ++s.conflicts;
                        else if (status != Status::Ok) {
                            ++s.errors;
                            throw std::runtime_error("unexpected operation status " +
                                                     std::to_string(int(status)));
                        }
                        if (expired || ended >= deadline) {
                            ++s.unfinished;
                            done = true;
                            return false;
                        }
                        std::this_thread::yield();
                        return true;
                    });
                    if (!done && attempts < c.max_attempts) { ++s.unfinished; done = true; }
                    if (!done) ++s.exhausted;
                    pos += c.threads;
                    if (pos >= trace.size()) pos = id;
                    return committed;
                });
            } catch (...) {
                exceptions[id] = std::current_exception();
            }
        });
    while (ready.load() != c.threads) std::this_thread::yield();
    const auto begin = Clock::now();
    deadline = begin + std::chrono::duration_cast<Clock::duration>(
                           std::chrono::duration<double>(seconds));
    go.store(true, std::memory_order_release);
    for (auto& thread : workers) thread.join();
    const auto end = Clock::now();
    for (auto& error : exceptions)
        if (error) std::rethrow_exception(error);
    Stats total;
    for (const auto& s : local) total += s;
    total.elapsed = seconds;
    total.drain = std::max(0., std::chrono::duration<double>(end - deadline).count());
    return total;
}

void stats_json(const Stats& s) {
    std::cout << "{\"commits\":" << s.commits << ",\"tps\":" << (s.elapsed>0 ? s.commits / s.elapsed : 0)
              << ",\"late_commits\":" << s.late_commits << ",\"attempts\":" << s.attempts
              << ",\"aborted\":" << s.aborted << ",\"late_aborts\":" << s.late_aborts
              << ",\"conflicts\":" << s.conflicts << ",\"wound_aborts\":" << s.wound_aborts
              << ",\"exhausted\":" << s.exhausted
              << ",\"unfinished\":" << s.unfinished << ",\"errors\":" << s.errors
              << ",\"committed_scans\":" << s.scans << ",\"committed_inserts\":" << s.inserts
              << ",\"late_inserts\":" << s.late_inserts
              << ",\"committed_scan_rows\":" << s.rows << ",\"checksum\":" << s.checksum
              << ",\"final_rollbacks\":" << s.window.final_rollbacks
              << ",\"committed_scan_ns\":" << s.window.committed_scan_ns
              << ",\"committed_insert_ns\":" << s.window.committed_insert_ns
              << ",\"aborted_attempt_ns\":" << s.window.aborted_attempt_ns
              << ",\"scan_attempts\":" << s.window.scan_attempts
              << ",\"insert_attempts\":" << s.window.insert_attempts
              << ",\"scan_rollbacks\":" << s.window.scan_rollbacks
              << ",\"insert_rollbacks\":" << s.window.insert_rollbacks
              << ",\"hot_inserts\":" << s.window.hot_inserts
              << ",\"hot_fallbacks\":" << s.window.hot_fallbacks
              << ",\"hot_offset_sum\":" << s.window.hot_offset_sum
              << ",\"window_s\":" << s.elapsed << ",\"drain_s\":" << s.drain;
    auto emit=[](const char* name,const rrl::LatencySummary& h) {
        std::cout << ",\"" << name << "\":{\"count\":" << h.count << ",\"total_ns\":" << h.total_ns
                  << ",\"p50_ns\":" << h.p50_ns << ",\"p95_ns\":" << h.p95_ns
                  << ",\"p99_ns\":" << h.p99_ns << ",\"p999_ns\":" << h.p999_ns << ",\"max_ns\":" << h.max_ns << "}";
    };
    emit("successful_attempt",s.attempt.summary());
    emit("logical_completion",s.logical.summary());
    emit("logical_scan",s.scan.summary());
    emit("logical_insert",s.insert.summary());
    std::cout << "}";
}
}  // namespace

int rrl::run_leaf_range_kvl_adapter(const rrl::WorkloadTrace& shared_trace,
                                       const rrl::WorkloadConfig& workload,
                                       const rrl::PolicyRunConfig& policy,
                                       std::size_t order, bool double_range, rrl::OfficialYcsbEStream* stream, bool middle, bool spin_keys, bool adaptive, bool latch_only, bool gap) try {
    Config c;
    c.placement=workload.insert_placement;
    c.keys = workload.key_count;
    c.trace_txns = workload.transaction_count;
    c.ops = 1;
    c.width = workload.range_length;
    c.seed = workload.seed;
    c.threads = static_cast<unsigned>(workload.threads);
    c.order = static_cast<unsigned>(order);
    c.max_attempts = static_cast<unsigned>(policy.max_attempts);
    c.wait_timeout_ms = static_cast<unsigned>(policy.wait_timeout_ms);
    c.theta = workload.zipf_theta;
    c.warmup = static_cast<double>(policy.warmup_seconds);
    c.duration = static_cast<double>(workload.duration_seconds);
    if (c.duration <= 0) throw std::invalid_argument("leaf-range KVL requires --duration");
    c.isolation = latch_only ? "latch-only" : "strict-2pl";
    c.wait_policy = policy.wait_policy == rrl::WaitPolicy::WaitDie ? "wait-die" :
                    policy.wait_policy == rrl::WaitPolicy::WoundWait ? "wound-wait" : "no-wait";
    auto trace = convert_trace(shared_trace);
    std::uint64_t trace_inserts = 0;
    for (const auto& tx : trace)
        for (const auto& op : tx) trace_inserts += op.insert;
    const auto isolation = latch_only ? leaf::Isolation::LatchOnly : leaf::Isolation::Strict2PL;
    const auto wait_policy = policy.wait_policy == rrl::WaitPolicy::WaitDie ? leaf::WaitPolicy::WaitDie :
        policy.wait_policy == rrl::WaitPolicy::WoundWait ? leaf::WaitPolicy::WoundWait : leaf::WaitPolicy::NoWait;
    std::size_t leaf_capacity = c.order - 1;
    if (const char* value = std::getenv("RRL_DENEVA_LEAF_CAPACITY")) {
        const auto end = value + std::char_traits<char>::length(value);
        const auto result = std::from_chars(value, end, leaf_capacity);
        if (result.ec != std::errc{} || result.ptr != end || leaf_capacity < 3)
            throw std::invalid_argument("RRL_DENEVA_LEAF_CAPACITY must be an integer >= 3");
    }
    using G = leaf::Granularity;
    const bool mixed = adaptive && !gap;
    const char* requested = std::getenv("RRL_MIXED_PLAN");
    const std::string plan = mixed && requested ? requested : "exact";
    auto layout = gap ? G::AdaptiveGap : middle ? G::Middle :
                  double_range ? G::Double : G::Single;
    if (mixed) {
        if (plan == "exact") layout = G::Mixed;
        else if (plan == "partial") layout = G::MixedCost;
        else if (plan == "price") layout = G::MixedPrice;
        else if (plan == "heat") layout = G::MixedHeat;
        else if (plan == "marginal") layout = G::MixedMarginal;
        else throw std::invalid_argument("RRL_MIXED_PLAN expects exact, partial, price, heat or marginal");
    }
    const char* split = std::getenv("RRL_MIXED_SPLIT");
    const std::string latch_mode = mixed && split ? split : "blocking";
    if (latch_mode != "blocking" && latch_mode != "recheck" &&
        latch_mode != "hint" && latch_mode != "hint-detach")
        throw std::invalid_argument("RRL_MIXED_SPLIT expects blocking, recheck, hint or hint-detach");
    const auto latch = latch_mode == "hint-detach" ? leaf::SplitLatch::HintDetach :
                       latch_mode == "hint" ? leaf::SplitLatch::FullHint :
                       latch_mode == "recheck" ? leaf::SplitLatch::Recheck : leaf::SplitLatch::Blocking;
    const char* gauge_env = std::getenv("RRL_DENEVA_LOCK_GAUGE");
    const std::string gauge = gauge_env ? gauge_env : "exact";
    if (gauge != "exact" && gauge != "sharded")
        throw std::invalid_argument("RRL_DENEVA_LOCK_GAUGE expects exact or sharded");
    leaf::Index index(c.order, isolation, wait_policy,
                      std::chrono::milliseconds(c.wait_timeout_ms), layout, c.threads, leaf_capacity, latch,
                      gauge == "exact" ? leaf::LockGauge::Exact : leaf::LockGauge::Sharded);
    const auto load_start = Clock::now();
    std::vector<leaf::Entry> batch;
    batch.reserve(4096);
    for (std::uint64_t first = 0; first < c.keys; first += 4096) {
        batch.clear();
        for (auto rank = first; rank < std::min(c.keys, first + 4096); ++rank)
            batch.push_back({rrl::workload_seed_key(shared_trace.config(), rank), rank + 1, rank});
        index.load(batch);
    }
    const auto load_s = std::chrono::duration<double>(Clock::now() - load_start).count();
    if (!index.validate() || index.size() != c.keys)
        throw std::runtime_error("initial validation failed");
    std::atomic<std::uint64_t> rid{c.keys + 1};
    auto warm = run(index, trace, c, c.warmup, rid, stream);
    const auto warm_size = index.size();
    if (!index.validate() || warm_size != c.keys + warm.inserts + warm.late_inserts ||
        index.metrics().live_leaf_locks != 0)
        throw std::runtime_error("warmup validation/accounting failed");
    auto before = index.metrics();
    auto measure = run(index, trace, c, c.duration, rid, stream);
    const auto final_size = index.size();
    auto after = index.metrics();
    if (!index.validate() || final_size != warm_size + measure.inserts + measure.late_inserts ||
        after.live_leaf_locks != 0)
        throw std::runtime_error("measurement validation/accounting failed");
    if (latch_only && (after.leaf_s_acquires || after.leaf_x_acquires || after.parent_s_acquires ||
        after.parent_x_acquires || after.key_acquires || after.row_s_acquires || after.row_x_acquires ||
        after.adaptive_is || after.adaptive_ix || after.peak_leaf_locks))
        throw std::runtime_error("transaction lock acquired in Deneva baseline");
    const char* algorithm = latch_only ? "deneva-lock-free" : gap ? "deneva-adaptive-gap" : adaptive ? "deneva-adaptive-range-lock" : middle ? "deneva-middle-range-lock" : double_range ? "deneva-double-range-lock"
                                         : "deneva-single-range-lock";
    std::cout << std::setprecision(12)
              << "{\"algorithm\":\"" << algorithm << "\",\"isolation\":\"" << c.isolation << "\""
              << ",\"wait_policy\":\"" << c.wait_policy << "\",\"theta\":" << c.theta
              << ",\"keys\":" << c.keys << ",\"threads\":" << c.threads
              << ",\"insert_placement\":\"" << rrl::insert_placement_name(c.placement) << "\""
              << ",\"configured_txns\":" << c.trace_txns
              << ",\"stream_keys_wait\":\"" << (stream ? (spin_keys ? "spin-both" : "blocking") : "n/a") << "\""
              << ",\"transaction_source\":\"" << (stream ? "generated-stream" : "finite-trace") << "\""
              << ",\"ops_per_txn\":1"
              << ",\"range_length\":" << c.width << ",\"seed\":" << c.seed
              << ",\"leaf_capacity\":" << leaf_capacity
              << ",\"order\":" << c.order << ",\"finite_trace_insert_sample\":" << trace_inserts
              << ",\"finite_trace_operation_sample\":" << c.trace_txns << ",\"load_s\":" << load_s
              << ",\"after_warmup_size\":" << warm_size << ",\"final_size\":" << final_size
              << ",\"height\":" << index.height() << ",\"valid\":true,\"warmup\":";
    stats_json(warm);
    std::cout << ",\"measurement\":";
    stats_json(measure);
    std::cout << ",\"metrics\":{\"leaf_s_acquires\":"
              << after.leaf_s_acquires - before.leaf_s_acquires
              << ",\"lock_gauge\":\"" << gauge << "\""
              << ",\"live_leaf_locks\":" << after.live_leaf_locks
              << ",\"peak_leaf_locks\":" << (after.peak_tracked ? std::to_string(after.peak_leaf_locks) : "null");
    if (mixed) {
        std::cout << ",\"range_plan\":\"mixed\",\"mixed_plan\":\"" << plan << "\"";
        std::cout << ",\"split_latch\":\"" << latch_mode << "\""
                  << ",\"full_hint_hits\":" << after.full_hint_hits - before.full_hint_hits
                  << ",\"full_hint_splits\":" << after.full_hint_splits - before.full_hint_splits
                  << ",\"detached_waits\":" << after.detached_waits - before.detached_waits
                  << ",\"detached_restarts\":" << after.detached_restarts - before.detached_restarts;
        if (plan != "exact") std::cout << ",\"" << plan << "_enabled\":true";
    }
    std::cout << ",\"partial_parent_s\":" << after.partial_parent_s - before.partial_parent_s
              << ",\"mixed_covers\":" << after.mixed_covers - before.mixed_covers
              << ",\"adaptive_is\":" << after.adaptive_is - before.adaptive_is
              << ",\"adaptive_ix\":" << after.adaptive_ix - before.adaptive_ix
              << ",\"adaptive_fallbacks\":" << after.adaptive_fallbacks - before.adaptive_fallbacks
              << ",\"gap_reads\":" << after.gap_reads - before.gap_reads
              << ",\"gap_writes\":" << after.gap_writes - before.gap_writes
              << ",\"gap_words\":" << after.gap_words - before.gap_words;
    if (layout == G::MixedPrice || layout == G::MixedHeat || layout == G::MixedMarginal) {
        std::cout << ",\"ordinary_failures\":" << after.ordinary_failures - before.ordinary_failures
                  << ",\"ordinary_failure_ns\":" << after.ordinary_failure_ns - before.ordinary_failure_ns
                  << ",\"split_failures\":" << after.split_failures - before.split_failures
                  << ",\"stale_splits\":" << after.stale_splits - before.stale_splits
                  << ",\"split_search_ns\":" << after.split_search_ns - before.split_search_ns
                  << ",\"split_latch_ns\":" << after.split_latch_ns - before.split_latch_ns
                  << ",\"split_failure_ns\":" << after.split_failure_ns - before.split_failure_ns;
    }
    std::cout << ",\"page_lock_ns\":" << after.page_lock_ns
              << ",\"failure_ns\":" << after.failure_ns
              << ",\"word_ns\":" << after.word_ns
              << ",\"gap_write_words\":" << after.gap_write_words - before.gap_write_words
              << ",\"leaf_is\":" << after.leaf_is - before.leaf_is
              << ",\"leaf_ix\":" << after.leaf_ix - before.leaf_ix
              << ",\"parent_s_acquires\":" << after.parent_s_acquires - before.parent_s_acquires
              << ",\"parent_x_acquires\":" << after.parent_x_acquires - before.parent_x_acquires
              << ",\"leaf_x_acquires\":" << after.leaf_x_acquires - before.leaf_x_acquires
              << ",\"leaf_conflicts\":" << after.leaf_conflicts - before.leaf_conflicts
              << ",\"key_acquires\":" << after.key_acquires - before.key_acquires
              << ",\"key_conflicts\":" << after.key_conflicts - before.key_conflicts
              << ",\"key_waits\":" << after.key_waits - before.key_waits
              << ",\"row_s_acquires\":" << after.row_s_acquires - before.row_s_acquires
              << ",\"row_x_acquires\":" << after.row_x_acquires - before.row_x_acquires
              << ",\"row_conflicts\":" << after.row_conflicts - before.row_conflicts
              << ",\"directory_wait_ns\":" << after.directory_wait_ns - before.directory_wait_ns
              << ",\"scan_ns\":" << after.scan_ns - before.scan_ns
              << ",\"insert_ns\":" << after.insert_ns - before.insert_ns
              << ",\"lock_ns\":" << after.lock_ns - before.lock_ns
              << ",\"release_ns\":" << after.release_ns - before.release_ns
              << ",\"tree_latch_wait_ns\":" << after.tree_latch_wait_ns - before.tree_latch_wait_ns
              << ",\"wounds\":" << after.wounds - before.wounds
              << ",\"validation_aborts\":" << after.validation_aborts - before.validation_aborts
              << ",\"internal_splits\":" << after.internal_splits - before.internal_splits
              << ",\"splits\":" << after.splits - before.splits << "}}\n";
    return 0;
} catch (const std::exception& error) {
    std::cerr << "ERROR: " << error.what() << "\n";
    return 1;
}
