#include "concurrency_control/aries_kvl/aries_kvl.h"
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

using namespace rrl::aries;
using Clock = std::chrono::steady_clock;
namespace {
struct Config {
    std::uint64_t keys=2097152, trace_txns=5000, ops=1, width=100, seed=8;
    unsigned threads=32, order=128, timeout_ms=100, max_attempts=1000;
    double theta=0.99, warmup=10, duration=10;
};
struct Op { bool insert; std::uint64_t key,end,value; };
using Trace=std::vector<std::vector<Op>>;
std::vector<Op> convert_transaction(const rrl::TransactionTrace& source) {
    std::vector<Op> operations;
    operations.reserve(source.operations.size());
    for(const auto& operation:source.operations)
        operations.push_back({operation.kind==rrl::OperationKind::Insert,
                              operation.key,operation.end_key,operation.value});
    return operations;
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


struct Stats {
    std::uint64_t commits=0,late_commits=0,attempts=0,deadlocks=0,timeouts=0;
    std::uint64_t exhausted=0,unfinished=0,errors=0,scans=0,inserts=0,late_inserts=0;
    std::uint64_t rows=0,checksum=0;
    double elapsed=0,drain=0;
    Stats& operator+=(const Stats& x) {
#define SUM(f) f+=x.f
        SUM(commits);SUM(late_commits);SUM(attempts);SUM(deadlocks);SUM(timeouts);
        SUM(exhausted);SUM(unfinished);SUM(errors);SUM(scans);SUM(inserts);SUM(late_inserts);SUM(rows);SUM(checksum);
#undef SUM
        return *this;
    }
};
Stats run(Index& index,const Trace& trace,const Config& c,double seconds,std::atomic<std::uint64_t>& rid,rrl::OfficialYcsbEStream* stream) {
    std::atomic<unsigned> ready{0};std::atomic<bool> go{false};
    Clock::time_point begin,deadline;
    std::vector<Stats> local(c.threads);std::vector<std::thread> workers;
    std::vector<std::exception_ptr> exceptions(c.threads);
    for(unsigned id=0;id<c.threads;++id)workers.emplace_back([&,id]{
        ++ready;while(!go.load(std::memory_order_acquire))std::this_thread::yield();
        rrl::TransactionTrace outstanding_stream_txn;
        bool stream_insert_reserved=false;
        try {
            auto& s=local[id];std::size_t pos=id;
            while(Clock::now()<deadline) {
                auto& streamed=outstanding_stream_txn;
                std::vector<Op> streamed_operations;
                const std::vector<Op>* operations=nullptr;
                if(stream) {
                    if(!stream->next(id,streamed,deadline))break;
                    stream_insert_reserved=!streamed.operations.empty() && streamed.operations.front().kind==rrl::OperationKind::Insert;
                    streamed_operations=convert_transaction(streamed);
                    operations=&streamed_operations;
                } else operations=&trace[pos];
                const auto& ops=*operations;
                const auto rid_base=rid.fetch_add(ops.size(),std::memory_order_relaxed);
                bool done=false,committed=false;
                for(unsigned attempt=0;attempt<c.max_attempts;++attempt) {
                    if(Clock::now()>=deadline){++s.unfinished;done=true;break;}
                    auto tx=index.begin();++s.attempts;
                    Status status=Status::Ok;bool expired=false;
                    std::uint64_t scans=0,inserts=0,rows=0,checksum=0;
                    for(std::size_t j=0;j<ops.size();++j) {
                        if(Clock::now()>=deadline){expired=true;break;}
                        const auto& op=ops[j];
                        if(op.insert) {
                            status=index.insert(*tx,{op.key,rid_base+j,op.value});
                            if(status==Status::Ok)++inserts;
                        } else {
                            Index::Cursor cursor;Entry entry;
                            status=index.open(*tx,op.key,Start::GreaterEqual,op.end,Stop::Less,cursor,entry);
                            while(status==Status::Ok) {
                                ++rows;checksum+=entry.value+entry.key+entry.rid;
                                if(Clock::now()>=deadline){expired=true;break;}
                                status=index.next(*tx,cursor,entry);
                            }
                            if(status==Status::NotFound)status=Status::Ok;
                            if(status==Status::Ok && !expired)++scans;
                        }
                        if(status!=Status::Ok || expired)break;
                    }
                    if(status==Status::Ok && !expired && Clock::now()<deadline) {
                        if(index.commit(*tx)!=Status::Ok)throw std::runtime_error("commit failed");
                        committed=true;
                        if(Clock::now()<deadline){++s.commits;s.scans+=scans;s.inserts+=inserts;s.rows+=rows;s.checksum+=checksum;}
                        else {++s.late_commits;s.late_inserts+=inserts;}
                        done=true;break;
                    }
                    if(index.abort(*tx)!=Status::Ok)throw std::runtime_error("abort failed");
                    if(status==Status::Deadlock)++s.deadlocks;
                    else if(status==Status::Timeout)++s.timeouts;
                    else if(status!=Status::Ok){++s.errors;throw std::runtime_error("unexpected operation status "+std::to_string(int(status)));}
                    if(expired || Clock::now()>=deadline){++s.unfinished;done=true;break;}
                }
                if(stream) {
                    stream->complete(id,streamed,committed);
                    stream_insert_reserved=false;
                }
                if(!done)++s.exhausted;
                pos+=c.threads;if(pos>=trace.size())pos=id;
            }
        } catch(...) {
            if(stream_insert_reserved && stream) {
                try {stream->complete(id,outstanding_stream_txn,false);} catch(...) {}
            }
            exceptions[id]=std::current_exception();
        }
    });
    while(ready.load()!=c.threads)std::this_thread::yield();
    begin=Clock::now();deadline=begin+std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(seconds));
    go.store(true,std::memory_order_release);
    for(auto& thread:workers)thread.join();
    const auto end=Clock::now();
    for(auto& error:exceptions)if(error)std::rethrow_exception(error);
    Stats total;for(const auto& s:local)total+=s;
    total.elapsed=seconds;total.drain=std::max(0.,std::chrono::duration<double>(end-deadline).count());
    return total;
}
void stats_json(const Stats& s) {
    std::cout<<"{\"commits\":"<<s.commits<<",\"tps\":"<<s.commits/s.elapsed
      <<",\"late_commits\":"<<s.late_commits<<",\"attempts\":"<<s.attempts
      <<",\"deadlocks\":"<<s.deadlocks<<",\"timeouts\":"<<s.timeouts
      <<",\"exhausted\":"<<s.exhausted<<",\"unfinished\":"<<s.unfinished<<",\"errors\":"<<s.errors
      <<",\"committed_scans\":"<<s.scans<<",\"committed_inserts\":"<<s.inserts<<",\"late_inserts\":"<<s.late_inserts
      <<",\"committed_scan_rows\":"<<s.rows<<",\"checksum\":"<<s.checksum
      <<",\"window_s\":"<<s.elapsed<<",\"drain_s\":"<<s.drain<<"}";
}
}  // namespace
int rrl::run_aries_kvl_adapter(const rrl::WorkloadTrace& shared_trace,
                                  const rrl::WorkloadConfig& workload,
                                  const rrl::PolicyRunConfig& policy,
                                  std::size_t order, rrl::OfficialYcsbEStream* stream) try {
    Config c;
    c.keys = workload.key_count;
    c.trace_txns = workload.transaction_count;
    c.ops = 1;
    c.width = workload.range_length;
    c.seed = workload.seed;
    c.threads = static_cast<unsigned>(workload.threads);
    c.order = static_cast<unsigned>(order);
    c.timeout_ms = static_cast<unsigned>(policy.wait_timeout_ms);
    c.max_attempts = static_cast<unsigned>(policy.max_attempts);
    c.theta = workload.zipf_theta;
    c.warmup = static_cast<double>(policy.warmup_seconds);
    c.duration = static_cast<double>(workload.duration_seconds);
    if (c.duration <= 0) throw std::invalid_argument("ARIES-KVL requires --duration");
    auto trace = convert_trace(shared_trace);
    std::uint64_t trace_inserts = 0;
    for (const auto& tx : trace)
        for (const auto& op : tx) trace_inserts += op.insert;
    std::cerr << "trace ready theta=" << c.theta << " inserts=" << trace_inserts
              << "/" << c.trace_txns << "\n";
    Index index(c.order, false, std::chrono::milliseconds(c.timeout_ms), policy.wait_policy);
    const auto load_start = Clock::now();
    for (std::uint64_t first = 0; first < c.keys; first += 4096) {
        auto tx = index.begin();
        for (auto rank = first; rank < std::min(c.keys, first + 4096); ++rank)
            if (index.insert(*tx, {rrl::workload_seed_key(shared_trace.config(), rank),
                                   rank + 1, rank}) != Status::Ok)
                throw std::runtime_error("initial load failed");
        if (index.commit(*tx) != Status::Ok)
            throw std::runtime_error("load commit failed");
    }
    const auto load_s = std::chrono::duration<double>(Clock::now() - load_start).count();
    if (!index.validate() || index.size() != c.keys)
        throw std::runtime_error("initial validation failed");
    std::atomic<std::uint64_t> rid{c.keys + 1};
    auto warm = run(index, trace, c, c.warmup, rid, stream);
    const auto warm_size = index.size();
    if (!index.validate() || warm_size != c.keys + warm.inserts + warm.late_inserts ||
        index.metrics().live_lock_names != 0)
        throw std::runtime_error("warmup validation/accounting failed");
    auto before = index.metrics();
    auto measure = run(index, trace, c, c.duration, rid, stream);
    const auto final_size = index.size();
    auto after = index.metrics();
    if (!index.validate() || final_size != warm_size + measure.inserts + measure.late_inserts ||
        after.live_lock_names != 0)
        throw std::runtime_error("measurement validation/accounting failed");
    std::cout << std::setprecision(12)
              << "{\"algorithm\":\"aries-kvl-paper\",\"policy\":\"" << wait_policy_name(policy.wait_policy) << "\""
              << ",\"theta\":" << c.theta << ",\"keys\":" << c.keys
              << ",\"threads\":" << c.threads << ",\"configured_txns\":" << c.trace_txns
              << ",\"transaction_source\":\"" << (stream ? "generated-stream" : "finite-trace") << "\""
              << ",\"ops_per_txn\":1,\"range_length\":" << c.width
              << ",\"seed\":" << c.seed << ",\"order\":" << c.order
              << ",\"load_s\":" << load_s << ",\"after_warmup_size\":" << warm_size
              << ",\"final_size\":" << final_size << ",\"height\":" << index.height()
              << ",\"valid\":true,\"warmup\":";
    stats_json(warm);
    std::cout << ",\"measurement\":";
    stats_json(measure);
    std::cout << ",\"metrics\":{\"lock_requests\":" << after.lock_requests-before.lock_requests
              << ",\"lock_waits\":" << after.lock_waits-before.lock_waits
              << ",\"scan_ns\":" << after.scan_ns-before.scan_ns
              << ",\"insert_ns\":" << after.insert_ns-before.insert_ns
              << ",\"lock_ns\":" << after.lock_ns-before.lock_ns
              << ",\"release_ns\":" << after.release_ns-before.release_ns
              << ",\"cursor_ns\":" << after.cursor_ns-before.cursor_ns
              << ",\"tree_latch_wait_ns\":" << after.tree_latch_wait_ns-before.tree_latch_wait_ns
              << ",\"wounds\":" << after.wounds-before.wounds
              << ",\"wound_aborts\":" << after.wound_aborts-before.wound_aborts
              << ",\"revalidations\":" << after.revalidations-before.revalidations
              << ",\"splits\":" << after.splits-before.splits
              << ",\"cursor_fast\":" << after.cursor_fast-before.cursor_fast
              << ",\"cursor_repositions\":" << after.cursor_repositions-before.cursor_repositions
              << "}}\n";
    return 0;
} catch (const std::exception& error) {
    std::cerr << "ERROR: " << error.what() << "\n";
    return 1;
}
