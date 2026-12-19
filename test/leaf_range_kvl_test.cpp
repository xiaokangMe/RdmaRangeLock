#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdio>
#include <thread>
#include <vector>

using namespace rrl::leaf;
using rrl::idx_key_t;

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}

std::uint64_t count_scan(Index& index, idx_key_t start, idx_key_t end) {
    auto tx = index.begin();
    std::vector<Entry> rows;
    require(index.scan(*tx, start, end, rows) == Status::Ok, "scan status");
    require(index.commit(*tx) == Status::Ok, "scan commit");
    return rows.size();
}

} // namespace

// Strict2PL: a scan holds the real leaf S until commit; an insert into the
// same leaf must conflict. After the scan commits, the insert succeeds and is
// visible to a later scan. No page version or commit validation is involved.
void strict_2pl_phantom() {
    Index index(8, Isolation::Strict2PL, WaitPolicy::NoWait);
    auto load = index.begin();
    for (idx_key_t key = 0; key < 100; ++key)
        require(index.insert(*load, {key, key + 1, key}) == Status::Ok, "strict2pl load");
    require(index.commit(*load) == Status::Ok, "strict2pl load commit");

    auto reader = index.begin();
    std::vector<Entry> rows;
    require(index.scan(*reader, 0, 100, rows) == Status::Ok, "strict2pl scan");
    auto writer = index.begin();
    require(index.insert(*writer, {50, 9001, 7}) == Status::Conflict,
            "scan leaf S blocks concurrent insert");
    require(index.abort(*writer) == Status::Ok, "strict2pl aborted writer");
    require(index.commit(*reader) == Status::Ok, "strict2pl scan commit");

    auto retry = index.begin();
    require(index.insert(*retry, {50, 9001, 7}) == Status::Ok, "insert after scan release");
    require(index.commit(*retry) == Status::Ok, "strict2pl insert commit");
    require(count_scan(index, 0, 100) == 101, "insert visible after scan commit");
    require(index.metrics().live_leaf_locks == 0, "strict2pl no leaked leaf locks");
    require(index.validate(), "strict2pl validate");
}

// A transaction that scans a leaf and then writes the same leaf upgrades S to
// X; a concurrent reader keeps S and forces the upgrade to conflict.
void strict_2pl_upgrade() {
    Index index(4, Isolation::Strict2PL, WaitPolicy::NoWait);
    auto load = index.begin();
    for (idx_key_t key = 0; key < 24; ++key)
        require(index.insert(*load, {key, key + 1, key}) == Status::Ok, "strict2pl upgrade load");
    require(index.commit(*load) == Status::Ok, "strict2pl upgrade load commit");

    auto first = index.begin();
    auto second = index.begin();
    std::vector<Entry> first_rows, second_rows;
    require(index.scan(*first, 0, 8, first_rows) == Status::Ok, "strict2pl first scan");
    require(index.scan(*second, 0, 8, second_rows) == Status::Ok, "strict2pl second scan");
    require(index.insert(*first, {4, 7001, 9}) == Status::Conflict,
            "concurrent S blocks S-to-X upgrade");
    require(index.abort(*first) == Status::Ok, "strict2pl upgrade abort");
    require(index.commit(*second) == Status::Ok, "strict2pl second commit");

    auto retry = index.begin();
    std::vector<Entry> retry_rows;
    require(index.scan(*retry, 0, 8, retry_rows) == Status::Ok, "strict2pl retry scan");
    require(index.insert(*retry, {4, 7001, 9}) == Status::Ok, "strict2pl retry upgrade");
    require(index.commit(*retry) == Status::Ok, "strict2pl retry commit");
    require(index.metrics().live_leaf_locks == 0, "strict2pl upgrade no leaked leaf locks");
    require(index.validate(), "strict2pl upgrade validate");
}

// Deneva double mode: the leaf lock is brief under ReadCommitted, so the
// per-row X held by the writer is what blocks a scan of that row; a scan of a
// disjoint range in the same index still proceeds.
void double_row_conflict() {
    Index index(8, Isolation::ReadCommitted, WaitPolicy::NoWait,
                std::chrono::milliseconds(100), Granularity::Double);
    auto load = index.begin();
    for (idx_key_t key = 0; key < 32; ++key)
        require(index.insert(*load, {key, key + 1, key}) == Status::Ok, "double load");
    require(index.commit(*load) == Status::Ok, "double load commit");

    auto writer = index.begin();
    require(index.insert(*writer, {17, 9001, 7}) == Status::Ok, "double insert key 17");

    auto reader = index.begin();
    std::vector<Entry> rows;
    require(index.scan(*reader, 0, 32, rows) == Status::Conflict,
            "double scan conflicts on row X");
    require(index.abort(*reader) == Status::Ok, "double reader abort");

    auto disjoint = index.begin();
    require(index.scan(*disjoint, 0, 16, rows) == Status::Ok,
            "double disjoint range proceeds");
    require(index.commit(*disjoint) == Status::Ok, "double disjoint commit");

    require(index.commit(*writer) == Status::Ok, "double writer commit");
    require(count_scan(index, 0, 32) == 33, "double insert visible");
    require(index.validate(), "double validate");
}

void double_metrics() {
    for (auto policy : {WaitPolicy::NoWait, WaitPolicy::WaitDie, WaitPolicy::WoundWait}) {
        Index index(8, Isolation::ReadCommitted, policy, std::chrono::milliseconds(1),
                    Granularity::Double);
        index.load({{10,1,1},{20,2,2},{30,3,3}});
        auto writer=index.begin(20);
        require(index.insert(*writer,{25,4,4})==Status::Ok,"metrics insert");
        auto reader=index.begin(10);
        std::vector<Entry> rows;
        auto before=index.metrics();
        require(index.scan(*reader,10,40,rows)==Status::Conflict,"partial scan");
        auto after=index.metrics();
        require(after.row_s_acquires-before.row_s_acquires==2 &&
                after.key_acquires-before.key_acquires==2 &&
                after.row_conflicts-before.row_conflicts==1,"partial lock metrics");
        require(index.wounded(*writer)==(policy==WaitPolicy::WoundWait),"wound policy");
        require(index.abort(*reader)==Status::Ok && index.abort(*writer)==Status::Ok,"cleanup");
        auto tx=index.begin();
        before=index.metrics();
        for(int pass=0;pass<2;++pass)
            require(index.scan(*tx,0,40,rows)==Status::Ok && rows.size()==3,"repeat scan");
        after=index.metrics();
        require(after.row_s_acquires-before.row_s_acquires==3 &&
                after.key_acquires-before.key_acquires==3,"no double counting");
        require(index.commit(*tx)==Status::Ok && index.validate(),"metrics complete");
    }
}

int main() {
    double_metrics();
    {
        // Single-thread load, cross-leaf cursor walk, duplicate keys.
        Index index(8);
        std::vector<Entry> expected;
        auto tx = index.begin();
        for (idx_key_t key = 0; key < 200; ++key) {
            require(index.insert(*tx, {key, key + 1, key}) == Status::Ok, "insert");
            expected.push_back({key, key + 1, key});
        }
        require(index.commit(*tx) == Status::Ok, "commit");
        require(index.validate(), "validate after load");
        require(index.size() == expected.size(), "size after load");

        auto read = index.begin();
        std::vector<Entry> rows;
        require(index.scan(*read, 37, 149, rows) == Status::Ok, "range scan");
        require(rows.size() == 112, "range scan row count");
        for (std::size_t i = 0; i < rows.size(); ++i)
            require(rows[i].key == 37 + i && rows[i].rid == 38 + i, "range scan order");
        require(index.commit(*read) == Status::Ok, "scan commit");

        auto dup = index.begin();
        require(index.insert(*dup, {100, 9001, 7}) == Status::Ok, "duplicate key insert");
        require(index.commit(*dup) == Status::Ok, "duplicate commit");
        auto dup_scan = index.begin();
        Entry first;
        Index::Cursor cursor;
        require(index.open(*dup_scan, 100, Start::GreaterEqual, 101, Stop::Less, cursor, first) ==
                    Status::Ok,
                "duplicate open");
        std::uint64_t seen = 1;
        Entry row;
        while (index.next(*dup_scan, cursor, row) == Status::Ok) ++seen;
        require(seen == 2, "duplicate key appears twice");
        require(index.commit(*dup_scan) == Status::Ok, "duplicate scan commit");
        require(index.validate(), "validate after duplicates");
    }

    {
        // Abort must remove physically inserted rows and release every lock.
        Index index(16);
        auto tx = index.begin();
        for (idx_key_t key = 0; key < 50; ++key)
            require(index.insert(*tx, {key, key + 1, key}) == Status::Ok, "abort insert");
        require(index.abort(*tx) == Status::Ok, "abort");
        require(index.size() == 0, "abort size");
        require(index.validate(), "abort validate");
        require(index.metrics().live_leaf_locks == 0, "abort live locks");
    }

    {
        // Concurrent inserts in YCSB-E-sized transactions (10 operations),
        // plus scans and contended duplicate inserts on one hot key.
        Index index(32);
        constexpr unsigned threads = 8;
        constexpr idx_key_t per_thread = 300;
        constexpr idx_key_t batch = 10;
        std::atomic<bool> failed{false};
        std::vector<std::thread> workers;
        for (unsigned id = 0; id < threads; ++id)
            workers.emplace_back([&, id] {
                for (idx_key_t base = 0; base < per_thread && !failed.load(); base += batch) {
                    bool committed = false;
                    for (unsigned attempt = 0; attempt < 20000 && !committed && !failed.load(); ++attempt) {
                        auto tx = index.begin();
                        bool ok = true;
                        for (idx_key_t n = base; n < std::min(per_thread, base + batch); ++n) {
                            const auto key = id * per_thread + n;
                            const auto status = index.insert(*tx, {key, key + 1, key});
                            if (status == Status::Conflict) {
                                ok = false;
                                break;
                            }
                            if (status != Status::Ok) {
                                failed.store(true);
                                return;
                            }
                        }
                        if (ok && index.commit(*tx) == Status::Ok) committed = true;
                        else index.abort(*tx);
                        if (!committed) std::this_thread::yield();
                    }
                    if (!committed) failed.store(true);
                }
                // Every worker inserts one RID under the same hot key.
                bool hot = false;
                for (unsigned attempt = 0; attempt < 20000 && !hot; ++attempt) {
                    auto tx = index.begin();
                    const auto status = index.insert(*tx, {5000, 7000 + id, id});
                    if (status == Status::Ok) {
                        if (index.commit(*tx) == Status::Ok) hot = true;
                    } else {
                        index.abort(*tx);
                        std::this_thread::yield();
                    }
                }
                if (!hot) failed.store(true);
            });
        for (auto& worker : workers) worker.join();
        require(!failed.load(), "concurrent insert failure");
        require(index.validate(), "concurrent validate");
        require(index.metrics().live_leaf_locks == 0, "concurrent live locks");
        const auto hot = count_scan(index, 5000, 5001);
        require(hot == threads, "hot key duplicate count");
        const auto total = count_scan(index, 0, 6000);
        require(total == threads * per_thread + threads, "concurrent total rows");
    }

    strict_2pl_phantom();
    strict_2pl_upgrade();
    double_row_conflict();

    std::puts("leaf-range KVL tests OK");
    return 0;
}
