// Lomet VLDB 1993 KRL modes and Graefe TODS 2010 orthogonal key/gap modes.
// The test pins the mode tables to concrete lock plans and conflict outcomes,
// including the example used in the paper comparison: reading absent key 15.
#include "storage/index/btree.h"
#include "concurrency_control/lock_manager/lock_manager.h"
#include "../src/concurrency_control/key_range/key_range_plan.h"

#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
using namespace rrl;

void require(bool ok, const char* what) {
    if (!ok) throw std::runtime_error(what);
}

std::vector<detail::KeyRequest> plan(BTreeIndex& tree, PolicyProtocol protocol, Operation op) {
    detail::KeyObservation observed;
    require(detail::observe_keys(tree, op, observed), "stable key-neighbor snapshot");
    std::vector<detail::KeyRequest> requests;
    detail::key_plan(op, observed, protocol, requests);
    return requests;
}

RC acquire(IRangeLockManager& locks, txnid_t id,
           const std::vector<detail::KeyRequest>& requests) {
    for (const auto& request : requests) {
        const auto rc = locks.lock(id, request.mode, request.range, request.kind);
        if (rc != RCOK) return rc;
        // Instant checks (Lomet Table 8) are released immediately.
        if (request.instant && locks.unlock(id, request.range, request.kind) != RCOK) return ERROR;
    }
    return RCOK;
}

void clear(IRangeLockManager& locks) {
    require(locks.unlock_all(61001) == RCOK, "clean A");
    require(locks.unlock_all(61002) == RCOK, "clean B");
    require(locks.get_lock_count() == 0, "no residual locks");
}

void lomet_examples(BTreeIndex& tree, IRangeLockManager& locks) {
    constexpr txnid_t a = 61001, b = 61002;
    // Query absent key 15: Lomet locks the next-key KRL (10, 20] with S.
    auto read = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Read, 15, 0, 0});
    require(read.size() == 1, "one KRL for absent point read");
    require(read[0].mode == LockMode::LometS_N, "RangeS covering mode");
    require(read[0].range.to_string() == "(10,20]", "next-key KRL named by 20");
    require(read[0].kind == LockKind::LometKeyRange, "Lomet kind");
    require(acquire(locks, a, read) == RCOK, "Lomet reader");
    // The boundary key 20 is unnecessarily locked: its update conflicts.
    require(acquire(locks, b, plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::Update, 20, 0, 1})) == AbortConflict, "Lomet boundary false conflict");
    require(locks.unlock_all(b) == RCOK, "Lomet writer cleanup");
    // Key 10 is outside the KRL and remains updatable.
    const auto update10 = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Update, 10, 0, 1});
    require(update10.size() == 1 && update10[0].mode == LockMode::LometIU_X, "IU-X update mode");
    require(update10[0].range.to_string() == "(-inf,10]", "KRL range formatting");
    require(acquire(locks, b, update10) == RCOK, "Lomet neighbor update allowed");
    clear(locks);

    // Existing key read and update are key-level conflicts on the same KRL.
    auto read20 = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Read, 20, 0, 0});
    require(read20.size() == 1 && read20[0].mode == LockMode::LometIS_S, "IS-S key read");
    require(read20[0].range.to_string() == "(10,20]", "key read KRL");
    require(acquire(locks, a, read20) == RCOK, "Lomet existing read");
    require(acquire(locks, b, plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::Update, 20, 0, 1})) == AbortConflict, "key S versus key X");
    require(locks.unlock_all(b) == RCOK, "Lomet cleanup");
    clear(locks);

    // Insert 15 must conflict through the instant next-range check.
    require(acquire(locks, a, plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::Read, 15, 0, 0})) == RCOK, "Lomet phantom reader");
    const auto insert = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Insert, 15, 0, 1});
    require(insert.size() == 2, "Lomet insert has instant and commit locks");
    require(insert[0].instant && insert[0].mode == LockMode::LometIIn_N, "instant IIn- check");
    require(insert[1].mode == LockMode::LometIIn_X, "commit IIn-X lock");
    require(insert[1].range.to_string() == "(10,15]", "new KRL named by inserted key");
    require(acquire(locks, b, insert) == AbortConflict, "insert blocked by scanned KRL");
    require(locks.unlock_all(b) == RCOK, "Lomet insert cleanup");
    clear(locks);

    // Inserts at different positions in one gap retain IIn-IIn concurrency.
    auto insert15 = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Insert, 15, 0, 1});
    require(acquire(locks, a, insert15) == RCOK, "first insert");
    auto insert17 = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Insert, 17, 0, 1});
    require(acquire(locks, b, insert17) == RCOK, "inserts in one gap coexist");
    clear(locks);

    // Scan [12, 18) also takes the boundary KRL (10, 20] shared.
    const auto scan = plan(tree, PolicyProtocol::LometKrl, {OperationKind::RangeRead, 12, 18, 0});
    require(scan.size() == 1 && scan[0].range.to_string() == "(10,20]", "scan boundary KRL");
    require(acquire(locks, a, scan) == RCOK, "Lomet scan");
    require(acquire(locks, b, plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::Update, 20, 0, 1})) == AbortConflict, "scan versus boundary update");
    require(locks.unlock_all(b) == RCOK, "Lomet scan cleanup");
    clear(locks);

    // A half-open scan includes the KRL ending at its exclusive boundary.
    const auto scan10_30 = plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 10, 30, 0});
    require(scan10_30.size() == 3, "three KRLs covering [10,30) and the boundary");
    require(scan10_30[0].range.to_string() == "(-inf,10]", "first KRL");
    require(scan10_30[1].range.to_string() == "(10,20]", "middle KRL");
    require(scan10_30[2].range.to_string() == "(20,30]", "boundary KRL named by 30");
    clear(locks);

    // Scan-then-update in one transaction joins range S with key X. A second
    // scan of the same range must conflict on the updated key because a
    // covering range S also covers its upper key in S.
    const auto scan_own = plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 10, 30, 0});
    require(acquire(locks, a, scan_own) == RCOK, "own scan");
    require(acquire(locks, a, plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::Update, 20, 0, 1})) == RCOK, "own update joins");
    require(locks.get_lock_count(a) == 3, "covering S plus key X is one KRL entry");
    require(acquire(locks, b, plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 10, 30, 0})) == AbortConflict,
        "covering range protects the updated key");
    require(locks.unlock_all(b) == RCOK, "covering scan cleanup");
    clear(locks);
}

void graefe_examples(BTreeIndex& tree, IRangeLockManager& locks) {
    constexpr txnid_t a = 61001, b = 61002;
    // Query absent 15: gap-only NS on the prior key 10, key free.
    auto read = plan(tree, PolicyProtocol::GraefeModes, {OperationKind::Read, 15, 0, 0});
    require(read.size() == 1, "one orthogonal lock for absent point read");
    require(read[0].mode == LockMode::GraefeNS, "NS key-free gap-shared mode");
    require(read[0].range.to_string() == "(10,20)", "open gap (10,20)");
    require(acquire(locks, a, read) == RCOK, "Graefe reader");
    // Updating either neighboring key is compatible: NS versus XN.
    const auto update10 = plan(tree, PolicyProtocol::GraefeModes, {OperationKind::Update, 10, 0, 1});
    require(update10.size() == 1 && update10[0].mode == LockMode::GraefeXN, "XN update mode");
    require(update10[0].range.to_string() == "[10,10]", "key-only point scope");
    require(acquire(locks, b, update10) == RCOK, "NS and XN coexist on key 10");
    const auto update20 = plan(tree, PolicyProtocol::GraefeModes, {OperationKind::Update, 20, 0, 1});
    require(acquire(locks, b, update20) == RCOK, "NS and XN coexist on key 20");
    clear(locks);

    // Insert 15 is excluded by the shared gap through gap X.
    require(acquire(locks, a, plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Read, 15, 0, 0})) == RCOK, "Graefe phantom reader");
    const auto insert = plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Insert, 15, 0, 1});
    require(insert.size() == 2, "gap X position plus key X for the inserted key");
    require(insert[0].mode == LockMode::GraefeNX, "NX gap-exclusive insertion");
    require(insert[0].range.to_string() == "(10,20)", "insertion gap");
    require(acquire(locks, b, insert) == AbortConflict, "insert blocked by gap S");
    require(locks.unlock_all(b) == RCOK, "Graefe insert cleanup");
    clear(locks);

    // Figure 8 orthogonality: XS is compatible with NS.
    require(locks.lock(a, LockMode::GraefeNS, KeyRangeEnt::open(10, 20),
        LockKind::GraefeKeyRange) == RCOK, "NS gap reader");
    require(locks.lock(b, LockMode::GraefeXS, KeyRangeEnt::half_open(10, 20),
        LockKind::GraefeKeyRange) == RCOK, "XS key writer with shared gap");
    clear(locks);
    require(locks.lock(a, LockMode::GraefeXS, KeyRangeEnt::half_open(10, 20),
        LockKind::GraefeKeyRange) == RCOK, "XS holder");
    require(locks.lock(b, LockMode::GraefeXN, KeyRangeEnt::point(10),
        LockKind::GraefeKeyRange) == AbortConflict, "key X versus key X");
    require(locks.unlock_all(b) == RCOK, "Graefe orthogonality cleanup");
    clear(locks);

    // Scan [12,18) locks only the gap; no boundary key is locked.
    const auto scan = plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::RangeRead, 12, 18, 0});
    require(scan.size() == 1 && scan[0].mode == LockMode::GraefeNS, "gap-only scan");
    require(acquire(locks, a, scan) == RCOK, "Graefe scan");
    require(acquire(locks, b, plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Update, 20, 0, 1})) == RCOK, "no boundary false conflict");
    clear(locks);

    // Scan [10,30) reads keys 10 and 20: each gets key S plus its gap S.
    const auto scan_keys = plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::RangeRead, 10, 30, 0});
    require(scan_keys.size() == 2, "one unit per existing key");
    require(scan_keys[0].mode == LockMode::GraefeS, "SS mode");
    require(scan_keys[0].range.to_string() == "[10,20)", "key 10 and gap");
    require(scan_keys[1].range.to_string() == "[20,30)", "key 20 and gap");
    clear(locks);

    // An inclusive left boundary reads key 10; the exclusive right boundary
    // does not lock key 20 itself, so its update remains compatible.
    require(acquire(locks, a, plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::RangeRead, 10, 20, 0})) == RCOK, "scan [10,20)");
    require(acquire(locks, b, plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Update, 20, 0, 1})) == RCOK, "exclusive boundary key free");
    clear(locks);

    // Without visible ghosts this implementation retains gap X for inserts,
    // so two insertions in one gap conflict here unlike Graefe's ghost design.
    require(acquire(locks, a, plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Insert, 15, 0, 1})) == RCOK, "first Graefe insert");
    require(acquire(locks, b, plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Insert, 17, 0, 1})) == AbortConflict, "gap X serializes inserts");
    clear(locks);
}

void named_shard_examples() {
    constexpr txnid_t a = 61001, b = 61002;
    BTreeLatch tree;
    require(tree.init(4) == RCOK, "named tree init");
    std::uint64_t value = 1;
    require(tree.insert(10, &value) == RCOK, "named seed 10");
    require(tree.insert(1000, &value) == RCOK, "named seed 1000");

    LockManager locks;
    locks.set_bucket_width(64);
    locks.set_named_sharding(true);
    locks.reset_shard_diagnostics();

    // Lomet KRL is named by its upper boundary: the next key 1000.
    const auto read = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Read, 500, 0, 0});
    require(read.size() == 1 && read[0].range.has_name && read[0].range.name_key == 1000,
            "Lomet named read KRL");
    const auto hits = locks.shard_hits();
    const auto acquires = locks.shard_mutex_acquires();
    require(acquire(locks, a, read) == RCOK, "named Lomet read");
    require(locks.shard_hits() == hits + 1 && locks.shard_mutex_acquires() == acquires + 1,
            "named read hits exactly one shard");

    // Lomet insert intention ranges keep their unnamed all-shard path so a
    // later named scan cannot miss them across a split.
    const auto insert = plan(tree, PolicyProtocol::LometKrl, {OperationKind::Insert, 500, 0, 1});
    require(insert.size() == 2 && !insert[0].range.has_name && !insert[1].range.has_name,
            "Lomet insert remains full-shard");
    require(acquire(locks, b, insert) == AbortConflict, "scan blocks gap insert");
    require(locks.unlock_all(b) == RCOK && locks.unlock_all(a) == RCOK, "scan cleanup");
    require(acquire(locks, b, insert) == RCOK, "insert before scan");
    require(acquire(locks, a, read) == AbortConflict, "insert blocks later named scan");
    require(locks.unlock_all(a) == RCOK && locks.unlock_all(b) == RCOK, "insert cleanup");

    // Tail KRL falls back to the predecessor key.
    const auto tail = plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 2000, 3000, 0});
    require(tail.size() == 1 && tail[0].range.has_name && tail[0].range.name_key == 1000,
            "tail KRL named by predecessor");
    const auto tail_insert = plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::Insert, 2500, 0, 1});
    require(acquire(locks, a, tail) == RCOK, "tail scan");
    require(acquire(locks, b, tail_insert) == AbortConflict, "tail scan blocks insert");
    require(locks.unlock_all(b) == RCOK && locks.unlock_all(a) == RCOK, "tail cleanup");
    require(acquire(locks, b, tail_insert) == RCOK, "tail insert before scan");
    require(acquire(locks, a, tail) == AbortConflict, "tail insert blocks named scan");
    require(locks.unlock_all(a) == RCOK && locks.unlock_all(b) == RCOK, "tail insert cleanup");

    // Graefe units are anchored on the lower boundary, so all modes are named.
    const auto graefe_read = plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Read, 500, 0, 0});
    const auto graefe_insert = plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Insert, 500, 0, 1});
    require(graefe_read.size() == 1 && graefe_read[0].range.has_name &&
            graefe_read[0].range.name_key == 10, "Graefe named gap read");
    require(graefe_insert.size() == 2 && graefe_insert[0].range.has_name &&
            graefe_insert[0].range.name_key == 10 &&
            graefe_insert[1].range.name_key == 500, "Graefe named insert");
    require(acquire(locks, a, graefe_read) == RCOK, "Graefe named scan");
    require(acquire(locks, b, graefe_insert) == AbortConflict, "Graefe scan blocks insert");
    require(locks.unlock_all(b) == RCOK && locks.unlock_all(a) == RCOK, "Graefe cleanup");
    require(acquire(locks, b, graefe_insert) == RCOK, "Graefe insert before scan");
    require(acquire(locks, a, graefe_read) == AbortConflict, "Graefe insert blocks named scan");
    require(locks.unlock_all(a) == RCOK && locks.unlock_all(b) == RCOK, "Graefe insert cleanup");

    // Predicate/exact-range requests stay unnamed and keep the old sharding.
    const auto named_hits = locks.shard_hits();
    const auto named_acquires = locks.shard_mutex_acquires();
    require(locks.lock(a, LockMode::S, KeyRangeEnt::half_open(0, 1000),
                       LockKind::Predicate) == RCOK, "unnamed predicate");
    require(locks.shard_hits() == named_hits, "predicate is not named");
    require(locks.shard_mutex_acquires() > named_acquires + 1, "predicate spans shards");
    require(locks.unlock_all(a) == RCOK, "predicate cleanup");

    // A new key splits one KRL into two; the plan must name both new units.
    BTreeLatch split;
    require(split.init(4) == RCOK, "split tree init");
    require(split.insert(10, &value) == RCOK && split.insert(30, &value) == RCOK, "split seed");
    const auto before = plan(split, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 10, 30, 0});
    require(before.size() == 2 && before.back().range.name_key == 30,
            "pre-split KRL named by 30");
    require(split.insert(20, &value) == RCOK, "split insert 20");
    const auto after = plan(split, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 10, 30, 0});
    require(after.size() == 3 && after[1].range.name_key == 20 &&
            after[2].range.name_key == 30, "post-split KRL names");
}

void named_fast_path_examples() {
    constexpr txnid_t a = 61001, b = 61002;
    BTreeLatch tree;
    require(tree.init(4) == RCOK, "fast tree init");
    std::uint64_t value = 1;
    for (const idx_key_t key : {10ULL, 1000ULL, 2000ULL})
        require(tree.insert(key, &value) == RCOK, "fast seed key");

    // Lomet scan [10,2000) produces three named KRLs in two shards.
    auto lomet_scan = plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 10, 2000, 0});
    std::vector<KeyRangeEnt> lomet_ranges;
    for (const auto& request : lomet_scan) {
        require(request.mode == LockMode::LometS_N, "Lomet scan mode");
        lomet_ranges.push_back(request.range);
    }
    require(lomet_ranges.size() == 3, "Lomet batch ranges");

    NamedFastLockManager lomet;
    lomet.set_bucket_width(64);
    lomet.set_named_sharding(true);
    lomet.reset_shard_diagnostics();
    require(lomet.lock_batch(a, LockMode::LometS_N, lomet_ranges,
                             LockKind::LometKeyRange) == RCOK, "Lomet named batch");
    require(lomet.named_lock_calls() == 3, "named lock calls");
    require(lomet.named_shard_mutex_acquires() == 2, "named shard mutexes");
    require(lomet.get_lock_count(a) == 3, "named holders published");

    const auto insert = plan(tree, PolicyProtocol::LometKrl,
        {OperationKind::Insert, 500, 0, 1});
    require(acquire(lomet, b, insert) == AbortConflict, "named scan blocks insert");
    require(lomet.unlock_all(b) == RCOK && lomet.unlock_all(a) == RCOK,
            "named batch cleanup");
    require(lomet.get_lock_count() == 0, "named holders released");
    require(acquire(lomet, b, insert) == RCOK, "insert before named batch");
    require(lomet.lock_batch(a, LockMode::LometS_N, lomet_ranges,
                             LockKind::LometKeyRange) == AbortConflict,
            "insert blocks named batch");
    require(lomet.unlock_all(a) == RCOK && lomet.unlock_all(b) == RCOK,
            "insert-before-batch cleanup");
    const std::vector<KeyRangeEnt> empty;
    require(lomet.lock_batch(a, LockMode::LometS_N, empty,
                             LockKind::LometKeyRange) == RCOK, "empty named batch");

    // Graefe units are anchored on the lower key; insert NX is named too.
    auto graefe_scan = plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::RangeRead, 10, 2000, 0});
    std::vector<KeyRangeEnt> graefe_ranges;
    for (const auto& request : graefe_scan) {
        require(request.mode == LockMode::GraefeS, "Graefe scan mode");
        graefe_ranges.push_back(request.range);
    }
    require(graefe_ranges.size() == 2, "Graefe batch ranges");
    NamedFastLockManager graefe;
    graefe.set_bucket_width(64);
    graefe.set_named_sharding(true);
    graefe.reset_shard_diagnostics();
    require(graefe.lock_batch(a, LockMode::GraefeS, graefe_ranges,
                              LockKind::GraefeKeyRange) == RCOK, "Graefe named batch");
    require(graefe.named_shard_mutex_acquires() == 2, "Graefe named shards");
    const auto graefe_insert = plan(tree, PolicyProtocol::GraefeModes,
        {OperationKind::Insert, 500, 0, 1});
    require(acquire(graefe, b, graefe_insert) == AbortConflict,
            "Graefe named scan blocks insert");
    require(graefe.unlock_all(b) == RCOK && graefe.unlock_all(a) == RCOK,
            "Graefe batch cleanup");
    require(acquire(graefe, b, graefe_insert) == RCOK, "Graefe insert before batch");
    require(graefe.lock_batch(a, LockMode::GraefeS, graefe_ranges,
                              LockKind::GraefeKeyRange) == AbortConflict,
            "Graefe insert blocks named batch");
    require(graefe.unlock_all(a) == RCOK && graefe.unlock_all(b) == RCOK,
            "Graefe insert-before-batch cleanup");
    require(graefe.get_lock_count() == 0, "Graefe fast cleanup");
}

void contract_checks(BTreeIndex& tree, IRangeLockManager& locks) {
    // A composite mode is only valid with its own lock kind.
    require(locks.lock(61001, LockMode::GraefeNS, KeyRangeEnt::open(10, 20),
        LockKind::NextKey) == ERROR, "Graefe mode rejected for next-key kind");
    require(locks.lock(61001, LockMode::LometS_N, KeyRangeEnt::open(10, 20),
        LockKind::GraefeKeyRange) == ERROR, "Lomet mode rejected for Graefe kind");
    require(locks.lock(61001, LockMode::S, KeyRangeEnt::open(10, 20),
        LockKind::GraefeKeyRange) == ERROR, "plain S is not a Graefe mode");
    require(locks.unlock_all(61001) == RCOK, "contract cleanup");
    require(locks.get_lock_count() == 0, "contract leaves no locks");
    (void)tree;
}

void boundary_examples(IRangeLockManager& locks) {
    constexpr txnid_t a = 61001, b = 61002;
    BTreeLatch blank;
    require(blank.init(4) == RCOK, "empty tree init");
    // Empty index: the only KRL/gap is unbounded, so absence is protected.
    const auto lomet = plan(blank, PolicyProtocol::LometKrl, {OperationKind::Read, 5, 0, 0});
    require(lomet.size() == 1 && lomet[0].range.is_unbounded() &&
            lomet[0].mode == LockMode::LometS_N, "empty Lomet predicate");
    const auto graefe = plan(blank, PolicyProtocol::GraefeModes, {OperationKind::Read, 5, 0, 0});
    require(graefe.size() == 1 && graefe[0].range.is_unbounded() &&
            graefe[0].mode == LockMode::GraefeNS, "empty Graefe predicate");
    require(acquire(locks, a, lomet) == RCOK, "empty Lomet reader");
    require(acquire(locks, b, plan(blank, PolicyProtocol::LometKrl,
        {OperationKind::Insert, 5, 0, 1})) == AbortConflict, "empty Lomet phantom");
    clear(locks);
    require(acquire(locks, a, graefe) == RCOK, "empty Graefe reader");
    require(acquire(locks, b, plan(blank, PolicyProtocol::GraefeModes,
        {OperationKind::Insert, 5, 0, 1})) == AbortConflict, "empty Graefe phantom");
    clear(locks);

    // Inserting the first key locks the whole lower range in both designs.
    const auto only = plan(blank, PolicyProtocol::LometKrl, {OperationKind::Insert, 5, 0, 1});
    require(only.size() == 2 && only[0].range.is_unbounded() &&
            only[1].range.to_string() == "(-inf,5]", "first-key KRL");
    require(acquire(locks, a, only) == RCOK, "empty-tree insert");
    clear(locks);

    std::uint64_t value = 9;
    require(blank.insert(10, &value) == RCOK, "seed 10");
    // A scan beyond the maximum extends the tail range to +infinity.
    const auto tail = plan(blank, PolicyProtocol::LometKrl,
        {OperationKind::RangeRead, 25, 40, 0});
    require(tail.size() == 1, "infinite tail KRL");
    require(tail[0].range.to_string() == "(10,+inf)", "infinite tail");
    const auto graefe_tail = plan(blank, PolicyProtocol::GraefeModes,
        {OperationKind::RangeRead, 25, 40, 0});
    require(graefe_tail.size() == 1, "infinite gap lock");
    require(graefe_tail[0].mode == LockMode::GraefeNS, "start gap");
    require(graefe_tail[0].range.to_string() == "(10,+inf)", "infinite gap");
    require(acquire(locks, a, tail) == RCOK, "tail scan");
    require(acquire(locks, b, plan(blank, PolicyProtocol::LometKrl,
        {OperationKind::Insert, 35, 0, 1})) == AbortConflict, "tail insert excluded");
    require(locks.unlock_all(b) == RCOK, "tail cleanup");
    clear(locks);
}

}  // namespace

int main() {
    try {
        BTreeLatch tree;
        require(tree.init(4) == RCOK, "tree init");
        std::uint64_t value = 7;
        for (const idx_key_t key : {10ULL, 20ULL, 30ULL})
            require(tree.insert(key, &value) == RCOK, "seed key");
        require(tree.validate(), "seed structure");

        LockManager locks;
        locks.set_bucket_width(64);
        lomet_examples(tree, locks);
        graefe_examples(tree, locks);
        boundary_examples(locks);
        named_shard_examples();
        named_fast_path_examples();
        contract_checks(tree, locks);
        std::cout << "composite range lock test passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "composite range lock test failed: " << error.what() << '\n';
        return 1;
    }
}
