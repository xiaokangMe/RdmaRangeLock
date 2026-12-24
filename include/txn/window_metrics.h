#pragma once
#include "workload/workload.h"
#include <chrono>
namespace rrl {
// Shared by the single-operation YCSB-E executors. Times are wall time
// per executing worker, from attempt begin through commit/rollback and
// release. They exclude request generation, network and retry backoff.
struct WindowMetrics {
    uint64_t final_rollbacks{},committed_scans{},committed_inserts{},committed_scan_rows{};
    uint64_t hot_inserts{},hot_fallbacks{},hot_offset_sum{};
    uint64_t committed_scan_ns{},committed_insert_ns{},aborted_attempt_ns{};
    uint64_t scan_attempts{},insert_attempts{},scan_rollbacks{},insert_rollbacks{};
    void finish(const TransactionTrace& tx, InsertPlacement mode, bool commit,
                bool last, uint64_t rows, std::chrono::steady_clock::duration elapsed) {
        if(tx.operations.size()!=1)return;
        const auto& op=tx.operations.front();
        const bool scan=op.kind==OperationKind::RangeRead;
        if(!scan && op.kind!=OperationKind::Insert)return;
        const auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count();
        ++(scan ? scan_attempts : insert_attempts);
        if(!commit){
            aborted_attempt_ns+=ns;
            if(last){++final_rollbacks;++(scan?scan_rollbacks:insert_rollbacks);}
        }else if(scan){
            ++committed_scans;committed_scan_rows+=rows;committed_scan_ns+=ns;
        }else{
            ++committed_inserts;committed_insert_ns+=ns;
            if(mode==InsertPlacement::HotUnique || mode==InsertPlacement::HotUniqueLegacy){
                ++hot_inserts;
                const auto delta=op.key-tx.insert_anchor;
                if(delta>(mode==InsertPlacement::HotUnique?1ULL<<32:4096ULL))++hot_fallbacks;
                else hot_offset_sum+=delta;
            }
        }
    }
    WindowMetrics& operator+=(const WindowMetrics& s){
#define ADD(f) f+=s.f
        ADD(final_rollbacks);ADD(committed_scans);ADD(committed_inserts);ADD(committed_scan_rows);
        ADD(hot_inserts);ADD(hot_fallbacks);ADD(hot_offset_sum);
        ADD(committed_scan_ns);ADD(committed_insert_ns);ADD(aborted_attempt_ns);
        ADD(scan_attempts);ADD(insert_attempts);ADD(scan_rollbacks);ADD(insert_rollbacks);
#undef ADD
        return *this;
    }
};
}
