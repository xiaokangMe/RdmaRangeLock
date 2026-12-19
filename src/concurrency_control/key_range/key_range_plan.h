#pragma once
#include "txn/workload.h"
#include <chrono>
#include <cstdint>
#include <stdexcept>
namespace rrl::detail {
// Graefe2010 section 5.1: neighboring physical keys define next/prior units.
// Stable numeric predicates retain their original coverage through SMOs;
// no successor-key lock-name migration can silently shrink a held lock.
struct KeyRequest {LockMode mode;KeyRangeEnt range;LockKind kind;bool instant{false};};
struct KeyObservation {
    IndexKeyNeighbors lower,upper;
    std::vector<idx_key_t> keys;
};
// A KVL scan locks each distinct key in [lo,hi) and the first key at
// or beyond hi (or EOF). Capture exactly these names in one latch-coupled
// pass. Never acquire transaction locks inside the page visitor.
inline bool observe_kvl_scan(BTreeIndex& tree,const KeyRangeEnt& range,KeyObservation& out,
                             std::vector<KeyValue>* rows=nullptr, BTreeLatch* composite=nullptr) {
    out.lower={};
    out.upper={};
    out.keys.clear();
    if(rows)rows->clear();
    bool fence=false;
    auto visit=[&](const KeyValue* row,bool inside){
        if(!inside){
            fence=true;
            if(row){
                if(row->key==range.EndKey)out.upper.present=true;
                else {out.upper.has_successor=true;out.upper.successor=row->key;}
            }
            return IndexVisitDecision::Stop;
        }
        if(out.keys.empty() || out.keys.back()!=row->key)out.keys.push_back(row->key);
        if(rows)rows->push_back(*row);
        return IndexVisitDecision::Continue;
    };
    if(!composite)return tree.visit_range_latched(range,visit) && fence;
    // KRL and Graefe need the strict predecessor as well as the KVL
    // key sequence. Reconstruct only the boundaries used by key_plan.
    auto& n=out.lower;
    auto& u=out.upper;
    if(!composite->visit_range_with_predecessor(range,visit,&n) || !fence)return false;
    n.present=!out.keys.empty() && out.keys.front()==range.StartKey;
    if(!n.present) {
        n.has_successor=!out.keys.empty() || u.present || u.has_successor;
        n.successor=!out.keys.empty()?out.keys.front():(u.present?range.EndKey:u.successor);
    }
    u.has_predecessor=!out.keys.empty() || n.has_predecessor;
    u.predecessor=out.keys.empty()?n.predecessor:out.keys.back();
    return true;
}
inline bool same_neighbors(const IndexKeyNeighbors& a,const IndexKeyNeighbors& b) {
    return a.present==b.present && a.has_predecessor==b.has_predecessor &&
        a.has_successor==b.has_successor &&
        (!a.has_predecessor || a.predecessor==b.predecessor) &&
        (!a.has_successor || a.successor==b.successor);
}
inline bool same_observation(const KeyObservation& a,const KeyObservation& b,bool scan) {
    return same_neighbors(a.lower,b.lower) && (!scan ||
        (same_neighbors(a.upper,b.upper) && a.keys==b.keys));
}
inline bool same_boundary_observation(const KeyObservation& a,const KeyObservation& b) {
    return same_neighbors(a.lower,b.lower) && same_neighbors(a.upper,b.upper);
}
inline bool observe_key_boundaries(BTreeIndex& tree,const Operation& op,KeyObservation& out) {
    if(op.kind==OperationKind::RangeRead && op.key>=op.end_key) {
        if(op.key>op.end_key)throw std::invalid_argument("reversed key range");
        out={};return true;
    }
    if(!tree.key_neighbors(op.key,out.lower))
        throw std::runtime_error("index has no key-neighbor metadata capability");
    if(op.kind==OperationKind::RangeRead &&
       !tree.key_neighbors(op.end_key,out.upper))
        throw std::runtime_error("index has no key-neighbor metadata capability");
    out.keys.clear();
    return true;
}
// Compact next/prior scan locks are a continuous union determined only by
// the boundary neighbors. Interior keys cannot change that union. Gap planning
// still enumerates physical records and therefore uses the default full path.
inline bool observe_keys(BTreeIndex& tree,const Operation& op,KeyObservation& out,
                         bool enumerate_range=true,std::uint64_t* tree_ns=nullptr) {
    if(op.kind==OperationKind::RangeRead && op.key>=op.end_key) {
        if(op.key>op.end_key)throw std::invalid_argument("reversed key range");
        out={};return true;
    }
    if(!tree.key_neighbors(op.key,out.lower))throw std::runtime_error("index has no key-neighbor metadata capability");
    if(op.kind!=OperationKind::RangeRead)return true;
    if(!tree.key_neighbors(op.end_key,out.upper))
        throw std::runtime_error("index has no key-neighbor metadata capability");
    if(!enumerate_range){out.keys.clear();return true;}
    // Optional coarse tree-access timing for the range metadata lookup. The
    // index has no per-latch wait counter, so callers label this tree_access.
    const auto begin=std::chrono::steady_clock::now();
    const bool ok=tree.key_range_into(KeyRangeEnt::half_open(op.key,op.end_key),out.keys);
    if(tree_ns)*tree_ns+=static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now()-begin).count());
    if(!ok)throw std::runtime_error("index has no key-range metadata capability");
    // A mutation between the three short snapshots is a normal replan abort.
    auto first=out.lower.present?op.key:out.lower.successor;
    const bool first_inside=out.lower.present ||
        (out.lower.has_successor && out.lower.successor<op.end_key);
    if(first_inside!=( !out.keys.empty()))return false;
    if(first_inside && out.keys.front()!=first)return false;
    const bool last_inside=out.upper.has_predecessor && out.upper.predecessor>=op.key;
    if(last_inside!=(!out.keys.empty()))return false;
    if(last_inside && out.keys.back()!=out.upper.predecessor)return false;
    return true;
}
inline KeyRangeEnt explicit_range(bool has_start,idx_key_t start,Bound lb,
                                  bool has_end,idx_key_t end,Bound rb) {
    KeyRangeEnt range;range.has_start=has_start;range.StartKey=start;range.start_bound=lb;
    range.has_end=has_end;range.EndKey=end;range.end_bound=rb;return range;
}
// Lomet VLDB 1993: the KRL (k_{i-1}, k_i] is named by its upper key.
inline KeyRangeEnt lomet_krl(bool has_predecessor,idx_key_t predecessor,idx_key_t upper) {
    return explicit_range(has_predecessor,predecessor,Bound::Open,true,upper,Bound::Closed);
}
inline KeyRangeEnt lomet_tail(bool has_predecessor,idx_key_t predecessor) {
    return explicit_range(has_predecessor,predecessor,Bound::Open,false,0,Bound::Open);
}
// Graefe TODS 2010: the locked unit is the prior key k, the open gap
// (k, next(k)), or both.
inline KeyRangeEnt graefe_gap(bool has_predecessor,idx_key_t predecessor,
                              bool has_successor,idx_key_t successor) {
    if(has_predecessor && has_successor)return KeyRangeEnt::open(predecessor,successor);
    if(!has_predecessor && has_successor)return KeyRangeEnt::to_right(successor,Bound::Open);
    if(has_predecessor)return KeyRangeEnt::from_left(predecessor,Bound::Open);
    return KeyRangeEnt::unbounded();
}
inline KeyRangeEnt graefe_unit(idx_key_t key,bool has_next,idx_key_t next) {
    return has_next?KeyRangeEnt::half_open(key,next):KeyRangeEnt::from_left(key,Bound::Closed);
}

inline void key_plan_ranges(const Operation& op,const KeyObservation& s,PolicyProtocol protocol,
                            std::vector<KeyRequest>& plan,bool continuous_graefe_scan=false) {
    plan.clear();const bool scan=op.kind==OperationKind::RangeRead;
    if(scan && op.key>=op.end_key)return;
    const bool read=op.kind==OperationKind::Read || scan;
    const auto kind=protocol==PolicyProtocol::PriorKey?LockKind::PriorKey:LockKind::NextKey;
    auto add=[&](LockMode mode,KeyRangeEnt range,LockKind k,bool instant=false) {
        if(range.valid() && !range.empty())plan.push_back({mode,range,k,instant});
    };
    const auto query=scan?KeyRangeEnt::half_open(op.key,op.end_key):KeyRangeEnt::point(op.key);
    auto interval=[&](bool has_left,idx_key_t left,bool has_right,idx_key_t right,Bound lb,Bound rb) {
        KeyRangeEnt range;range.has_start=has_left;range.StartKey=left;range.start_bound=lb;
        range.has_end=has_right;range.EndKey=right;range.end_bound=rb;return range;
    };
    const auto& n=s.lower;
    if(protocol==PolicyProtocol::AriesKvl) {
        // One streamed operation per transaction, hence no prior S to upgrade.
        auto named=[&](LockMode mode,bool finite,idx_key_t key) {
            auto name=finite ? KeyRangeEnt::point(key) : KeyRangeEnt::unbounded();
            name.has_name=true;
            name.name_key=finite ? key : 0;
            add(mode,name,LockKind::NextKey);
        };
        if(scan) {
            for(auto key:s.keys) named(LockMode::S,true,key);
            const auto& end=s.upper;
            named(LockMode::S,end.present || end.has_successor,
                  end.present ? op.end_key : end.successor);
        } else if(op.kind==OperationKind::Insert) {
            if(!n.present) named(LockMode::IX,n.has_successor,n.successor);
            named(LockMode::IX,true,op.key);
        } else throw std::invalid_argument("KVL slots require scan or insert");
        return;
    }
    if(protocol==PolicyProtocol::LometKrl) {
        // Lomet VLDB 1993 Table 8: next-key KRL (k_{i-1}, k_i] named by k_i.
        // RangeMode and KeyMode are independent components of one lock.
        if(!scan) {
            if(op.kind==OperationKind::Read) {
                if(n.present)
                    add(LockMode::LometIS_S,lomet_krl(n.has_predecessor,n.predecessor,op.key),LockKind::LometKeyRange);
                else if(n.has_successor)
                    add(LockMode::LometS_N,lomet_krl(n.has_predecessor,n.predecessor,n.successor),LockKind::LometKeyRange);
                else
                    add(LockMode::LometS_N,lomet_tail(n.has_predecessor,n.predecessor),LockKind::LometKeyRange);
            } else if(op.kind==OperationKind::Update) {
                // A missing key is protected like an insertion position.
                add(n.present?LockMode::LometIU_X:LockMode::LometIIn_X,
                    lomet_krl(n.has_predecessor,n.predecessor,op.key),LockKind::LometKeyRange);
            } else if(op.kind==OperationKind::Insert) {
                // Instant insert-intention over the old KRL (Table 8 Next Key).
                if(n.has_successor)
                    add(LockMode::LometIIn_N,lomet_krl(n.has_predecessor,n.predecessor,n.successor),
                        LockKind::LometKeyRange,true);
                else
                    add(LockMode::LometIIn_N,lomet_tail(n.has_predecessor,n.predecessor),
                        LockKind::LometKeyRange,true);
                add(LockMode::LometIIn_X,lomet_krl(n.has_predecessor,n.predecessor,op.key),
                    LockKind::LometKeyRange);
            } else {
                if(n.present) {
                    add(LockMode::LometX_X,lomet_krl(n.has_predecessor,n.predecessor,op.key),
                        LockKind::LometKeyRange,true);
                    if(n.has_successor)
                        add(LockMode::LometID_N,lomet_krl(n.has_predecessor,n.predecessor,n.successor),
                            LockKind::LometKeyRange);
                    else
                        add(LockMode::LometID_N,lomet_tail(n.has_predecessor,n.predecessor),
                            LockKind::LometKeyRange);
                } else {
                    add(LockMode::LometIIn_X,lomet_krl(n.has_predecessor,n.predecessor,op.key),
                        LockKind::LometKeyRange);
                }
            }
            return;
        }
        // Every KRL intersecting [lo, hi) is shared, including the boundary
        // KRL named by the first key >= hi (Lomet's known boundary over-lock).
        bool any=false;idx_key_t last_upper=0;
        auto add_krl=[&](idx_key_t upper,bool has_predecessor,idx_key_t predecessor) {
            if(any && upper==last_upper)return;
            any=true;last_upper=upper;
            add(LockMode::LometS_N,lomet_krl(has_predecessor,predecessor,upper),LockKind::LometKeyRange);
        };
        if(n.present) add_krl(op.key,n.has_predecessor,n.predecessor);
        else if(n.has_successor) add_krl(n.successor,n.has_predecessor,n.predecessor);
        for(std::size_t i=0;i<s.keys.size();++i) {
            const bool has_predecessor=i?true:n.has_predecessor;
            const idx_key_t predecessor=i?s.keys[i-1]:n.predecessor;
            add_krl(s.keys[i],has_predecessor,predecessor);
        }
        const auto& u=s.upper;
        if(u.present) add_krl(op.end_key,u.has_predecessor,u.predecessor);
        else if(u.has_successor) add_krl(u.successor,u.has_predecessor,u.predecessor);
        else {
            bool has_predecessor=false;idx_key_t predecessor=0;
            if(!s.keys.empty()){has_predecessor=true;predecessor=s.keys.back();}
            else if(n.has_predecessor){has_predecessor=true;predecessor=n.predecessor;}
            add(LockMode::LometS_N,lomet_tail(has_predecessor,predecessor),LockKind::LometKeyRange);
        }
        return;
    }
    if(protocol==PolicyProtocol::GraefeModes) {
        // Graefe TODS 2010 Figure 8: orthogonal (KeyMode, GapMode) on the
        // prior key and the open gap (k, next(k)). A gap-only mode protects
        // absence without locking an existing key.
        if(!scan) {
            if(op.kind==OperationKind::Read) {
                if(n.present) add(LockMode::GraefeSN,KeyRangeEnt::point(op.key),LockKind::GraefeKeyRange);
                else add(LockMode::GraefeNS,graefe_gap(n.has_predecessor,n.predecessor,
                    n.has_successor,n.successor),LockKind::GraefeKeyRange);
            } else if(op.kind==OperationKind::Update) {
                if(n.present) add(LockMode::GraefeXN,KeyRangeEnt::point(op.key),LockKind::GraefeKeyRange);
                else add(LockMode::GraefeNX,graefe_gap(n.has_predecessor,n.predecessor,
                    n.has_successor,n.successor),LockKind::GraefeKeyRange);
            } else if(op.kind==OperationKind::Insert) {
                // The index applies inserts at commit and hides uncommitted
                // keys, so this implementation retains the gap-X position
                // until commit; Graefe's ghost-key design would need only the
                // new key's XN lock here.
                add(LockMode::GraefeNX,graefe_gap(n.has_predecessor,n.predecessor,
                    n.has_successor,n.successor),LockKind::GraefeKeyRange);
                add(LockMode::GraefeXN,KeyRangeEnt::point(op.key),LockKind::GraefeKeyRange);
            } else {
                if(n.present) {
                    add(LockMode::GraefeX,graefe_unit(op.key,n.has_successor,n.successor),
                        LockKind::GraefeKeyRange);
                    add(LockMode::GraefeNX,graefe_gap(n.has_predecessor,n.predecessor,true,op.key),
                        LockKind::GraefeKeyRange);
                } else {
                    add(LockMode::GraefeNX,graefe_gap(n.has_predecessor,n.predecessor,
                        n.has_successor,n.successor),LockKind::GraefeKeyRange);
                }
            }
            return;
        }
        if(continuous_graefe_scan) {
            const auto& u=s.upper;
            const bool has_first=n.present ||
                (n.has_successor && n.successor<op.end_key);
            if(!has_first) {
                add(LockMode::GraefeNS,graefe_gap(n.has_predecessor,n.predecessor,
                    n.has_successor,n.successor),LockKind::GraefeKeyRange);
                return;
            }
            if(!n.present)
                add(LockMode::GraefeNS,graefe_gap(n.has_predecessor,n.predecessor,
                    true,n.successor),LockKind::GraefeKeyRange);
            KeyRangeEnt span;
            span.has_start=true;
            span.StartKey=n.present?op.key:n.successor;
            span.start_bound=Bound::Closed;
            span.has_end=u.present || u.has_successor;
            span.EndKey=u.present?op.end_key:u.successor;
            span.end_bound=Bound::Open;
            add(LockMode::GraefeS,span,LockKind::GraefeKeyRange);
            return;
        }
        if(s.keys.empty()) {
            add(LockMode::GraefeNS,graefe_gap(n.has_predecessor,n.predecessor,
                n.has_successor,n.successor),LockKind::GraefeKeyRange);
            return;
        }
        if(!n.present)
            add(LockMode::GraefeNS,graefe_gap(n.has_predecessor,n.predecessor,
                n.has_successor,n.successor),LockKind::GraefeKeyRange);
        const auto& u=s.upper;
        for(std::size_t i=0;i<s.keys.size();++i) {
            bool has_next=false;idx_key_t next=0;
            if(i+1<s.keys.size()){has_next=true;next=s.keys[i+1];}
            else if(u.present){has_next=true;next=op.end_key;}
            else if(u.has_successor){has_next=true;next=u.successor;}
            add(LockMode::GraefeS,graefe_unit(s.keys[i],has_next,next),LockKind::GraefeKeyRange);
        }
        return;
    }
    if(!scan) {
        if(protocol==PolicyProtocol::Gap) {
            const auto gap=interval(n.has_predecessor,n.predecessor,n.has_successor,n.successor,Bound::Open,Bound::Open);
            if(read && !n.present)add(LockMode::S,gap,LockKind::Gap);
            if(!read && op.kind!=OperationKind::Delete && (op.kind==OperationKind::Insert || !n.present))add(LockMode::X,KeyRangeEnt::point(op.key),LockKind::InsertIntent);
            add(read?LockMode::S:LockMode::X,KeyRangeEnt::point(op.key),LockKind::Record);
        } else if(protocol==PolicyProtocol::NextKey) {
            add(read?LockMode::S:LockMode::X,
                interval(n.has_predecessor,n.predecessor,n.present || n.has_successor,
                         n.present?op.key:n.successor,Bound::Open,Bound::Closed),kind);
            if(op.kind==OperationKind::Delete && n.present)
                add(LockMode::X,interval(true,op.key,n.has_successor,n.successor,Bound::Open,Bound::Closed),kind);
        } else {
            add(read?LockMode::S:LockMode::X,
                interval(n.present || n.has_predecessor,n.present?op.key:n.predecessor,
                         n.has_successor,n.successor,Bound::Closed,Bound::Open),kind);
            if(op.kind==OperationKind::Delete && n.present)
                add(LockMode::X,interval(n.has_predecessor,n.predecessor,true,op.key,Bound::Closed,Bound::Open),kind);
        }
        return;
    }
    bool has_left=n.has_predecessor;auto left=n.predecessor;
    const auto& u=s.upper;
    const bool has_right=u.present || u.has_successor;
    const auto right=u.present?op.end_key:u.successor;
    if(protocol==PolicyProtocol::PriorKey && scan) {
        KeyRangeEnt span;
        span.has_start=n.present || n.has_predecessor;
        span.StartKey=n.present?op.key:n.predecessor;
        span.start_bound=Bound::Closed;
        span.has_end=has_right;
        span.EndKey=right;
        span.end_bound=Bound::Open;
        add(LockMode::S,span,LockKind::PriorKey);
        return;
    }
    if(protocol==PolicyProtocol::PriorKey && n.present){has_left=true;left=op.key;}
    for(auto key:s.keys) {
        if(protocol==PolicyProtocol::PriorKey && key==op.key)continue;
        const auto range=interval(has_left,left,true,key,
            protocol==PolicyProtocol::PriorKey?Bound::Closed:Bound::Open,
            protocol==PolicyProtocol::NextKey?Bound::Closed:Bound::Open);
        if(protocol!=PolicyProtocol::Gap || range.overlaps(query))
            add(LockMode::S,range,protocol==PolicyProtocol::Gap?LockKind::Gap:kind);
        has_left=true;left=key;
    }
    const auto tail=interval(has_left,left,has_right,right,
        protocol==PolicyProtocol::PriorKey?Bound::Closed:Bound::Open,
        protocol==PolicyProtocol::NextKey?Bound::Closed:Bound::Open);
    if(protocol!=PolicyProtocol::Gap || tail.overlaps(query))
        add(LockMode::S,tail,protocol==PolicyProtocol::Gap?LockKind::Gap:kind);
    // Retained ghost keys can be revived without changing physical metadata.
    // Lock them too, not just rows returned by a live-record scan.
    if(protocol==PolicyProtocol::Gap)for(auto key:s.keys)
        add(LockMode::S,KeyRangeEnt::point(key),LockKind::Record);
}

// Fill the canonical boundary key used for local shard selection. Predicate,
// exact-range and hierarchy requests keep their empty name and old sharding.
inline void key_plan(const Operation& op,const KeyObservation& s,PolicyProtocol protocol,
                     std::vector<KeyRequest>& plan,bool continuous_graefe_scan=false) {
    key_plan_ranges(op,s,protocol,plan,continuous_graefe_scan);
    if(protocol!=PolicyProtocol::LometKrl && protocol!=PolicyProtocol::GraefeModes &&
       protocol!=PolicyProtocol::PriorKey) return;
    for(auto& request:plan) {
        if(protocol==PolicyProtocol::LometKrl) {
            const auto parts=lomet_mode_parts(request.mode);
            // Insert/Delete/intention ranges may overlap a differently named
            // KRL after a split. Keep those locks in every shard so the full
            // range conflict matrix still sees them.
            if(parts.range==LometRangeMode::IIn || parts.range==LometRangeMode::ID ||
               parts.range==LometRangeMode::X) continue;
            // KRL is named by its upper key; the open tail has no upper key
            // and falls back to its predecessor/StartKey.
            request.range.name_key = request.range.has_end ? request.range.EndKey :
                (request.range.has_start ? request.range.StartKey : 0);
        } else {
            // Graefe/prior-key units are anchored on their lower boundary.
            request.range.name_key = request.range.has_start ? request.range.StartKey : 0;
        }
        request.range.has_name = true;
    }
}
} // namespace rrl::detail
