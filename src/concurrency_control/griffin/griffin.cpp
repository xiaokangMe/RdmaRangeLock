#include "concurrency_control/griffin/griffin.h"
#include <cstring>
#include <bwtree.h>
#include <atomic>
#include <chrono>
#include <functional>
#include <limits>
#include <algorithm>
#include <memory>
#include <mutex>
#include <thread>

#include <vector>

namespace rrl {
namespace {
// Stable key cells avoid ABA when a key is deleted and reinserted. A null
// value is a tombstone. Competing first inserts CAS the same empty pointer.
class LockFreeHash {
public:
    struct Cell {
        const idx_key_t key;
        std::atomic<void*> value;
        std::atomic<void*> writer{nullptr};
        uint64_t issued=0;  // written only by the current writer
        uint64_t applied=0; // sync manager only
        Cell(idx_key_t k,void* v):key(k),value(v){}
    };
    static_assert(std::atomic<Cell*>::is_always_lock_free);
    using Slot=std::atomic<Cell*>;
    struct Segment {
        const size_t n;
        std::unique_ptr<Slot[]> slots;
        std::atomic<Segment*> next{nullptr};
        explicit Segment(size_t size):n(size),slots(new Slot[size]{}){}
        ~Segment(){
            for(size_t i=0;i<n;++i)delete slots[i].load();
            delete next.load();
        }
    };
    std::unique_ptr<Segment> head;
    std::atomic<size_t> count{0};
    static size_t hash(idx_key_t k) {
        k^=k>>30;k*=0xbf58476d1ce4e5b9ULL;k^=k>>27;
        k*=0x94d049bb133111ebULL;k^=k>>31;return k;
    }
    Cell* find(idx_key_t key,bool create)const {
        const auto start=hash(key);
        for(auto* seg=head.get();seg;seg=seg->next.load()){
            // No slot is ever vacated. Once a probe chain reaches its
            // limit, all future searches for that key follow the same path.
            for(size_t n=0;n<128;++n){
                auto& slot=seg->slots[(start+n)&(seg->n-1)];
                auto* c=slot.load();
                if(!c && create){
                    auto fresh=std::make_unique<Cell>(key,nullptr);
                    if(slot.compare_exchange_strong(c,fresh.get()))return fresh.release();
                }
                if(!c || c->key==key)return c;
            }
            if(create && !seg->next.load()){
                auto fresh=std::make_unique<Segment>(seg->n*2);
                Segment* empty=nullptr;
                if(seg->next.compare_exchange_strong(empty,fresh.get()))fresh.release();
            }
        }
        return nullptr;
    }
    void init(size_t n){head=std::make_unique<Segment>(n);}
    void* change(Cell* c,void* v){
        auto* old=c->value.exchange(v);
        if(!old && v)++count;
        if(old && !v)--count;
        return old;
    }
    bool lookup(idx_key_t k,void*& v)const{
        auto* c=find(k,false);v=c?c->value.load():nullptr;return v!=nullptr;
    }
    bool upsert(idx_key_t k,void* v){
        auto* c=find(k,true);
        if(!c || !v)return false;
        if(!c->value.exchange(v))++count;
        return true;
    }
    void erase(idx_key_t k){
        auto* c=find(k,false);
        if(c && c->value.exchange(nullptr))--count;
    }
    size_t size()const{return count.load();}
};

// IEEE e-Science 2024, ref. 29. The dummy payload is constant.
class OrderedKeys {
    using Tree=wangziqi2013::bwtree::BwTree<idx_key_t, unsigned>;
    std::unique_ptr<Tree> tree;
public:
    void init(){tree=std::make_unique<Tree>();}
    bool insert(idx_key_t key,void*){return tree->Insert(key,0u);}
    bool erase(idx_key_t key){return tree->Delete(key,0u);}
    bool contains(idx_key_t k)const{
        thread_local std::vector<unsigned> found;
        found.clear();
        tree->GetValue(k,found);
        return !found.empty();
    }
    template<class F> void scan(const KeyRangeEnt& range,F&& f,size_t limit=0) const {
        for(auto it=tree->Begin(range.has_start?range.StartKey:0);!it.IsEnd();++it){
            const auto key=(*it).first;
            if(range.has_end && (key>range.EndKey ||
                (key==range.EndKey && range.end_bound==Bound::Open)))break;
            if(range.contains(key)){
                f(key,nullptr);
                if(limit && !--limit)break;
            }
        }
    }
    std::size_t count() const {
        std::size_t n=0;scan(KeyRangeEnt::unbounded(),[&](idx_key_t,void*){++n;});return n;
    }
    bool validate() const {
        idx_key_t previous=0;bool first=true;bool ok=true;scan(KeyRangeEnt::unbounded(),[&](idx_key_t k,void*){if(!first&&k<=previous)ok=false;first=false;previous=k;});return ok;
    }
};
}

struct BTreeGriffin::Entry {
    enum Status : unsigned { Active,Committed,Aborted };
    std::atomic<Entry*> older{nullptr};
    std::atomic<Status> status{Active};
    KeyRangeEnt range;
    Entry *next_tx=nullptr,*prev_tx=nullptr,*retired_next=nullptr;
    LockFreeHash::Cell* cell=nullptr;
    void* before=nullptr;
    uint64_t sequence=0;
    bool remove=false,first_write=false,update=false;
    std::chrono::steady_clock::time_point published{};
};

struct BTreeGriffin::Impl {
    using Clock=std::chrono::steady_clock;
    using U=std::uint64_t;
    using Status=Entry::Status;
    static_assert(std::atomic<Entry*>::is_always_lock_free &&
                  std::atomic<Status>::is_always_lock_free &&
                  std::atomic<U>::is_always_lock_free);
    struct alignas(64) List {
        std::atomic<Entry*> tail{nullptr};
        void publish(Entry* e) {
            auto* prior=tail.load();
            do {e->older.store(prior,std::memory_order_relaxed);}
            while(!tail.compare_exchange_weak(prior,e));
        }
        Entry* conflict(const KeyRangeEnt& range,const Entry* skip=nullptr)const {
            for(auto* e=tail.load();e;e=e->older.load()) {
                if (e==skip || !e->range.overlaps(range)) continue;
                const auto state=e->status.load();
                if (state==Entry::Active) return e;
                if (!e->update) continue;
                // A rejected proposal never changed the hash. Only inspect
                // the non-atomic cell after observing the terminal store.
                // Keep real undo and committed replication fenced until unlink.
                if (state==Entry::Aborted && !e->cell) continue;
                return e;
            }
            return nullptr;
        }
        ~List(){
            auto* e=tail.load();
            while(e){auto* older=e->older.load();delete e;e=older;}
        }
    };
    List lu,lp;
    // CANDARW 2024 Algorithm 2. One operation per transaction means
    // all eight entries are terminal at the release boundary.
    struct alignas(64) Segment {
        static constexpr U batch=8;
        std::atomic<U> head{0},tail{0};
        struct Slot {
            std::atomic<idx_key_t> lo{0},hi{0};
            Entry entry;
        } slots[batch];
        U applied=0,cycles=0,commits=0;
        Entry* reserve(){
            U t=tail.load();
            if(t-head.load()>=batch)throw std::logic_error("active Griffin-PPL prefix");
            auto& e=slots[t%batch].entry;
            e.status.store(Entry::Active);
            e.cell=nullptr;
            return &e;
        }
        void add(Entry* e){
            U t=tail.load();
            auto& slot=slots[t%batch];
            slot.lo.store(e->range.StartKey);
            slot.hi.store(e->range.EndKey);
            tail.store(t+1);
        }
        // Only read atomic fields. If a slot was recycled, discard the
        // observation and restart at the new head (no concurrent plain reads).
        bool conflict(const KeyRangeEnt& r,bool updates,const Entry* skip,bool& active)const{
            for(;;){
                U h=head.load(),t=tail.load();
                bool found=false;
                for(U i=h;i<t && i-h<batch;++i){
                    const auto& slot=slots[i%batch];
                    if(&slot.entry==skip)continue;
                    const auto k=slot.lo.load();
                    if(updates?r.contains(k):(k<=r.StartKey && r.StartKey<slot.hi.load())){
                        active=slot.entry.status.load()==Entry::Active;
                        found=true;
                        break;
                    }
                }
                if(head.load()==h)return found;
            }
        }
    };
    struct Worker {Segment lu,lp;};
    std::unique_ptr<Worker[]> workers;
    size_t nworkers=0;
    bool legacy_batch=false;
    bool conflicts(const Entry& e,bool updates,bool& active,const Entry* skip=nullptr){
        for(size_t i=0;i<nworkers;++i){
            auto& seg=updates?workers[i].lu:workers[i].lp;
            if(seg.conflict(e.range,updates,skip,active))return true;
        }
        return false;
    }
    void release(Segment& seg,bool updates,bool drain=false){
        auto h=seg.head.load(),t=seg.tail.load();
        if(h==t || (!drain && t%Segment::batch))return;
        for(;h<t;++h){
            auto& e=seg.slots[h%Segment::batch].entry;
            auto status=e.status.load();
            if(status==Entry::Active)break;
            if(updates && e.cell && status==Entry::Committed){
                if(e.remove)ordered.erase(e.range.StartKey);
                else ordered.insert(e.range.StartKey,nullptr);
                ++seg.applied;
            }
        }
        seg.head.store(h);
        ++seg.cycles;
    }
    // Readers enter before loading ANY pointer. Only the sync thread
    // unlinks. Its retired chain is reclaimed after a reader-free instant.
    alignas(64) std::atomic<U> readers{0};
    struct Pin {
        Impl& p;
        explicit Pin(Impl& x):p(x){++p.readers;}
        ~Pin(){--p.readers;}
    };
    Entry* retired=nullptr;
    void reclaim(){
        if(readers.load())return;
        while(retired){auto* e=retired;retired=e->retired_next;delete e;}
    }
    LockFreeHash hash;
    OrderedKeys ordered;
    std::atomic<bool> failed{false},online{false},stopping{false};
    bool initialized=false,baseline=false;
    std::thread sync;
    std::function<void()> before_sync,after_hash_batch;
    mutable std::mutex stats_guard; // histograms only
    GriffinDiagnostics metrics;
    LatencyHistogram sync_work,sync_lag;
    std::atomic<U> commits{0},values{0},operations{0},live{0},peak{0};
    ~Impl(){reclaim();}
    bool healthy()const{return initialized && !failed.load();}
    void require_healthy()const{if(!healthy())throw std::runtime_error("Griffin index failed/uninitialized");}
    static U elapsed(Clock::time_point t){
        return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-t).count();
    }
    // The sole remover may lose a tail CAS to an append. Follow the new
    // prefix to find the incoming edge again, without applying an entry twice.
    void sweep(List& list,bool updates){
        auto* edge=&list.tail;
        auto* e=edge->load();
        while(e){
            auto state=e->status.load();
            if(state==Entry::Active){edge=&e->older;e=edge->load();continue;}
            if(updates && e->cell && state==Entry::Aborted){
                // Reverse order for repeated writes. The first writer keeps
                // ownership until all later before-images have been restored.
                if(e->cell->issued!=e->sequence){edge=&e->older;e=edge->load();continue;}
                hash.change(e->cell,e->before);
                --e->cell->issued;
                if(e->first_write)e->cell->writer.store(nullptr);
            }
            if(updates && state==Entry::Committed){
                // Tail-first traversal may encounter a newer same-key event.
                // Leave it in Lu until its predecessor has reached the tree.
                if(e->cell->applied+1!=e->sequence){edge=&e->older;e=edge->load();continue;}
                if(before_sync)before_sync();
                const auto k=e->range.StartKey;
                if(e->remove)ordered.erase(k);
                else ordered.insert(k,nullptr);
                ++e->cell->applied;
                std::lock_guard<std::mutex> lock(stats_guard);
                ++metrics.tree_operations;
                ++metrics.synced_batches;
                sync_lag.add(elapsed(e->published));

            }
            auto* older=e->older.load();
            for(;;){
                auto* expected=e;
                if(edge->compare_exchange_strong(expected,older))break;
                edge=&expected->older;
                while(edge->load()!=e)edge=&edge->load()->older;
            }
            if(updates)--live;
            e->retired_next=retired;retired=e;
            e=older;
        }
    }
    void synchronize()noexcept{
        try{
            while(!stopping || lu.tail.load() || lp.tail.load()){
                if(failed)return;
                if(!lu.tail.load() && !lp.tail.load()){
                    reclaim();
                    std::this_thread::sleep_for(std::chrono::microseconds(10));
                    continue;
                }
                const auto start=Clock::now();
                sweep(lu,true);
                sweep(lp,false);
                // One work sample per sweep, one lag sample per applied Lu.
                {std::lock_guard<std::mutex> lock(stats_guard);
                 ++metrics.sync_cycles;
                 sync_work.add(elapsed(start));}
                reclaim();
            }
        }catch(...){failed=true;}
    }
};
BTreeGriffin::BTreeGriffin(size_t,size_t):impl_(new Impl){}
BTreeGriffin::~BTreeGriffin(){
    impl_->stopping=true;
    if(impl_->sync.joinable())impl_->sync.join();
}
void BTreeGriffin::enable_ppl(size_t workers,bool legacy_batch){
    if(!workers || impl_->initialized || impl_->baseline)throw std::invalid_argument("invalid PPL configuration");
    impl_->workers=std::make_unique<Impl::Worker[]>(workers);
    impl_->nworkers=workers;
    impl_->legacy_batch=legacy_batch;
}
void BTreeGriffin::enable_rescan_baseline(){
    if(impl_->initialized)throw std::logic_error("baseline selected after initialization");
    impl_->baseline=true;
}
void BTreeGriffin::baseline_scan(const KeyRangeEnt& r,std::vector<KeyValue>& out,size_t limit)const{
    out.clear();
    impl_->ordered.scan(r,[&](idx_key_t k,void*){out.push_back({k,nullptr});},limit);
}
RC BTreeGriffin::init(size_t){
    if(impl_->initialized)return ERROR;
    impl_->ordered.init();
    if(impl_->baseline){impl_->initialized=true;return RCOK;}
    impl_->hash.init(1u<<22);
    impl_->initialized=true;
    if(!impl_->workers)impl_->sync=std::thread([this]{impl_->synchronize();});
    return RCOK;
}
void BTreeGriffin::prepare_thread(size_t,size_t){impl_->require_healthy();impl_->online=true;}
bool BTreeGriffin::healthy()const{return impl_->healthy();}
RC BTreeGriffin::insert(idx_key_t key,void* value){
    auto& p=*impl_;
    if(!p.healthy())return ERROR;
    if(p.baseline)return p.ordered.insert(key,nullptr)?RCOK:AbortConflict;
    if(p.online)return apply_batch({{key,static_cast<const std::uint64_t*>(value),false}});
    if(!p.hash.upsert(key,value))return Abort;
    p.ordered.insert(key,nullptr);
    return RCOK;
}
RC BTreeGriffin::erase(idx_key_t key){return apply_batch({{key,nullptr,true}});}
BTreeGriffin::Transaction::Transaction(const BTreeGriffin* index,size_t id)
    :p(index?index->impl_.get():nullptr),worker(id){
    if(p && p->workers && worker>=p->nworkers)throw std::out_of_range("PPL worker");
}
BTreeGriffin::Transaction::~Transaction(){finish(false);}

void BTreeGriffin::Transaction::publish(Entry* e,bool update){
    e->prev_tx=last;
    if(last)last->next_tx=e;
    else first=e;
    last=e;
    if(update){
        auto n=++p->live,peak=p->peak.load();
        while(peak<n && !p->peak.compare_exchange_weak(peak,n)){}
    }
    (update?p->lu:p->lp).publish(e);
}

RC BTreeGriffin::Transaction::write(const IndexMutation& c,bool unique){
    if(!p || doomed || !p->healthy() || (!c.remove && !c.value)){
        doomed=true;
        return ERROR;
    }
    doomed=true;
    if(p->workers && (first || c.append_duplicate))
        throw std::invalid_argument("PPL supports a single primary-key mutation");
    unique=!c.remove && (unique || bool(p->workers));
    void* prior_value=nullptr;
    if(unique && p->hash.lookup(c.key,prior_value))return AbortConflict;
    if(p->workers && c.remove && !p->hash.lookup(c.key,prior_value))return AbortConflict;
    auto* e=p->workers?p->workers[worker].lu.reserve():new Entry;
    e->range=KeyRangeEnt::point(c.key);
    e->remove=c.remove;
    e->update=true;
    if(p->workers){
        first=last=e;
        p->workers[worker].lu.add(e);
        bool active=false;
        if(p->conflicts(*e,false,active) || p->conflicts(*e,true,active,e))return AbortConflict;
    }else{
        Impl::Pin pin(*p);
        publish(e,true);
        if(p->lp.conflict(e->range) || (unique && p->lu.conflict(e->range,e)))return AbortConflict;
    }
    // Keep a later writer from being overwritten by asynchronous undo.
    auto* cell=p->hash.find(c.key,true);
    void* owner=nullptr;
    e->first_write=cell->writer.compare_exchange_strong(owner,e);
    if(!e->first_write){
        auto* prior=e->prev_tx;
        while(prior && prior!=owner)prior=prior->prev_tx;
        if(!prior)return AbortConflict;
    }
    // A competing insert could publish and retire between lookup and add.
    if((unique && cell->value.load()) || (p->workers && c.remove && !cell->value.load())){
        if(e->first_write)cell->writer.store(nullptr);
        return AbortConflict;
    }
    e->cell=cell;
    e->sequence=++cell->issued;
    e->before=p->hash.change(cell,c.remove?nullptr:const_cast<uint64_t*>(c.value));
    doomed=false;
    return RCOK;
}

void BTreeGriffin::Transaction::scan(const KeyRangeEnt& range,std::vector<KeyValue>& out,size_t key_limit){
    if(!p || doomed)throw std::logic_error("inactive Griffin attempt");
    p->require_healthy();
    out.clear();
    if(range.empty())return;
    doomed=true;
    if(p->workers && (first || !range.has_start || !range.has_end ||
        range.start_bound!=Bound::Closed || range.end_bound!=Bound::Open))
        throw std::invalid_argument("PPL benchmark requires a single half-open scan");
    auto* e=p->workers?p->workers[worker].lp.reserve():new Entry;
    e->range=range;
    if(p->workers){
        first=last=e;
        p->workers[worker].lp.add(e);
        bool active=false;
        if(p->conflicts(*e,true,active))throw IndexSyncPending(active);
    }else{
        Impl::Pin pin(*p);
        publish(e,false);
        if(auto* hit=p->lu.conflict(range))
            throw IndexSyncPending(hit->status.load()==Entry::Active);
    }
    p->ordered.scan(range,[&](idx_key_t key,void*){
        if(key_limit){out.push_back({key,nullptr});return;}
        void* v=nullptr;
        if(p->hash.lookup(key,v))out.push_back({key,v});
    },key_limit);
    p->require_healthy();
    doomed=false;
}

void BTreeGriffin::Transaction::finish(bool commit) noexcept{
    if(!p)return;
    commit=commit && !doomed;
    if(p->workers){
        if(first){
            auto& w=p->workers[worker];
            const bool update=first->update;
            if(update && commit)++w.lu.commits;
            if(first->cell){
                if(!commit)p->hash.change(first->cell,first->before);
                first->cell->writer.store(nullptr);
            }
            first->status.store(commit?Entry::Committed:Entry::Aborted);
            // Only the owner drains its own segment. Publish the ordered
            // update before advancing the head, even for a partial batch.
            // Waiting for another 7 writes can deadlock a subsequent scan.
            try{p->release(update?w.lu:w.lp,update,!p->legacy_batch);}
            catch(...){p->failed=true;}
        }
        p=nullptr;
        return;
    }
    // Save the next link before publishing a terminal status. The sync
    // manager can reclaim the entry immediately after the store.
    uint64_t writes=0;
    auto now=commit && first ? Impl::Clock::now():Impl::Clock::time_point{};
    for(auto* e=commit?first:last;e;){
        auto* next=commit?e->next_tx:e->prev_tx;
        if(commit && e->cell){
            ++writes;
            e->published=now;
            if(e->first_write)e->cell->writer.store(nullptr);
        }
        e->status.store(commit?Entry::Committed:Entry::Aborted);
        e=next;
    }
    if(writes){p->operations+=writes;++p->commits;}
    p=nullptr;
}

RC BTreeGriffin::apply_batch(const std::vector<IndexMutation>& changes){
    Transaction tx(this);
    for(const auto& c:changes){
        auto rc=tx.write(c);
        if(rc!=RCOK)return rc;
    }
    if(!changes.empty() && impl_->after_hash_batch) {
        try { impl_->after_hash_batch(); }
        catch (...) { impl_->failed=true; return ERROR; }
    }
    tx.finish(true);
    return RCOK;
}
bool BTreeGriffin::lookup(idx_key_t key,void*& value)const{
    impl_->require_healthy();
    if(impl_->baseline){value=nullptr;return impl_->ordered.contains(key);}
    return impl_->hash.lookup(key,value);
}
void BTreeGriffin::scan_range_into(const KeyRangeEnt& range,std::vector<KeyValue>& out)const{
    Transaction tx(this);
    tx.scan(range,out);
    tx.finish(true);
}
std::vector<KeyValue> BTreeGriffin::scan_range(const KeyRangeEnt& r)const{
    std::vector<KeyValue> out;scan_range_into(r,out);return out;
}
size_t BTreeGriffin::size()const{return impl_->baseline?impl_->ordered.count():impl_->hash.size();}
void BTreeGriffin::wait_synced()const{
    auto& p=*impl_;p.require_healthy();
    // Workers are quiescent at phase boundaries. Drain partial batches.
    for(size_t i=0;i<p.nworkers;++i){
        p.release(p.workers[i].lu,true,true);
        p.release(p.workers[i].lp,false,true);
    }
    while(p.lu.tail.load() || p.lp.tail.load()){
        p.require_healthy();
        std::this_thread::sleep_for(std::chrono::microseconds(25));
    }
    p.require_healthy();
}
GriffinDiagnostics BTreeGriffin::diagnostics()const{
    auto& p=*impl_;
    std::lock_guard<std::mutex> guard(p.stats_guard);
    auto d=p.metrics;
    if(p.workers){
        for(size_t i=0;i<p.nworkers;++i){
            auto& w=p.workers[i];
            d.committed_batches+=w.lu.commits;
            d.tree_operations+=w.lu.applied;
            d.sync_cycles+=w.lu.cycles+w.lp.cycles;
            d.pending_keys+=w.lu.tail.load()-w.lu.head.load();
        }
        d.membership_operations=d.membership_batches=d.committed_batches;
        return d;
    }
    d.queue_batches=p.live.load();
    d.queue_peak_batches=p.peak.load();
    d.pending_keys=p.live.load();
    d.pending_peak_keys=p.peak.load();
    d.committed_batches=p.commits.load();
    d.value_only_batches=p.values.load();
    d.membership_batches=d.committed_batches-std::min(d.value_only_batches,d.committed_batches);
    d.membership_operations=p.operations.load();
    d.capacity_aborts=0;
    d.sync_work=p.sync_work.summary();
    d.sync_lag=p.sync_lag.summary();
    return d;
}
void BTreeGriffin::reset_diagnostics(){
    wait_synced();auto& p=*impl_;
    std::lock_guard<std::mutex> guard(p.stats_guard);
    for(size_t i=0;i<p.nworkers;++i){
        auto& w=p.workers[i];
        w.lu.cycles=w.lp.cycles=w.lu.applied=w.lu.commits=0;
        w.lu.head=w.lu.tail=0;
        w.lp.head=w.lp.tail=0;
    }
    p.metrics={};p.sync_work={};p.sync_lag={};
    p.commits=0;p.values=0;p.operations=0;p.peak=0;
}
bool BTreeGriffin::validate()const{
    try{
        wait_synced();auto& p=*impl_;
        if(p.baseline)return p.ordered.validate();
        size_t n=0;
        bool matched=true;
        p.ordered.scan(KeyRangeEnt::unbounded(),[&](idx_key_t k,void*){
            void* v=nullptr;
            if(!p.hash.lookup(k,v))matched=false;
            ++n;
        });
        return !p.live.load() && matched && p.ordered.validate() && n==p.hash.size();
    }catch(...){return false;}
}
struct BTreeGriffinTestPeer {static void before_sync(BTreeGriffin&,std::function<void()>);static void after_hash_batch(BTreeGriffin&,std::function<void()>);};
void BTreeGriffinTestPeer::before_sync(BTreeGriffin& t,std::function<void()> h){t.impl_->before_sync=std::move(h);}void BTreeGriffinTestPeer::after_hash_batch(BTreeGriffin& t,std::function<void()> h){t.impl_->after_hash_batch=std::move(h);}
} // namespace rrl
