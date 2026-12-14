#include "concurrency_control/griffin/griffin.h"
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <unordered_map>
#include <vector>

namespace rrl {
namespace {

// Griffin prototype data path. The hash table uses fixed-size atomic slots and
// the ordered membership index is a Harris-style sorted linked list. Updates
// publish with CAS and never take a page/tree mutex. Nodes are retained until
// index destruction, which avoids reclamation races in this prototype.
class LockFreeHash {
    struct Slot {
        std::atomic<std::uint8_t> state{0}; // 0 empty, 1 publishing, 2 live, 3 tombstone
        std::atomic<idx_key_t> key{0};
        std::atomic<void*> value{nullptr};
    };
    std::unique_ptr<Slot[]> slots_;
    std::size_t mask_{0};
    std::atomic<std::size_t> count_{0};
    static std::size_t hash(idx_key_t k) {
        k^=k>>30;k*=0xbf58476d1ce4e5b9ULL;k^=k>>27;
        k*=0x94d049bb133111ebULL;k^=k>>31;return static_cast<std::size_t>(k);
    }
public:
    void init(std::size_t capacity) {
        std::size_t n=1;while(n<capacity)n<<=1;
        slots_=std::unique_ptr<Slot[]>(new Slot[n]);mask_=n-1;count_=0;
    }
    bool lookup(idx_key_t key,void*& value) const {
        if(!slots_)return false;
        const auto start=hash(key)&mask_;
        for(std::size_t i=0;i<=mask_;++i) {
            const auto& s=slots_[(start+i)&mask_];
            const auto st=s.state.load(std::memory_order_acquire);
            if(st==0)return false;
            if(st==1)continue;
            if(s.key.load(std::memory_order_acquire)==key && st==2) {
                value=s.value.load(std::memory_order_acquire);return true;
            }
        }
        return false;
    }
    bool upsert(idx_key_t key,void* value) {
        if(!slots_)return false;
        const auto start=hash(key)&mask_;
        for(std::size_t i=0;i<=mask_;++i) {
            auto& s=slots_[(start+i)&mask_];auto st=s.state.load(std::memory_order_acquire);
            if((st==2 || st==1) && s.key.load(std::memory_order_acquire)==key) {
                while(st==1)st=s.state.load(std::memory_order_acquire);
                if(st==2){s.value.store(value,std::memory_order_release);return true;}
            }
            if(st==0 || st==3) {
                std::uint8_t expected=st;
                if(s.state.compare_exchange_weak(expected,1,std::memory_order_acq_rel)) {
                    s.key.store(key,std::memory_order_relaxed);s.value.store(value,std::memory_order_relaxed);
                    s.state.store(2,std::memory_order_release);count_.fetch_add(1,std::memory_order_relaxed);return true;
                }
            }
        }
        return false;
    }
    bool erase(idx_key_t key) {
        if(!slots_)return false;
        const auto start=hash(key)&mask_;
        for(std::size_t i=0;i<=mask_;++i) {
            auto& s=slots_[(start+i)&mask_];auto st=s.state.load(std::memory_order_acquire);
            if(st==0)return false;
            if(st==2 && s.key.load(std::memory_order_acquire)==key) {
                if(s.state.compare_exchange_weak(st,3,std::memory_order_acq_rel)) {count_.fetch_sub(1,std::memory_order_relaxed);return true;}
                --i;
            }
        }
        return false;
    }
    std::size_t size() const {return count_.load(std::memory_order_relaxed);}
};

class LockFreeOrdered {
    struct Node {
        idx_key_t key;
        std::atomic<void*> value;
        std::atomic<Node*> next{nullptr};
        std::atomic<Node*> all_next{nullptr};
        std::atomic<bool> removed{false};
        Node(idx_key_t k,void* v):key(k),value(v){}
    };
    Node head_{0,nullptr};
    std::atomic<Node*> allocations_{nullptr};
    bool find_window(idx_key_t key,Node*& pred,Node*& curr) const {
        retry:
        pred=const_cast<Node*>(&head_);curr=pred->next.load(std::memory_order_acquire);
        while(curr) {
            auto* next=curr->next.load(std::memory_order_acquire);
            if(curr->removed.load(std::memory_order_acquire)) {
                if(!pred->next.compare_exchange_weak(curr,next,std::memory_order_acq_rel))goto retry;
                curr=next;continue;
            }
            if(curr->key>=key)break;pred=curr;curr=next;
        }
        return true;
    }
    Node* make_node(idx_key_t key,void* value) {
        auto* raw=new Node(key,value);auto* first=allocations_.load(std::memory_order_relaxed);
        do {raw->all_next.store(first,std::memory_order_relaxed);}
        while(!allocations_.compare_exchange_weak(first,raw,std::memory_order_release,std::memory_order_relaxed));
        return raw;
    }
public:
    ~LockFreeOrdered() {auto* n=allocations_.load(std::memory_order_acquire);while(n){auto* next=n->all_next.load(std::memory_order_relaxed);delete n;n=next;}}
    bool insert(idx_key_t key,void* value) {
        for(;;) {
            Node* pred=nullptr;Node* curr=nullptr;find_window(key,pred,curr);
            if(curr && curr->key==key && !curr->removed.load(std::memory_order_acquire))return false;
            auto* n=make_node(key,value);n->next.store(curr,std::memory_order_relaxed);
            if(pred->next.compare_exchange_weak(curr,n,std::memory_order_release,std::memory_order_acquire))return true;
        }
    }
    bool erase(idx_key_t key) {
        for(;;) {
            Node* pred=nullptr;Node* curr=nullptr;find_window(key,pred,curr);
            if(!curr || curr->key!=key)return false;
            bool expected=false;if(!curr->removed.compare_exchange_weak(expected,true,std::memory_order_acq_rel))continue;
            auto* next=curr->next.load(std::memory_order_acquire);pred->next.compare_exchange_strong(curr,next,std::memory_order_acq_rel);return true;
        }
    }
    template<class F> void scan(const KeyRangeEnt& range,F&& f) const {
        auto* n=head_.next.load(std::memory_order_acquire);
        while(n) {
            auto* next=n->next.load(std::memory_order_acquire);
            if(range.has_end && (n->key>range.EndKey || (n->key==range.EndKey && range.end_bound==Bound::Open)))break;
            if(!n->removed.load(std::memory_order_acquire) && range.contains(n->key))f(n->key,n->value.load(std::memory_order_acquire));
            n=next;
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

struct BTreeGriffin::Impl {
    using Clock=std::chrono::steady_clock;
    static std::uint64_t elapsed(Clock::time_point start) {return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count();}
    struct Delta {idx_key_t key;bool remove;};
    struct Batch {std::vector<Delta> changes;Clock::time_point published;};
    LockFreeHash hash;LockFreeOrdered ordered;
    mutable std::shared_mutex fence;
    std::map<idx_key_t,std::size_t> pending;std::deque<Batch> queue;
    const std::size_t capacity,sync_limit;std::size_t busy_batches{0};
    std::atomic<bool> failed{false},online{false};bool initialized{false},stopping{false};
    std::atomic<std::size_t> count{0};GriffinDiagnostics metrics;LatencyHistogram sync_work,sync_lag;
    std::condition_variable_any changed;std::thread sync;std::function<void()> before_sync,after_hash_batch;
    explicit Impl(std::size_t c,std::size_t l):capacity(c),sync_limit(l){}
    bool healthy() const {return initialized && !failed.load();}
    void require_healthy() const {if(!healthy())throw std::runtime_error("Griffin index failed/uninitialized");}
    void synchronize() noexcept {
        try {std::vector<Batch> group;group.reserve(sync_limit);for(;;){group.clear();{
            std::unique_lock<std::shared_mutex> lock(fence);changed.wait(lock,[&]{return stopping||failed||!queue.empty();});if(failed||(stopping&&queue.empty()))return;
            auto n=std::min(sync_limit,queue.size());for(std::size_t i=0;i<n;++i){group.push_back(std::move(queue.front()));queue.pop_front();}busy_batches=group.size();}
            if(before_sync)before_sync();auto started=Clock::now();std::vector<Delta> final;
            for(const auto& b:group)for(const auto& d:b.changes){auto it=std::find_if(final.begin(),final.end(),[&](const Delta& x){return x.key==d.key;});if(it==final.end())final.push_back(d);else *it=d;}
            std::sort(final.begin(),final.end(),[](const Delta& a,const Delta& b){return a.key<b.key;});
            for(const auto& d:final){if(d.remove)ordered.erase(d.key);else {void* v=nullptr;if(!hash.lookup(d.key,v))throw std::runtime_error("Griffin hash/tree membership mismatch");ordered.insert(d.key,v);}}
            auto work=elapsed(started);std::unique_lock<std::shared_mutex> lock(fence);for(const auto& b:group)for(const auto& d:b.changes){auto it=pending.find(d.key);if(it==pending.end()||!it->second)throw std::runtime_error("Griffin pending underflow");if(!--it->second)pending.erase(it);}++metrics.sync_cycles;metrics.synced_batches+=group.size();metrics.tree_operations+=final.size();sync_work.add(work);for(const auto& b:group)sync_lag.add(elapsed(b.published));busy_batches=0;changed.notify_all();
        }} catch(...) {failed=true;std::unique_lock<std::shared_mutex> lock(fence);changed.notify_all();}}
};
BTreeGriffin::BTreeGriffin(std::size_t c,std::size_t l):impl_(new Impl(c,l)){if(!c||c>1048576||!l||l>1048576)throw std::invalid_argument("invalid Griffin queue parameters");}
BTreeGriffin::~BTreeGriffin(){if(impl_->sync.joinable()){{std::unique_lock<std::shared_mutex> l(impl_->fence);impl_->stopping=true;}impl_->changed.notify_all();impl_->sync.join();}}
RC BTreeGriffin::init(std::size_t order){if(impl_->initialized)return ERROR;impl_->hash.init(1u<<22);impl_->initialized=true;impl_->sync=std::thread([this]{impl_->synchronize();});(void)order;return RCOK;}
void BTreeGriffin::prepare_thread(std::size_t,std::size_t){impl_->require_healthy();impl_->online=true;}
bool BTreeGriffin::healthy() const{return impl_->initialized&&!impl_->failed.load();}
RC BTreeGriffin::insert(idx_key_t key,void* value){auto& p=*impl_;if(!p.healthy())return ERROR;if(p.online)return apply_batch({{key,static_cast<const std::uint64_t*>(value),false}});if(!p.hash.upsert(key,value))return Abort;p.ordered.insert(key,value);++p.count;return RCOK;}
RC BTreeGriffin::erase(idx_key_t key){return apply_batch({{key,nullptr,true}});}
RC BTreeGriffin::apply_batch(const std::vector<IndexMutation>& changes){auto& p=*impl_;if(!p.healthy())return ERROR;if(changes.empty())return RCOK;std::vector<const IndexMutation*> final;final.reserve(changes.size());
for(const auto& c:changes){auto it=std::find_if(final.begin(),final.end(),[&](const auto* x){return x->key==c.key;});if(it==final.end())final.push_back(&c);else *it=&c;}
std::sort(final.begin(),final.end(),[](const auto* a,const auto* b){return a->key<b->key;});try{std::unique_lock<std::shared_mutex> lock(p.fence);if(p.failed)return ERROR;std::vector<Impl::Delta> delta;for(const auto* c:final){void* old=nullptr;bool exists=p.hash.lookup(c->key,old),will=!c->remove;if(exists!=will)delta.push_back({c->key,!will});}if(!delta.empty()&&p.queue.size()+p.busy_batches>=p.capacity){++p.metrics.capacity_aborts;return AbortCapacity;}for(const auto* c:final){const auto& m=*c;void* prior=nullptr;const bool existed=p.hash.lookup(c->key,prior);if(m.remove){if(p.hash.erase(c->key))p.count.fetch_sub(1);}else if(!p.hash.upsert(c->key,const_cast<std::uint64_t*>(m.value))){p.failed=true;return ERROR;}else if(!existed)p.count.fetch_add(1);}if(p.after_hash_batch)p.after_hash_batch();for(const auto& d:delta)++p.pending[d.key];if(!delta.empty()){p.metrics.membership_operations+=delta.size();++p.metrics.membership_batches;p.queue.push_back({std::move(delta),Impl::Clock::now()});p.metrics.queue_peak_batches=std::max<std::uint64_t>(p.metrics.queue_peak_batches,p.queue.size()+p.busy_batches);p.metrics.pending_peak_keys=std::max<std::uint64_t>(p.metrics.pending_peak_keys,p.pending.size());p.changed.notify_all();}else ++p.metrics.value_only_batches;++p.metrics.committed_batches;return RCOK;}catch(...){p.failed=true;p.changed.notify_all();return ERROR;}}
bool BTreeGriffin::lookup(idx_key_t key,void*& value) const{auto& p=*impl_;p.require_healthy();return p.hash.lookup(key,value);}
void BTreeGriffin::scan_range_into(const KeyRangeEnt& range,std::vector<KeyValue>& out) const{out.clear();if(range.empty())return;auto& p=*impl_;p.require_healthy();std::unique_lock<std::shared_mutex> lock(p.fence);auto pending=[&]{auto it=range.has_start?p.pending.lower_bound(range.StartKey):p.pending.begin();for(;it!=p.pending.end();++it){if(range.has_end&&(it->first>range.EndKey||(it->first==range.EndKey&&range.end_bound==Bound::Open)))break;if(range.contains(it->first))return true;}return false;};p.changed.wait(lock,[&]{return p.failed.load()||!pending();});p.require_healthy();p.ordered.scan(range,[&](idx_key_t k,void*){void* v=nullptr;if(p.hash.lookup(k,v))out.push_back({k,v});});}
std::vector<KeyValue> BTreeGriffin::scan_range(const KeyRangeEnt& r) const{std::vector<KeyValue> out;scan_range_into(r,out);return out;}
std::size_t BTreeGriffin::size() const{return impl_->count.load();}
void BTreeGriffin::wait_synced() const{auto& p=*impl_;p.require_healthy();std::unique_lock<std::shared_mutex> l(p.fence);p.changed.wait(l,[&]{return p.failed||(p.queue.empty()&&!p.busy_batches);});p.require_healthy();}
GriffinDiagnostics BTreeGriffin::diagnostics() const{auto& p=*impl_;std::shared_lock<std::shared_mutex> l(p.fence);auto d=p.metrics;d.queue_batches=p.queue.size()+p.busy_batches;d.pending_keys=p.pending.size();d.sync_work=p.sync_work.summary();d.sync_lag=p.sync_lag.summary();return d;}
void BTreeGriffin::reset_diagnostics(){wait_synced();auto& p=*impl_;std::unique_lock<std::shared_mutex> l(p.fence);p.metrics={};p.sync_work=LatencyHistogram{};p.sync_lag=LatencyHistogram{};}
bool BTreeGriffin::validate() const{try{wait_synced();auto& p=*impl_;std::shared_lock<std::shared_mutex> l(p.fence);return p.pending.empty()&&p.ordered.validate()&&p.ordered.count()==p.hash.size()&&p.hash.size()==p.count.load();}catch(...){return false;}}
struct BTreeGriffinTestPeer {static void before_sync(BTreeGriffin&,std::function<void()>);static void after_hash_batch(BTreeGriffin&,std::function<void()>);};
void BTreeGriffinTestPeer::before_sync(BTreeGriffin& t,std::function<void()> h){t.impl_->before_sync=std::move(h);}void BTreeGriffinTestPeer::after_hash_batch(BTreeGriffin& t,std::function<void()> h){t.impl_->after_hash_batch=std::move(h);}
} // namespace rrl
