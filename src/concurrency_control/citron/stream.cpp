#include "concurrency_control/citron/stream.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <stdexcept>
#include <thread>

namespace citron {
namespace {
using U = std::uint64_t;
using Word = std::atomic<U>;
using Clock = std::chrono::steady_clock;
static_assert(sizeof(Word)==8 && Word::is_always_lock_free);
constexpr U domain=U{1}<<63;
// The shared SegmentTree supports heights 1..15. Only the local path
// allocates eight bytes per node. Each extra level quadruples capacity.
constexpr unsigned max_height=15;
constexpr U expanded=U{1}<<63;
constexpr U occ=U{1}<<62, ticket=32767, counter=65535;
constexpr unsigned served=47, issued=32, done=16;
U inc(U v,unsigned shift,U mask) {
    return (v & ~(mask<<shift)) | ((((v>>shift)+1)&mask)<<shift);
}
void bump(Word& w,unsigned shift) {
    U v=w.load();
    while(!w.compare_exchange_weak(v,inc(v,shift,counter))) {}
}
struct Held {
    U node=0, mask=0;
    std::array<U,max_height> notified{};
    unsigned count=0, children=0;
};
struct alignas(64) Slot {
    // Excludes metadata handoff only during a lock/unlock call. No slot
    // remains busy while the transaction is accessing the data index.
    std::atomic<bool> busy{false};
    void enter(){
        while(busy.exchange(true,std::memory_order_acquire))
            while(busy.load(std::memory_order_relaxed))std::this_thread::yield();
    }
    void leave(){busy.store(false,std::memory_order_release);}
    std::array<Held,2> held{};
    unsigned count=0;
    rrl::txnid_t owner=0;
    CitronLockManager::Diagnostics stats{};
};
struct Access {
    Slot* slot;
    Access(Slot& s,bool dynamic):slot(dynamic?&s:nullptr){if(slot)slot->enter();}
    ~Access(){if(slot)slot->leave();}
    Access(const Access&)=delete;
};

// Level order as in Fig. 5. A new allocation contains a root and the
// rightmost three quarters of each enlarged level. No old word moves.
// row is the height above the leaves, pos the offset within that row.
struct Layout {
    std::array<std::unique_ptr<Word[]>,max_height+1> blocks;
    Word* base[max_height+1][max_height+1]{};
    unsigned initial;
    static std::unique_ptr<Word[]> allocate(U n){
        std::unique_ptr<Word[]> p(new Word[n]);
        for(U i=0;i<n;++i)p[i].store(0,std::memory_order_relaxed);
        return p;
    }
    explicit Layout(const SegmentTree& t):initial(t.height()){
        blocks[initial]=allocate(t.total_nodes());
        for(unsigned d=0;d<=initial;++d)
            base[initial-d][initial]=blocks[initial].get()+t.level_start(d)-1;
    }
    void append(unsigned h,std::unique_ptr<Word[]> block){
        blocks[h]=std::move(block);
        Word* p=blocks[h].get();
        base[h][h]=p++;
        for(unsigned d=1;d<=h;++d){
            base[h-d][h]=p;
            p+=3*(U{1}<<(2*d-2));
        }
    }
    Word& at(U index,unsigned h) const {
        if(h==initial)return blocks[initial][index-1];
        // level_start(d)=(4^d+2)/3, so 3*index-2 starts at 4^d.
        const unsigned d=(63-__builtin_clzll(3*index-2))/2;
        const U pos=index-(((U{1}<<(2*d))+2)/3);
        const unsigned row=h-d;
        const unsigned block=row+(pos?(65-__builtin_clzll(pos))/2:0);
        if(block<=initial)return base[row][initial][pos];
        if(!pos)return *base[row][block];
        return base[row][block][pos-(U{1}<<(2*(block-row)-2))];
    }
};
struct Binding { const void* manager=nullptr; Slot* slot=nullptr; };
thread_local Binding local;
}

struct Stream::Impl {
    SegmentTree tree;
    unsigned height,shift,m,k;
    size_t workers;
    std::chrono::nanoseconds wait;
    const bool dynamic;
    Layout layout;
    Word& word(U i) const {return layout.at(i,height);}
    alignas(64) Word capacity{0},maximizer{0};
    std::atomic<bool> spill{false};
    std::unique_ptr<Slot[]> slots;
    explicit Impl(const LockManagerConfig& c,unsigned address_height)
        :tree(c.tree_height),height(tree.height()),shift(63-6-2*address_height),
         m(c.client.m),k(c.client.k),workers(c.max_sessions),wait(c.client.t_wait_ns),dynamic(height<address_height),layout(tree) {
        if(!workers || workers>4096 || height>address_height || address_height>max_height || !k || k>2 || !m || m>16 ||
           !c.no_wait || !c.shared_as_exclusive || !c.server_host.empty() || wait.count()<=0)
            throw std::invalid_argument("invalid local Citron stream geometry");
        capacity.store(tree.units());
        slots.reset(new Slot[workers]);
    }

    // Algorithm 4, one fourfold step. Allocate before taking any slots.
    // Local handoff replaces the MDS refresh/abort protocol. Workers own
    // at most one slot, and never enter grow while holding that slot.
    void grow_one(){
        SegmentTree next(height+1);
        auto block=Layout::allocate(next.total_nodes()-tree.total_nodes());
        for(size_t n=0;n<workers;++n)slots[n].enter();
        U dc=0,dm=0;
        const U first=m<=height?tree.level_start(m-1):tree.first_leaf_index();
        const U end=tree.level_start(std::min(m,height));
        // With one new level only the old m-th level reaches a NEW
        // ancestor at distance m. Never interpret a leaf bitmap as Exp.
        for(U i=1;i<end;++i){
            const U v=word(i).fetch_or(expanded);
            if(i>=first){
                dc+=(v>>done)&counter;
                dm+=(v&counter)+bool(v&occ);
            }else if(i==1 && (v&occ)){
                // The old root itself had no notified parent.
                ++dm;
            }
        }
        // Extend each outstanding release list exactly once for each
        // contribution above. This also handles repeated expansions.
        auto relocate=[&](U x){return x+tree.level_count(tree.depth_of(x));};
        for(size_t n=0;n<workers;++n){
            auto& s=slots[n];
            for(unsigned t=0;t<s.count;++t){
                auto& h=s.held[t];
                bool carry=h.node==1 || (first<=h.node && h.node<end);
                h.node=relocate(h.node);
                for(unsigned j=0;j<h.count;++j){
                    auto& x=h.notified[j];
                    carry|=first<=x && x<end;
                    x=relocate(x);
                }
                if(carry)h.notified[h.count++]=1;
            }
        }
        block[0].store(((dc&counter)<<done)|(dm&counter));
        layout.append(++height,std::move(block));
        tree=std::move(next);
        capacity.store(tree.units());
        for(size_t n=0;n<workers;++n)slots[n].leave();
    }
    bool ensure(U hi){
        if(hi<=capacity.load())return true;
        // OR the inclusive last unit so an exact power-of-four endpoint
        // cannot overshoot the configured domain. Only outliers contend.
        maximizer.fetch_or(hi-1);
        if(spill.exchange(true))return hi<=capacity.load();
        try {
            const U limit=std::max(hi,maximizer.exchange(0)+1);
            while(capacity.load()<limit)grow_one();
        }catch(...){spill.store(false);throw;}
        spill.store(false);
        return true;
    }

    // k<=2 specialization of the tree knapsack. Descend to the LCA of
    // the endpoint leaves. Two nodes can improve the cover only when
    // exactly two children intersect. Each then gets a one-node budget.
    U lowest(U l,U r) const {
        U a=tree.first_leaf_index()+(l>>6),b=tree.first_leaf_index()+((r-1)>>6);
        while(a!=b){a=tree.parent(a);b=tree.parent(b);}
        return a;
    }
    unsigned cover(U l,U r,U (&nodes)[2]) const {
        const auto root=lowest(l,r);
        nodes[0]=root;
        if(k==1 || tree.is_leaf(root))return 1;
        const auto n=tree.node(root);
        const U width=(n.hi-n.lo)/4;
        const U split=n.lo+((l-n.lo)/width+1)*width;
        if(r>split+width)return 1;
        nodes[0]=lowest(l,split);
        nodes[1]=lowest(split,r);
        return 2;
    }
    bool ancestors_clear(U i) const {
        while(i>1){
            i=tree.parent(i);
            if(word(i).load()&occ)return false;
        }
        return true;
    }
    bool settled(U i,unsigned depth) const {
        for(unsigned j=0;j<m && j+depth<height;++j) {
            const U n=U{1}<<(2*j);
            for(U x=i;x<i+n;++x){
                const U v=word(x).load();
                if(((v>>done)&counter)!=(v&counter))return false;
            }
            i=tree.child(i,0);
        }
        return true;
    }
    void release(Held& h) {
        auto& w=word(h.node);
        while(h.children)word(tree.child(h.node,--h.children)).store(0);
        if(h.mask)w.fetch_and(~h.mask);
        else {
            U v=w.load();
            while(!w.compare_exchange_weak(v,inc(v & ~occ,served,ticket))) {}
        }
        for(unsigned j=0;j<h.count;++j)bump(word(h.notified[j]),done);
    }
    void drop(Slot& s) {
        while(s.count)release(s.held[--s.count]);
        s.owner=0;
    }
    bool claim(Slot& s,U i,U l,U r) {
        auto& w=word(i);
        const bool leaf=tree.is_leaf(i);
        auto& h=s.held[s.count];
        h.node=i;h.mask=0;h.count=0;
        // No-wait admission. Reserve a ticket only if immediately served.
        if(!leaf){
            U v=w.load();
            do {
                if((v&occ) || ((v>>issued)&ticket)!=((v>>served)&ticket))return false;
            }while(!w.compare_exchange_weak(v,inc(v,issued,ticket)));
        }
        const auto t1=Clock::now();
        if(!ancestors_clear(i)){
            if(!leaf) {
                U v=w.load();
                while(!w.compare_exchange_weak(v,inc(v,served,ticket))) {}
            }
            return false;
        }
        if(leaf){
            const U base=(i-tree.first_leaf_index())*64;
            h.mask=leaf_mask(l,r,base,base+64);
            U v=w.load();
            do { if(v&h.mask)return false; }while(!w.compare_exchange_weak(v,v|h.mask));
        }else w.fetch_or(occ);
        ++s.count; // every later failure must undo occupancy and notifications
        const auto t0=Clock::now();
        const unsigned depth=tree.depth_of(i);
        // §3.5.5. Notify parent, then every m levels. Redirect a high
        // notification to level m (root is level 1) unless it is the parent.
        for(unsigned distance=1;distance<=depth;distance+=m){
            unsigned target=depth-distance;
            if(distance>1 && target<m-1)target=m-1;
            U x=i;
            for(unsigned d=depth;d>target;--d)x=tree.parent(x);
            if(h.count && h.notified[h.count-1]==x)break;
            bump(word(x),0);
            h.notified[h.count++]=x;
        }
        if(i!=1 && Clock::now()-t1>wait*9999/10000)return false;
        // Local SC check also closes the ancestor race under OS preemption.
        if(!ancestors_clear(i))return false;
        if(leaf)return true;
        // §3.8: skip the time window only after claiming all 256 bits.
        if(depth+1==height){
            for(;h.children<4;++h.children){
                U empty=0;
                if(!word(tree.child(i,h.children)).compare_exchange_strong(empty,~U{0}))break;
            }
            if(h.children==4)return true;
            while(h.children)word(tree.child(i,--h.children)).store(0);
        }
        while(Clock::now()-t0<wait) {
#if defined(__i386__) || defined(__x86_64__)
            __builtin_ia32_pause();
#endif
        }
        return settled(i,depth);
    }
};
Stream::Stream(const LockManagerConfig& c,unsigned address_height):impl(new Impl(c,address_height)){}
unsigned Stream::current_height() const{return impl->height;}
unsigned Stream::key_shift() const{return impl->shift;}
Stream::~Stream()=default;
void Stream::prepare_lock_thread(size_t worker){
    if(worker>=impl->workers)throw std::out_of_range("Citron worker");
    local={impl.get(),&impl->slots[worker]};
}
rrl::RC Stream::lock(rrl::txnid_t id,rrl::LockMode mode,const rrl::KeyRangeEnt& r,
                     rrl::LockKind kind,std::vector<rrl::txnid_t>* conflicts){
    using namespace rrl;
    if(conflicts)conflicts->clear();
    if(local.manager!=impl.get())return ERROR;
    auto& s=*local.slot;
    ++s.stats.lock_calls;
    if(!id || kind!=LockKind::Predicate || !r.has_start || !r.has_end ||
       r.start_bound!=Bound::Closed || r.StartKey>=domain ||
       !((mode==LockMode::S && r.end_bound==Bound::Open && r.EndKey>r.StartKey && r.EndKey<=domain) ||
         (mode==LockMode::X && r.end_bound==Bound::Closed && r.EndKey==r.StartKey))){
        ++s.stats.lock_errors;return ERROR;
    }
    const U lo=r.StartKey>>impl->shift;
    const U hi=mode==LockMode::X?lo+1:((r.EndKey-1)>>impl->shift)+1;
    if(mode==LockMode::S)++s.stats.shared_mapped_to_exclusive;
    try {
        if(impl->dynamic && !impl->ensure(hi)){++s.stats.lock_aborts;return Abort;}
    }catch(const std::bad_alloc&){++s.stats.lock_errors;return ERROR;}
    Access access(s,impl->dynamic);
    if(s.owner){++s.stats.lock_errors;return ERROR;}
    U nodes[2];
    const auto n=impl->cover(lo,hi,nodes);
    s.owner=id;
    for(unsigned j=0;j<n;++j)if(!impl->claim(s,nodes[j],lo,hi)){
        impl->drop(s);++s.stats.lock_aborts;return Abort;
    }
    ++s.stats.lock_grants;
    return RCOK;
}
rrl::RC Stream::unlock(rrl::txnid_t,const rrl::KeyRangeEnt&,rrl::LockKind){return rrl::ERROR;}
rrl::RC Stream::unlock_all(rrl::txnid_t id){
    if(local.manager!=impl.get())return rrl::ERROR;
    auto& s=*local.slot;
    Access access(s,impl->dynamic);
    ++s.stats.unlock_calls;
    if(s.owner && s.owner!=id){++s.stats.unlock_failures;return rrl::ERROR;}
    impl->drop(s);
    return rrl::RCOK;
}
// Called only at the worker barrier or after join.
size_t Stream::get_lock_count(rrl::txnid_t id)const{
    size_t n=0;
    for(size_t i=0;i<impl->workers;++i){
        const auto& s=impl->slots[i];
        if(!id || s.owner==id)n+=s.count;
    }
    return n;
}
void Stream::reset_diagnostics(){
    for(size_t i=0;i<impl->workers;++i)impl->slots[i].stats={};
}
CitronLockManager::Diagnostics Stream::diagnostics()const{
    CitronLockManager::Diagnostics d{};
    d.sessions=impl->workers;
    for(size_t i=0;i<impl->workers;++i){
        const auto& a=impl->slots[i].stats;
        d.lock_calls+=a.lock_calls;d.lock_grants+=a.lock_grants;
        d.lock_aborts+=a.lock_aborts;d.lock_errors+=a.lock_errors;
        d.unlock_calls+=a.unlock_calls;d.unlock_failures+=a.unlock_failures;
        d.shared_mapped_to_exclusive+=a.shared_mapped_to_exclusive;
    }
    return d;
}
} // namespace citron
