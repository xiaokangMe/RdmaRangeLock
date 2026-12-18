// GPL-3.0. FAST'23-inspired one-sided backend, independent wire format.
#include "storage/index/rolex_one_sided.h"
#include "common/execution_context.h"
#include "r2/src/common.hh"
#include "rolex/plr.hpp"
#include <chrono>
#include <queue>
#include <cassert>
#include "rolex/leaf_table.hpp"
#include <thread>
#include <cmath>
#include <algorithm>
#include <cstring>

namespace rolex::onesided {
namespace {
using namespace rrl;
using U = uint64_t;
using Clock = std::chrono::steady_clock;
constexpr U magic=0x52524c4f4e450002ULL;
constexpr U threshold=128;
struct Leaf { U size, keys[64], values[64]; };
using LT=::rolex::TableEntry;
static_assert(sizeof(LT)==8);
LT decode_lt(U v){ LT t{}; t.val=v; return t; }
LT link(U id,U next=0){LT t{}; t.leaf_num=id;t.synonym_leaf=next;return t;}
struct Slot { U fence; Leaf leaf; U checksum; };
U digest(const Leaf& l){
    U x=l.size;
    for(U j=0;j<std::min<U>(l.size,64);++j){
        x=(x^l.keys[j])*1099511628211ULL;
        x=(x^l.values[j])*1099511628211ULL;
    }
    return x;
}
struct Entry { U low,id; double slope,intercept; };
struct Segment { U low,active; };
struct Model {
    U count,lt,metadata,owner;
    U slotuse; // next free SLT index; zero is the null pointer
    LT slt[255];
};
struct Ticket { U sequence,pointer; };
struct Header {
    U tag,fingerprint,capacity,segments,next,live,tail;
    U segment(U i) const { return sizeof(Header)+i*sizeof(Segment); }
    U ring() const {return 2*segments+16;}
    U ticket(U n) const {return segment(segments)+(n%ring())*sizeof(Ticket);}
    U model(U n) const {return ticket(0)+ring()*sizeof(Ticket)+n*sizeof(Model);}
    U arena() const {return model(segments+capacity/threshold+2);}
    U slot(U id) const {return arena()+capacity*512+id*sizeof(Slot);}
};
U load_word(const U& x){ return __atomic_load_n(&x,__ATOMIC_SEQ_CST); }
void require(bool ok){ if(!ok) throw std::runtime_error("ROLEX RDMA: invalid image, capacity or transport failure"); }

void train(std::vector<Entry>& entries){
    // Piecewise PLR on physical leaf lower bounds. Store local coefficients
    // alongside each entry so the first prediction needs no remote search.
    size_t start=0;
    while(start<entries.size()){
        PLR<U,size_t> model(1);
        size_t i=start;
        while(i<entries.size() && model.add_point(entries[i].low,i)) ++i;
        auto [m,b]=model.get_segment().get_slope_intercept();
        for(;start<i;++start){
            entries[start].slope=m;
            entries[start].intercept=b;
        }
    }
}
}
struct RemoteRolexMemory::Impl {
    std::unique_ptr<unsigned char[]> region;
    Header* h;
    U cursor=0,generation=0,head=0;
    std::atomic<bool> stop{false};
    std::thread trainer;
    template<class T> T& at(U offset){return *reinterpret_cast<T*>(region.get()+offset);}
    U build(U i,std::vector<Entry>& entries){
        train(entries);
        U ptr=h->model(generation++);
        require(ptr+sizeof(Model)<=h->arena());
        auto& m=*new(region.get()+ptr) Model{};
        m.owner=i;m.slotuse=1;m.count=entries.size();
        m.lt=cursor;
        m.metadata=cursor+m.count*sizeof(LT);
        cursor=m.metadata+m.count*sizeof(Entry);
        require(cursor<=h->slot(0));
        memcpy(region.get()+m.metadata,entries.data(),m.count*sizeof(Entry));
        for(U j=0;j<m.count;++j) at<LT>(m.lt+8*j)=link(entries[j].id);
        return ptr;
    }
    // Snapshot in LT/SLT order. The writer splices a split directly after
    // its source, so retraining never sorts or copies the actual records.
    std::vector<Entry> snapshot(Model& m){
        std::vector<Entry> result;
        for(U j=0;j<m.count;++j){
            auto& w=at<U>(m.lt+8*j);
            for(;;){
                U v=load_word(w);
                if(stop.load()) return {};
                if(v&1){std::this_thread::yield();continue;}
                U keep=result.size();
                auto t=decode_lt(v);
                do{
                    U id=t.leaf_num;
                    result.push_back({load_word(at<Slot>(h->slot(id)).fence),id,0,0});
                    if(!t.synonym_leaf) break;
                    t=decode_lt(load_word(m.slt[t.synonym_leaf-1].val));
                }while(true);
                if(load_word(w)==v) break;
                result.resize(keep);
            }
        }
        return result;
    }
    void retrain(U ptr){
        auto& old=at<Model>(ptr);
        auto& active=at<Segment>(h->segment(old.owner)).active;
        if(load_word(active)!=ptr) return;
        auto entries=snapshot(old);
        if(stop.load()) return;
        U fresh=build(old.owner,entries);
        auto& next=at<Model>(fresh);
        // Freeze old routing, drain lock owners. Old storage is never reused.
        __atomic_store_n(&active,ptr|1,__ATOMIC_SEQ_CST);
        auto complete=snapshot(old);
        if(stop.load()) return;
        U j=0;
        LT* tail=nullptr;
        for(auto& e:complete){
            if(j<entries.size() && e.id==entries[j].id){
                tail=&at<LT>(next.lt+8*j++);
            }else{
                require(tail && next.slotuse<=255);
                tail->synonym_leaf=next.slotuse;
                tail=&next.slt[next.slotuse++-1];
                *tail=link(e.id);
            }
        }
        require(j==entries.size());
        __atomic_store_n(&active,fresh,__ATOMIC_SEQ_CST);
        if(next.slotuse>threshold) urgent.push(fresh);
    }
    std::queue<U> pending,urgent;
    void schedule(){
        while(!stop.load()){
            auto& t=at<Ticket>(h->ticket(head));
            if(load_word(t.sequence)==head+1){
                U ptr=load_word(t.pointer);
                __atomic_store_n(&t.sequence,head+h->ring(),__ATOMIC_SEQ_CST);
                ++head;
                pending.push(ptr);
                continue;
            }
            // Only inspect models dequeued from CirQ, never the full directory.
            size_t n=pending.size();
            while(n--){
                U ptr=pending.front();pending.pop();
                auto& m=at<Model>(ptr);
                if(load_word(m.slotuse)>=240) urgent.push(ptr);
                else pending.push(ptr);
            }
            auto& q=urgent.empty()?pending:urgent;
            if(q.empty()){std::this_thread::sleep_for(std::chrono::microseconds(50));continue;}
            U ptr=q.front();q.pop();
            retrain(ptr);
        }
    }
    Impl(const RemoteRolexConfig& c,const Seed& seed){
        U count=(seed.size()+31)/32;
        require(count && c.leaf_capacity>count && c.leaf_capacity<=UINT32_MAX && c.leaf_slots==64);
        Header layout{magic,remote::seed_fingerprint(seed),c.leaf_capacity,(count+63)/64,count,seed.size()};
        region.reset(new unsigned char[layout.slot(layout.capacity)]{});
        h=new(region.get()) Header(layout);
        cursor=h->arena();
        for(U n=0;n<h->ring();++n) new(region.get()+h->ticket(n)) Ticket{n,0};
        for(U i=0;i<h->segments;++i){
            std::vector<Entry> entries;
            for(U id=i*64;id<std::min(count,i*64+64);++id){
                auto& s=*new(region.get()+h->slot(id)) Slot{};
                s.fence=id ? seed[id*32].first : 0;
                entries.push_back({s.fence,id,0,0});
                for(U k=id*32;k<std::min<U>(seed.size(),id*32+32);++k){
                    s.leaf.keys[s.leaf.size]=seed[k].first;
                    s.leaf.values[s.leaf.size++]=seed[k].second;
                }
                s.checksum=digest(s.leaf);
            }
            new(region.get()+h->segment(i)) Segment{entries.front().low,build(i,entries)};
        }
        trainer=std::thread([this]{schedule();});
    }
    ~Impl(){stop=true;trainer.join();}
};
RemoteRolexMemory::RemoteRolexMemory(const RemoteRolexConfig& c,const Seed& s):impl_(new Impl(c,s)){}
RemoteRolexMemory::~RemoteRolexMemory()=default;
void* RemoteRolexMemory::data(){return impl_->region.get();}
size_t RemoteRolexMemory::bytes()const{return impl_->h->slot(impl_->h->capacity);}
namespace {
struct Cache { U epoch=0,lt=0; std::vector<U> pieces; std::vector<Entry> entries; };
struct Session {
    RdmaConnection conn;
    Header h{};
    std::vector<U> lows, values;
    std::vector<Cache> models;

    std::atomic<U> ops{0},reads{0},writes{0};
    U addr(U off,U n){
        auto& m=conn.remote_memory();
        require(off<=m.length && n<=m.length-off);
        return m.address+off;
    }
    auto key(){return conn.remote_memory().rkey;}
    void read(U off,void* dst,U n){
        require(conn.read(addr(off,n),key(),dst,n));
        ++ops; reads+=n;
    }
    U word(U off){U v;read(off,&v,8);return v;}
    void write(U off,const void* src,U n){
        require(conn.write(addr(off,n),key(),src,n));
        ++ops; writes+=n;
    }
    U cas(U off,U before,U after){
        U v;
        require(conn.compare_swap(addr(off,8),key(),before,after,v));
        ++ops;return v;
    }
    U increment(U off){
        U v;
        require(conn.fetch_add(addr(off,8),key(),1,v));
        ++ops;return v;
    }
    void open(const std::string& host,uint16_t port,U fingerprint){
        require(conn.connect_client(host,port));
        read(0,&h,sizeof h);
        require(h.tag==magic && h.fingerprint==fingerprint && h.capacity<=UINT32_MAX &&
                h.segments && h.segments<=h.capacity && h.slot(h.capacity)==conn.remote_memory().length);
        models.resize(h.segments);
        std::vector<Segment> all(h.segments);
        for(U j=0;j<h.segments;j+=1024)
            read(h.segment(j),all.data()+j,std::min<U>(1024,h.segments-j)*sizeof(Segment));
        for(auto& d:all) lows.push_back(d.low);
        require(lows.front()==0 && std::is_sorted(lows.begin(),lows.end()));
    }
    U segment(U k){return std::upper_bound(lows.begin(),lows.end(),k)-lows.begin()-1;}
    U epoch(U i){return word(h.segment(i)+offsetof(Segment,active));}
    bool refresh(U i){
        auto& c=models[i];
        U version=epoch(i);
        if(version&1) return false;
        if(c.epoch==version) return true;
        Model d;
        read(version,&d,offsetof(Model,slotuse));
        require(d.owner==i && d.count && d.count<=h.capacity);
        c.epoch=0;
        c.lt=d.lt;
        c.entries.resize(d.count);
        for(U j=0;j<d.count;j+=1024)
            read(d.metadata+j*sizeof(Entry),&c.entries[j],std::min<U>(1024,d.count-j)*sizeof(Entry));
        if(epoch(i)!=version) return false;
        c.pieces.clear();
        for(U j=0;j<d.count;++j){
            auto& a=c.entries;
            if(!j || a[j].slope!=a[j-1].slope || a[j].intercept!=a[j-1].intercept)
                c.pieces.push_back(j);
        }
        c.epoch=version;
        return true;
    }
    U locate(U i,U k){
        auto& a=models[i].entries;
        auto& pieces=models[i].pieces;
        auto piece=std::upper_bound(pieces.begin(),pieces.end(),k,
            [&](U key,U pos){return key<a[pos].low;});
        require(piece!=pieces.begin());
        U j=*std::prev(piece);
        // Piecewise linear prediction, corrected against exact lower fences.
        double rank=a[j].slope*k+a[j].intercept;
        if(std::isfinite(rank)) j=std::clamp(rank,0.,double(a.size()-1));
        if(a[j].low<=k && (j+1==a.size() || a[j+1].low>k)) return j;
        return std::upper_bound(a.begin(),a.end(),k,[](U k,const Entry& e){return k<e.low;})-a.begin()-1;
    }
    U offset(U id){require(id<h.capacity);return h.slot(id);}
    struct Page { U id,index; Slot slot; };
    void enqueue(U model){
        U ticket=increment(offsetof(Header,tail));
        U off=h.ticket(ticket);
        // One outstanding notification per model. Publish payload before sequence.
        require(word(off)==ticket);
        write(off+8,&model,8);
        U ready=ticket+1;
        write(off,&ready,8);
    }
    void chain(U model,U v,std::vector<Page>& pages){
        auto t=decode_lt(v);
        require(!t.leaf_region);
        pages.push_back({U(t.leaf_num),0,{}});
        for(U pos=t.synonym_leaf,n=0;pos;++n){
            require(n<255);
            t=decode_lt(word(model+offsetof(Model,slt)+8*(pos-1)));
            require(!t.leaf_region);
            pages.push_back({U(t.leaf_num),pos,{}});
            pos=t.synonym_leaf;
        }
    }
    bool fetch(std::vector<Page>& pages){
        std::vector<RdmaReadRequest> batch;
        for(U j=0;j<pages.size();++j){
            batch.push_back({addr(offset(pages[j].id),sizeof(Slot)),key(),&pages[j].slot,sizeof(Slot)});
            if(batch.size()==128 || j+1==pages.size()){
                require(conn.read_batch(batch));
                ops+=batch.size();reads+=batch.size()*sizeof(Slot);
                batch.clear();
            }
        }
        for(auto& p:pages)
            if(p.slot.leaf.size>64 || digest(p.slot.leaf)!=p.slot.checksum) return false;
        return true;
    }
    // A split inside an SLT chain can leave the root LT word unchanged.
    // Recheck all visited links in batches after the payload reads.
    bool stable(U model,const std::vector<Page>& pages){
        std::vector<RdmaReadRequest> batch;
        U observed[128],expected[128];
        for(U j=0;j<pages.size();++j){
            auto& page=pages[j];
            if(!page.index) continue;
            U n=batch.size();
            U off=model+offsetof(Model,slt)+8*(page.index-1);
            expected[n]=link(page.id,j+1<pages.size()?pages[j+1].index:0).val;
            batch.push_back({addr(off,8),key(),&observed[n],8});
            if(batch.size()==128 || j+1==pages.size() || !pages[j+1].index){
                require(conn.read_batch(batch));
                ops+=batch.size(); reads+=8*batch.size();
                if(!std::equal(expected,expected+batch.size(),observed)) return false;
                batch.clear();
            }
        }
        return true;
    }
    bool scan(U i,U first,U last,const KeyRangeEnt& r,std::vector<KeyValue>& rows,U limit){
        if(!refresh(i)) return false;
        auto& c=models[i];
        U end=locate(i,last)+1;
        U j=locate(i,std::max(first,lows[i]));
        if(j) --j; // Figure 6: also cover the preceding trained leaf and its SLT.
        for(;j<end;){
            U n=std::min<U>({128,end-j,limit-rows.size()});
            std::vector<Page> pages;
            std::vector<U> before(n),after(n);
            read(c.lt+8*j,before.data(),8*n);
            for(U v:before){
                if(v&1) return false;
                chain(c.epoch,v,pages);
            }
            if(!fetch(pages) || !stable(c.epoch,pages)) return false;
            read(c.lt+8*j,after.data(),8*n);
            if(before!=after || epoch(i)!=c.epoch) return false;
            for(auto& page:pages){
                auto& l=page.slot.leaf;
                for(U k=0;k<l.size;++k) if(r.contains(l.keys[k])){
                    rows.push_back({l.keys[k],nullptr});
                    values.push_back(l.values[k]);
                    if(rows.size()==limit) return true;
                }
            }
            j+=n;
        }
        return true;
    }
    bool put(U k,U value){
        U i=segment(k);
        if(!refresh(i)) return false;
        auto& c=models[i];
        U index=locate(i,k);
        U off=c.lt+8*index;
        U v=word(off);
        Slot initial;
        read(offset(decode_lt(v).leaf_num),&initial,sizeof initial);
        if(initial.fence>k || (v&1) || cas(off,v,v+1)!=v) return false;
        if(epoch(i)!=c.epoch){
            require(cas(off,v+1,v)==v+1);
            return false;
        }
        std::vector<Page> pages;
        chain(c.epoch,v,pages);
        require(fetch(pages));
        Page* target=&pages[0];
        for(auto& p:pages)
            if(p.slot.fence<=k && p.slot.fence>target->slot.fence) target=&p;
        auto& l=target->slot.leaf;
        require(l.size<=64);
        U pos=std::lower_bound(l.keys,l.keys+l.size,k)-l.keys;
        bool fresh=pos==l.size || l.keys[pos]!=k;
        U next=v,idx=0;
        bool split=fresh && l.size==64;
        Leaf* dst=&l;
        Slot right{};
        U id=0;
        if(split){
            idx=increment(c.epoch+offsetof(Model,slotuse));
            if(idx>255){
                require(cas(off,v+1,v)==v+1);
                return false;
            }
            id=increment(offsetof(Header,next));
            if(id>=h.capacity){
                require(cas(off,v+1,v)==v+1);
                throw std::runtime_error("ROLEX physical leaf pool exhausted");
            }

            right.fence=l.keys[32];
            right.leaf.size=l.size=32;
            std::copy_n(l.keys+32,32,right.leaf.keys);
            std::copy_n(l.values+32,32,right.leaf.values);
            if(k>=right.fence){pos-=32;dst=&right.leaf;}

        }
        if(fresh){
            for(U j=dst->size;j>pos;--j){
                dst->keys[j]=dst->keys[j-1];dst->values[j]=dst->values[j-1];
            }
            ++dst->size;
            dst->keys[pos]=k;
        }
        dst->values[pos]=value;
        target->slot.checksum=digest(l);
        if(split){
            U pred=target->index;
            U prev=pred?c.epoch+offsetof(Model,slt)+8*(pred-1):off;
            LT parent=decode_lt(pred?word(prev):v);
            LT child=link(id,parent.synonym_leaf);
            parent.synonym_leaf=idx;
            right.checksum=digest(right.leaf);
            U at=c.epoch+offsetof(Model,slt)+8*(idx-1);
            std::vector<RdmaWriteRequest> batch{
                {addr(offset(id),sizeof right),key(),&right,sizeof right},
                {addr(at,8),key(),&child,8},
                {addr(offset(target->id),sizeof(Slot)),key(),&target->slot,sizeof(Slot)}
            };
            if(pred) batch.push_back({addr(prev,8),key(),&parent,8});
            else next=parent.val;
            require(conn.write_batch(batch));
            ops+=batch.size(); writes+=2*sizeof(Slot)+8+(pred?8:0);
        }else write(offset(target->id),&target->slot,sizeof(Slot));
        if(fresh) increment(offsetof(Header,live));
        require(cas(off,v+1,next)==v+1);
        if(idx==threshold) enqueue(c.epoch);
        return true;
    }
};
}
struct RolexRdmaIndex::Impl {
    Session admin;
    std::vector<std::unique_ptr<Session>> workers;
    std::atomic<bool> failed{false};
    U timeout=10000;
    Session& session(){
        if(execution_index_owner()==this) return *static_cast<Session*>(execution_index_session());
        require(!execution_index_owner());
        return admin;
    }
    template<class F> void retry(F f){
        try{
            auto until=Clock::now()+std::chrono::milliseconds(timeout);
            while(!failed && !f()){
                if(Clock::now()>=until) throw std::runtime_error("ROLEX contention timeout");
                cooperative_yield();
            }
            require(!failed);
        }catch(...){failed=true;throw;}
    }
    U sum(std::atomic<U> Session::*member)const{
        U n=(admin.*member).load();
        for(auto& w:workers) n+=((*w).*member).load();
        return n;
    }
};
RolexRdmaIndex::RolexRdmaIndex():impl_(new Impl){}
RolexRdmaIndex::~RolexRdmaIndex(){finish_thread();}
bool RolexRdmaIndex::connect(const std::string& host,uint16_t port,size_t n,U fingerprint,U timeout){
    require(n && impl_->workers.empty());
    impl_->timeout=timeout;
    impl_->admin.open(host,port,fingerprint);
    for(U i=0;i<n;++i){
        auto w=std::make_unique<Session>();
        w->open(host,port,fingerprint);
        impl_->workers.push_back(std::move(w));
    }
    return true;
}
RC RolexRdmaIndex::init(size_t){return impl_->workers.empty()?ERROR:RCOK;}
void RolexRdmaIndex::prepare_thread(size_t w,size_t cap){
    require(!execution_index_owner() && w<impl_->workers.size());
    auto& s=*impl_->workers[w];
    s.values.reserve(cap);
    execution_index_owner()=impl_.get();
    execution_index_session()=&s;
}
void RolexRdmaIndex::finish_thread()noexcept{
    if(execution_index_owner()==impl_.get()){
        execution_index_session()=nullptr;
        execution_index_owner()=nullptr;
    }
}
void RolexRdmaIndex::prepare_write_capacity(size_t){}
bool RolexRdmaIndex::healthy()const{return !impl_->failed;}
size_t RolexRdmaIndex::size()const{return impl_->session().word(offsetof(Header,live));}
RC RolexRdmaIndex::insert(idx_key_t k,void* p){
    if(!p) return ERROR;
    auto& s=impl_->session();
    impl_->retry([&]{return s.put(k,*static_cast<U*>(p));});
    return RCOK;
}
RC RolexRdmaIndex::erase(idx_key_t){return ERROR;}
RC RolexRdmaIndex::apply_batch(const std::vector<IndexMutation>& m){
    if(m.empty()) return RCOK;
    if(m.size()!=1 || m.front().remove) return ERROR;
    return insert(m.front().key,const_cast<U*>(m.front().value));
}
void RolexRdmaIndex::scan_range_into(const KeyRangeEnt& r,std::vector<KeyValue>& out)const{
    scan_limited(r,SIZE_MAX,out);
}
void RolexRdmaIndex::scan_count_into(rrl::idx_key_t start,std::size_t count,std::vector<KeyValue>& out)const{
    scan_limited(KeyRangeEnt::from_left(start),count,out);
}
void RolexRdmaIndex::scan_limited(const KeyRangeEnt& r,std::size_t limit,std::vector<KeyValue>& out)const{
    out.clear();
    if(!limit || r.empty()) return;
    auto& s=impl_->session();
    s.values.clear();
    U first=r.has_start?r.StartKey:0,last=r.has_end?r.EndKey:UINT64_MAX;
    U end=s.segment(last);
    for(U i=s.segment(first);i<=end && out.size()<limit;++i){
        U keep=out.size();
        impl_->retry([&]{
            out.resize(keep);
            s.values.resize(keep);
            return s.scan(i,first,last,r,out,limit);
        });
    }
    for(U j=0;j<out.size();++j) out[j].value=&s.values[j];
}
std::vector<KeyValue> RolexRdmaIndex::scan_range(const KeyRangeEnt& r)const{
    std::vector<KeyValue> rows;
    scan_range_into(r,rows);
    return rows;
}
bool RolexRdmaIndex::lookup(idx_key_t k,void*& v)const{
    auto rows=scan_range(KeyRangeEnt::point(k));
    v=rows.empty()?nullptr:rows.front().value;
    return v!=nullptr;
}
bool RolexRdmaIndex::validate()const{
    auto rows=scan_range(KeyRangeEnt::unbounded());
    return rows.size()==size() && std::adjacent_find(rows.begin(),rows.end(),
        [](auto a,auto b){return a.key>=b.key;})==rows.end();
}
U RolexRdmaIndex::rdma_operations()const{return impl_->sum(&Session::ops);}
U RolexRdmaIndex::read_bytes()const{return impl_->sum(&Session::reads);}
U RolexRdmaIndex::write_bytes()const{return impl_->sum(&Session::writes);}
bool RolexRdmaIndex::key_neighbors(rrl::idx_key_t key,rrl::IndexKeyNeighbors&o)const{o={};std::vector<rrl::idx_key_t>ks;if(!key_range_into(rrl::KeyRangeEnt::from_left(0),ks))return false;auto it=std::lower_bound(ks.begin(),ks.end(),key);o.present=it!=ks.end()&&*it==key;if(it!=ks.begin()){o.has_predecessor=true;o.predecessor=*(it-1);}if(it!=ks.end()&&( !o.present)){o.has_successor=true;o.successor=*it;}else if(o.present&&it+1!=ks.end()){o.has_successor=true;o.successor=*(it+1);}return true;}
bool RolexRdmaIndex::key_range_into(const rrl::KeyRangeEnt&r,std::vector<rrl::idx_key_t>&out)const{std::vector<rrl::KeyValue> kv;scan_range_into(r,kv);out.clear();for(auto&x:kv)out.push_back(x.key);return true;}
}
