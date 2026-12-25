#include "txn/workload.h"
#include "txn/shared_dataset.h"
#include <unordered_map>
#include <iostream>
#include <set>
#include <stdexcept>
#include <limits>
#include <algorithm>
#include <array>
#include <thread>
#include <atomic>
#include <mutex>
namespace rrl { bool seed_index(BTreeIndex&, const WorkloadTrace&, std::unordered_map<idx_key_t,std::uint64_t>&); }
using namespace rrl;
int main(){
  auto fail=[](bool ok,const char* msg){if(!ok)std::cerr<<"FAIL: "<<msg<<"\n";return ok;};
  // Independent reference: enumerate preceding sibling subtrees by width.
  auto rank_matches=[](idx_key_t key){
    const idx_key_t end=idx_key_t{1}<<63;
    if(!key)return workload_detail::decimal_key_rank(0)==0;
    auto digits=std::to_string(key);
    idx_key_t expected=digits.size(), prefix=0;
    for(char digit:digits){
      auto first=prefix*10+(prefix==0);
      prefix=prefix*10+(digit-'0');
      for(auto sibling=first;sibling<prefix;++sibling){
        for(idx_key_t scale=1;sibling<=(end-1)/scale;scale*=10){
          auto remaining=end-sibling*scale;
          expected+=remaining<scale?remaining:scale;
        }
      }
    }
    return workload_detail::decimal_key_rank(key)==expected;
  };
  for(idx_key_t p=1;p<=1000000000000000000ULL;p*=10)
    for(unsigned digit=1;digit<=9;++digit)
      for(auto key:{digit*p-1,digit*p,digit*p+1})
        if(!fail(rank_matches(key),"decimal rank at prefix boundary"))return 1;
  for(idx_key_t i=0;i<2048;++i)
    if(!fail(rank_matches((idx_key_t{1}<<63)-i) && rank_matches(ycsb_hash_key(i)),
             "decimal rank near upper bound and on hashed keys"))return 1;
  WorkloadConfig a; a.kind=WorkloadKind::YcsbA;a.key_count=1000;a.transaction_count=100;a.operations_per_transaction=10;a.zipf_theta=0;a.seed=9;
  auto ta=WorkloadTrace::generate(a); if(!fail(ta.transactions().size()==100,"ycsb txn")||!fail(ta.transactions()[0].operations.size()==10,"ycsb ops"))return 1;
  WorkloadConfig e=a;e.kind=WorkloadKind::YcsbE;e.range_length=8;auto te=WorkloadTrace::generate(e);
  {
    auto config=e;
    config.insert_placement=InsertPlacement::HotUnique;
    config.scan_proportion=0.75;
    OfficialYcsbEStream blocking(config,4), spinning(config,4,false,true);
    std::array<TransactionTrace,4> lhs,rhs;
    const auto deadline=std::chrono::steady_clock::time_point::max();
    for(unsigned batch=0;batch<512;++batch){
      for(unsigned w=0;w<4;++w){
        if(!blocking.next(w,lhs[w],deadline) || !spinning.next(w,rhs[w],deadline))return 1;
        const auto& x=lhs[w].operations.at(0);
        const auto& y=rhs[w].operations.at(0);
        if(!fail(x.kind==y.kind && x.key==y.key && x.end_key==y.end_key && x.value==y.value &&
                 lhs[w].txn_id==rhs[w].txn_id,"stream wait policy changed request"))return 1;
      }
      // Complete inserts out of order, leaving occasional holes at the frontier.
      for(unsigned w:{3u,1u,0u,2u}){
        const bool commit=(batch+w)%5!=0;
        blocking.complete(w,lhs[w],commit);
        spinning.complete(w,rhs[w],commit);
      }
    }
  }
  for(bool spin:{false,true}){
    auto c=e;c.key_count=1;c.scan_proportion=0;c.insert_placement=InsertPlacement::HotUnique;
    const auto deadline=std::chrono::steady_clock::time_point::max();
    OfficialYcsbEStream stream(c,3,false,spin);
    TransactionTrace x,y,z;
    stream.next(0,x,deadline);stream.next(1,y,deadline);
    if(!fail(x.operations[0].key!=y.operations[0].key,"concurrent HotUnique reservations collide"))return 1;
    stream.complete(0,x,false);
    stream.next(2,z,deadline);
    if(!fail(x.operations[0].key==z.operations[0].key,"rollback did not free key"))return 1;
    stream.complete(1,y,true);stream.complete(2,z,true);
    c.insert_placement=InsertPlacement::HotDuplicate;
    OfficialYcsbEStream dup(c,2,false,spin);
    dup.next(0,x,deadline);dup.next(1,y,deadline);
    if(!fail(x.operations[0].key==y.operations[0].key,"duplicate placement changed"))return 1;
    dup.complete(0,x,true);dup.complete(1,y,true);
    c.insert_placement=InsertPlacement::HotUnique;c.key_count=64;c.scan_proportion=.6;
    OfficialYcsbEStream mixed(c,8,false,spin);
    std::mutex guard;std::set<idx_key_t> taken;
    for(unsigned k=0;k<c.key_count;++k)taken.insert(ycsb_string_order_key(k));
    std::atomic<bool> ok{true};
    std::array<std::thread,8> threads;
    for(unsigned w=0;w<threads.size();++w)threads[w]=std::thread([&,w]{
      TransactionTrace t;
      for(unsigned i=0;i<1000;++i){
        mixed.next(w,t,deadline);
        const auto& op=t.operations.at(0);
        if(op.kind==OperationKind::Insert){
          std::lock_guard<std::mutex> lock(guard);
          if(!taken.insert(op.key).second)ok=false;
          const bool commit=i%5!=0;
          mixed.complete(w,t,commit);
          if(!commit)taken.erase(op.key);
        }else{
          if(op.key>=op.end_key)ok=false;
          mixed.complete(w,t,true);
        }
      }
    });
    for(auto& t:threads)t.join();
    if(!fail(ok,"concurrent stream uniqueness"))return 1;
  }
  // Keep an independent ordered set containing only committed keys.
  // Check wide scans spanning several partitions while inserts are pending.
  for(bool spin:{false,true}){
    auto c=e;c.key_count=8192;c.scan_proportion=.70;c.range_length=240;
    c.insert_placement=InsertPlacement::HotUnique;
    OfficialYcsbEStream stream(c,8,false,spin);
    std::set<idx_key_t> visible,pending;
    for(idx_key_t i=0;i<c.key_count;++i)visible.insert(ycsb_string_order_key(i));
    std::array<TransactionTrace,8> batch;
    for(unsigned round=0;round<500;++round){
      for(unsigned w=0;w<batch.size();++w){
        stream.next(w,batch[w],std::chrono::steady_clock::time_point::max());
        const auto& op=batch[w].operations.at(0);
        if(op.kind==OperationKind::Insert){
          if(!fail(!visible.count(op.key) && pending.insert(op.key).second,"duplicate reservation"))return 1;
        }else{
          auto it=visible.lower_bound(op.key);
          auto count=op.value & 0xffffffffULL;
          if(!fail(count<=c.range_length,"scan too long"))return 1;
          idx_key_t last=op.key;
          for(idx_key_t n=0;n<count;++n){
            if(!fail(it!=visible.end(),"scan past committed set"))return 1;
            last=*it++;
          }
          if(!fail(op.end_key==(it==visible.end()?last+1:*it),"incorrect committed scan fence"))return 1;
        }
      }
      for(unsigned w:{6u,2u,0u,4u,7u,3u,1u,5u}){
        const auto& op=batch[w].operations.at(0);
        bool commit=(round+w)%5!=0;
        stream.complete(w,batch[w],commit);
        if(op.kind==OperationKind::Insert){
          pending.erase(op.key);
          if(commit)visible.insert(op.key);
        }
      }
    }
  }
  {
    const std::vector<idx_key_t> initial{1,5};
    const std::set<idx_key_t> inserted{6},reserved{7};
    if(!fail(place_insert(InsertPlacement::HotUnique,1,5,initial,inserted,0,&reserved)==8,
             "fallback overwrote a committed or pending key"))return 1;
  }
  // Deliberately finish out of order and leave several holes below
  // the high-water mark. A rollback must not skip a lower free key.
  {
    auto c=e;c.key_count=64;c.scan_proportion=0;
    c.insert_placement=InsertPlacement::HashedSequence;
    OfficialYcsbEStream stream(c,5,false,true);
    std::array<TransactionTrace,5> batch;
    auto next=[&](unsigned w,idx_key_t logical){
      stream.next(w,batch[w],std::chrono::steady_clock::time_point::max());
      return batch[w].operations.at(0).key==ycsb_string_order_key(logical);
    };
    for(unsigned w=0;w<5;++w)if(!fail(next(w,64+w),"fresh logical key"))return 1;
    for(unsigned w:{4u,3u,0u,2u,1u})stream.complete(w,batch[w],w==0 || w==2 || w==4);
    if(!fail(next(0,65) && next(1,67) && next(2,69),"recycle in order"))return 1;
    stream.complete(1,batch[1],true);
    stream.complete(2,batch[2],true);
    stream.complete(0,batch[0],false);
    if(!fail(next(0,65),"repeat rollback"))return 1;
    stream.complete(0,batch[0],true);
    if(!fail(next(0,70),"frontier after recycling"))return 1;
    stream.complete(0,batch[0],true);
  }
  // Saturate the partition pin budget, cross empty tails and verify that
  // replay preserves the sampled length (including truncation at EOF).
  for(bool spin:{false,true}){
    auto c=e;c.key_count=8192;c.range_length=16384;c.scan_proportion=.75;
    c.zipf_theta=1.2;c.insert_placement=InsertPlacement::HotUnique;
    OfficialYcsbEStream ranges(c,1,false,spin),counts(c,1,true,spin);
    std::vector<idx_key_t> visible;
    for(idx_key_t i=0;i<c.key_count;++i)visible.push_back(ycsb_string_order_key(i));
    std::sort(visible.begin(),visible.end());
    unsigned wide=0,truncated=0;
    for(unsigned i=0;i<512;++i){
      TransactionTrace a,b;
      auto deadline=std::chrono::steady_clock::time_point::max();
      ranges.next(0,a,deadline);counts.next(0,b,deadline);
      auto& op=a.operations.at(0);
      if(!fail(op.kind==b.operations.at(0).kind && op.key==b.operations.at(0).key,
               "wide scan replay changed draw"))return 1;
      auto it=std::lower_bound(visible.begin(),visible.end(),op.key);
      bool commit=i%5!=0;
      if(op.kind==OperationKind::RangeRead){
        auto n=std::min<std::size_t>(b.scan_count,visible.end()-it);
        auto end=it+n==visible.end() ? (n ? visible.back() : op.key)+1 : it[n];
        if(!fail(n==(op.value&0xffffffffULL) && op.end_key==end,"wide scan endpoint"))return 1;
        wide+=n>4096;truncated+=n<b.scan_count;
      }else if(commit)visible.insert(it,op.key);
      ranges.complete(0,a,commit);counts.complete(0,b,commit);
    }
    if(!fail(wide && truncated,"missing wide or truncated scans"))return 1;
  }
  // Keep all successful keys, including preload, in an independent set.
  // A repeating Zipf anchor must not imply a repeating physical insert.
  for(double ratio : {.05,.10,.30,.50}) {
    auto c=e;
    c.key_count=100000;c.seed=8;c.range_length=100;c.zipf_theta=1.5;
    c.request_distribution="zipfian";c.transaction_count=10000;
    c.insert_placement=InsertPlacement::HotUnique;
    c.insert_proportion=ratio;c.scan_proportion=1-ratio;
    OfficialYcsbEStream stream(c,8,false,true);
    std::set<idx_key_t> keys, anchors;
    for(idx_key_t i=0;i<c.key_count;++i)keys.insert(ycsb_string_order_key(i));
    if(!fail(keys.size()==c.key_count,"preload collision"))return 1;
    std::array<std::vector<std::pair<idx_key_t,idx_key_t>>,8> inserts;
    std::vector<std::thread> workers;
    for(unsigned w=0;w<8;++w)workers.emplace_back([&,w] {
      TransactionTrace tx;
      for(unsigned i=0;i<12500;++i){
        if(!stream.next(w,tx,std::chrono::steady_clock::time_point::max()))std::abort();
        const auto& op=tx.operations.at(0);
        if(op.kind==OperationKind::Insert)inserts[w].emplace_back(tx.insert_anchor,op.key);
        stream.complete(w,tx,true);
      }
    });
    for(auto& w:workers)w.join();
    for(const auto& batch:inserts)for(auto [anchor,key]:batch){
      anchors.insert(anchor);
      if(!fail(key>anchor && key-anchor<=(idx_key_t{1}<<32) && keys.insert(key).second,
               "concurrent hot-unique collision or displacement"))return 1;
    }
    auto n=keys.size()-c.key_count;
    if(!fail(n>anchors.size(),"expected repeated Zipf anchors"))return 1;
    std::cout<<"hot-unique ratio="<<ratio<<" requests=100000 anchors="<<anchors.size()
             <<" unique_inserts="<<n<<std::endl;
  }
  // Range and count scans must consume the same committed draws.
  for(double theta:{0.,0.9,1.,1.5}){
    auto c=e;c.key_count=8192;c.scan_proportion=.75;c.zipf_theta=theta;
    c.insert_placement=InsertPlacement::HotUnique;
    OfficialYcsbEStream ranges(c,8,false,true),counts(c,8,true,true);
    std::array<TransactionTrace,8> a,b;
    auto deadline=std::chrono::steady_clock::time_point::max();
    for(unsigned round=0;round<512;++round){
      for(unsigned w=0;w<8;++w){
        ranges.next(w,a[w],deadline);counts.next(w,b[w],deadline);
        auto& x=a[w].operations.at(0);auto& y=b[w].operations.at(0);
        if(!fail(x.kind==y.kind && x.key==y.key,"range versus count draw"))return 1;
      }
      for(unsigned w:{3u,0u,6u,2u,7u,1u,5u,4u}){
        bool commit=(round+w)%4!=0;
        ranges.complete(w,a[w],commit);counts.complete(w,b[w],commit);
      }
    }
  }
  size_t ranges=0,inserts=0;
  for(const auto& txn:te.transactions()) {
    if(!fail(txn.operations.size()==1,"official YCSB-E has one operation per transaction"))return 1;
    const auto& op=txn.operations.front();
    if(op.kind==OperationKind::RangeRead) {
      ++ranges;
      const auto length=op.value & 0xffffffffULL;
      if(!fail(length>=1 && length<=8 && op.key<op.end_key,"official bounded scan"))return 1;
    } else if(op.kind==OperationKind::Insert) ++inserts;
    else if(!fail(false,"official YCSB-E operation kind"))return 1;
  }
  if(!fail(ranges+inserts==100,"official YCSB-E operation count") ||
     !fail(inserts>0 && inserts<20,"official YCSB-E 95/5 mix") ||
     !fail(std::string(WorkloadTrace::key_distribution(e))=="uniform","official theta-zero uniform") ||
     !fail(te.config().operations_per_transaction==1,"effective transaction operation count"))return 1;
  WorkloadConfig p;p.kind=WorkloadKind::TpccPayment;p.key_count=10;p.transaction_count=4;auto tp=WorkloadTrace::generate(p);if(!fail(tp.transactions().size()==4,"payment txn")||!fail(tp.transactions()[0].operations.size()==3,"payment ops"))return 1;
  WorkloadConfig n=p;n.kind=WorkloadKind::TpccNewOrder;n.tpcc_items_per_order=5;auto tn=WorkloadTrace::generate(n);if(!fail(tn.transactions()[0].operations.size()==13,"new order ops"))return 1;
  for (auto kind : {WorkloadKind::YcsbA, WorkloadKind::YcsbB, WorkloadKind::YcsbE, WorkloadKind::YcsbESkew}) {
    for (size_t requests : {size_t(1),size_t(10),size_t(16)}) {
      WorkloadConfig c;c.kind=kind;c.key_count=16;c.transaction_count=20;
      c.operations_per_transaction=requests;c.range_length=8;c.zipf_theta=.99;
      auto first=WorkloadTrace::generate(c),second=WorkloadTrace::generate(c);
      for(size_t i=0;i<first.transactions().size();++i) {
        const auto& x=first.transactions()[i].operations;const auto& y=second.transactions()[i].operations;
        std::set<idx_key_t> keys;
        const auto expected_operations=kind==WorkloadKind::YcsbE?size_t{1}:requests;
        if(!fail(x.size()==expected_operations,"configured request length"))return 1;
        for(size_t j=0;j<x.size();++j) {
          if(!fail(keys.insert(x[j].key).second,"Deneva transaction-local unique keys") ||
             !fail(x[j].key==y[j].key && x[j].kind==y[j].kind && x[j].end_key==y[j].end_key && x[j].value==y[j].value,"seed reproducibility"))return 1;
        }
      }
    }
  }
  WorkloadConfig invalid;invalid.key_count=1;invalid.operations_per_transaction=10;
  bool rejected=false;try{(void)WorkloadTrace::generate(invalid);}catch(const std::invalid_argument&){rejected=true;}
  if(!fail(rejected,"impossible unique request count rejected"))return 1;
  invalid.ycsb_unique_keys=false;
  if(!fail(WorkloadTrace::generate(invalid).transactions()[0].operations.size()==10,"explicit repeated-key regression mode"))return 1;
  // Compare actual legacy local-loader contents with the direct remote seed.
  for(auto kind:{WorkloadKind::YcsbA,WorkloadKind::YcsbB,WorkloadKind::YcsbE,WorkloadKind::YcsbESkew,WorkloadKind::TpccPayment,WorkloadKind::TpccNewOrder}) {
    for(bool unique:{false,true}) {
      WorkloadConfig c;c.kind=kind;c.key_count=128;c.transaction_count=200;c.operations_per_transaction=10;c.ycsb_unique_keys=unique;
      auto trace=WorkloadTrace::generate(c);BTreeSingle tree;tree.init(16);
      std::unordered_map<idx_key_t,std::uint64_t> values;
      if(!fail(seed_index(tree,trace,values),"legacy loader"))return 1;
      auto direct=make_shared_seed(trace);auto rows=tree.scan_range(KeyRangeEnt::unbounded());
      if(!fail(direct.size()==rows.size(),"direct seed cardinality"))return 1;
      for(size_t i=0;i<rows.size();++i)
        if(!fail(direct[i].first==rows[i].key && direct[i].second==*static_cast<uint64_t*>(rows[i].value),"exact direct seed content"))return 1;
    }
  }

  if(!fail(WorkloadTrace::parse_kind("YCSB-E-SKEW")==WorkloadKind::YcsbESkew &&
           WorkloadTrace::parse_kind("e-skew")==WorkloadKind::YcsbESkew &&
           std::string(WorkloadTrace::name(WorkloadKind::YcsbESkew))=="ycsb-e-skew","skew identity"))return 1;
  for(double theta:{0.,.4,.7,.9,.99}) {
    WorkloadConfig c=e;c.request_distribution="zipfian";c.zipf_theta=theta;c.seed=8;c.transaction_count=1000;
    auto official=WorkloadTrace::generate(c);c.kind=WorkloadKind::YcsbESkew;
    auto skew=WorkloadTrace::generate(c);
    if(!fail(official.transactions()[0].operations.size()==1 &&
             skew.transactions()[0].operations.size()==c.operations_per_transaction,
             "official E and historical skew have separate transaction shapes") ||
       !fail(std::string(WorkloadTrace::key_distribution(c))==
                 (theta>0?"ordered-zipf":"uniform"),
             "explicit skew zipf keeps historical ordered distribution"))return 1;
  }
  // Both scan and insertion anchors become hot; retain the 95/5 mix.
  std::array<size_t,2> hot_scans{},hot_inserts{};
  for(size_t variant=0;variant<2;++variant) {
    WorkloadConfig c=e;c.kind=WorkloadKind::YcsbESkew;c.request_distribution="zipfian";c.key_count=10000;
    c.transaction_count=5000;c.zipf_theta=variant?.99:0;c.seed=8;c.range_length=32;
    auto trace=WorkloadTrace::generate(c);size_t scans=0,ins=0;
    for(const auto& t:trace.transactions())for(const auto& o:t.operations) {
      if(o.kind==OperationKind::RangeRead) {
        ++scans;hot_scans[variant]+=o.key<c.key_count/10;
        if(!fail(o.key<o.end_key && o.end_key==std::min<idx_key_t>(c.key_count,o.key+32),"clipped half-open key-width scan"))return 1;
      } else if(o.kind==OperationKind::Insert) {++ins;hot_inserts[variant]+=o.key<c.key_count/10;}
      else if(!fail(false,"unexpected E-skew operation"))return 1;
    }
    if(!fail(scans+ins==50000 && ins>2000 && ins<3000,"95/5 operation mix"))return 1;
    if(variant==0 && !fail(hot_scans[0]>4000 && hot_scans[0]<5500,"uniform scan anchor control"))return 1;
  }
  if(!fail(hot_scans[1]>hot_scans[0]*3 && hot_inserts[1]>hot_inserts[0]*3,
           "ordered skew concentrates both scan and insert anchors"))return 1;
  for(double theta:{-1.,std::numeric_limits<double>::infinity(),std::numeric_limits<double>::quiet_NaN()}) {
    WorkloadConfig c=e;c.kind=WorkloadKind::YcsbESkew;c.zipf_theta=theta;
    bool bad=false;try{(void)WorkloadTrace::generate(c);}catch(const std::invalid_argument&){bad=true;}
    if(!fail(bad,"invalid theta rejected by trace API"))return 1;
  }
  for(size_t width:{size_t(0),std::numeric_limits<size_t>::max()}) {
    WorkloadConfig c=e;c.kind=WorkloadKind::YcsbESkew;c.range_length=width;
    bool bad=false;try{(void)WorkloadTrace::generate(c);}catch(const std::invalid_argument&){bad=true;}
    if(!fail(bad,"invalid scan width rejected by trace API"))return 1;
  }

  // Official hotspot model: uniform within low-key hot set / remaining cold set.
  for(double fraction:{.1,.2})for(double probability:{.2,.8,.9}) {
    WorkloadConfig c=e;c.kind=WorkloadKind::YcsbESkew;c.key_count=10000;
    c.transaction_count=5000;c.hotspot_data_fraction=fraction;c.hotspot_opn_fraction=probability;
    c.seed=8;c.request_distribution="hotspot";
    auto trace=WorkloadTrace::generate(c);size_t scans=0,ins=0,hot_scans=0,hot_ins=0;
    const idx_key_t hot=static_cast<idx_key_t>(c.key_count*fraction);
    for(const auto& t:trace.transactions())for(const auto& o:t.operations) {
      if(!fail(o.key<c.key_count,"hotspot anchor in domain"))return 1;
      if(o.kind==OperationKind::RangeRead) {++scans;hot_scans+=o.key<hot;}
      else if(o.kind==OperationKind::Insert) {++ins;hot_ins+=o.key<hot;}
      else if(!fail(false,"hotspot retains E operation mix"))return 1;
    }
    if(!fail(std::abs(double(hot_scans)/scans-probability)<.02 &&
             std::abs(double(hot_ins)/ins-probability)<.05,"scan/insert hotspot probability"))return 1;
  }
  WorkloadConfig default_skew=e;default_skew.kind=WorkloadKind::YcsbESkew;
  if(!fail(std::string(WorkloadTrace::key_distribution(default_skew))=="hotspot" &&
           default_skew.hotspot_data_fraction==.2 && default_skew.hotspot_opn_fraction==.8,
           "E-skew auto defaults to official 80/20 hotspot"))return 1;
  for(double probability:{0.,1.}) {
    WorkloadConfig c=default_skew;c.key_count=100;c.operations_per_transaction=10;
    c.hotspot_data_fraction=probability;
    c.hotspot_opn_fraction=probability;
    if(!fail(!WorkloadTrace::generate(c).transactions().empty(),"valid all-hot/all-cold empty other set"))return 1;
  }
  for(int scenario=0;scenario<7;++scenario) {
    WorkloadConfig c=default_skew;
    if(scenario==0)c.hotspot_data_fraction=-.1;
    if(scenario==1)c.hotspot_opn_fraction=1.1;
    if(scenario==2)c.hotspot_data_fraction=std::numeric_limits<double>::quiet_NaN();
    if(scenario==3)c.hotspot_data_fraction=0; // positive hot probability selects empty set
    if(scenario==4)c.hotspot_data_fraction=1; // positive cold probability selects empty set
    if(scenario==5){c.hotspot_opn_fraction=1;c.hotspot_data_fraction=.001;c.key_count=1000;}
    if(scenario==6)c.request_distribution="not-a-distribution";
    bool bad=false;try{(void)WorkloadTrace::generate(c);}catch(const std::invalid_argument&){bad=true;}
    if(!fail(bad,"invalid hotspot geometry rejected"))return 1;
  }
  std::cout<<"workload trace: OK\n";
}
