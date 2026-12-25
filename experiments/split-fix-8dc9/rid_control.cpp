#include "concurrency_control/leaf_range_kvl/leaf_range_kvl.h"
#include <thread>
#include <iostream>
#include <cstdlib>
using namespace rrl::leaf;
static void require(bool ok){if(!ok)std::abort();}
int main(){
 for(auto g:{Granularity::Single,Granularity::Double,Granularity::Middle,Granularity::Adaptive}){
  for(bool same:{false,true}){
   Index tree(8,Isolation::Strict2PL,WaitPolicy::NoWait,std::chrono::milliseconds(100),g,8);
   std::vector<std::thread> threads;
   for(unsigned w=0;w<8;++w)threads.emplace_back([&,w]{
    for(unsigned i=w+1;i<=4096;i+=8){
     for(unsigned retry=0;;++retry){
      require(retry<1000000);
      auto t=tree.begin();
      auto rc=tree.insert(*t,{same?42u:i,i,i+9});
      if(rc==Status::Ok){require(tree.commit(*t)==Status::Ok);break;}
      require(rc==Status::Conflict && tree.abort(*t)==Status::Ok);
      std::this_thread::yield();
     }
    }
   });
   for(auto& t:threads)t.join();
   require(tree.validate() && tree.size()==4096);
   auto rows=tree.inspect();
   require(rows.size()==4096);
   for(unsigned i=1;i<=4096;++i) require(rows[i-1]==Entry{same?42u:i,i,i+9});
   auto t=tree.begin();require(tree.insert(*t,{same?42u:1u,1,10})==Status::Duplicate);
   require(tree.abort(*t)==Status::Ok && tree.validate() && tree.size()==4096);
   auto q=tree.begin();std::vector<Entry> out;
   require(tree.scan(*q,42,43,out)==Status::Ok && out.size()==(same?4096u:1u));
   require(tree.commit(*q)==Status::Ok);
   auto m=tree.metrics();
   std::cout<<"mode="<<int(g)<<" same_key="<<same<<" records="<<rows.size()
            <<" scan42="<<out.size()<<" leaf_splits="<<m.splits<<" internal="<<m.internal_splits<<std::endl;
  }
 }
}
