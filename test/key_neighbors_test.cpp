#include "storage/index/btree.h"
#include <map>
#include <random>
#include <iostream>
#include <limits>
#define CHECK(x) do{if(!(x))throw std::runtime_error(#x);}while(0)
using namespace rrl;
template<class Tree> void check_tree() {
    Tree tree;CHECK(tree.init(4)==RCOK);
    std::map<idx_key_t,std::uint64_t> model;
    std::mt19937_64 rng(987);
    auto check=[&](idx_key_t key) {
        IndexKeyNeighbors n;CHECK(tree.key_neighbors(key,n));
        auto at=model.lower_bound(key);
        CHECK(n.present==(at!=model.end() && at->first==key));
        CHECK(n.has_predecessor==(at!=model.begin()));
        if(n.has_predecessor)CHECK(n.predecessor==std::prev(at)->first);
        auto after=at;if(n.present)++after;
        CHECK(n.has_successor==(after!=model.end()));
        if(n.has_successor)CHECK(n.successor==after->first);
    };
    check(0);check(UINT64_MAX);
    for(unsigned step=0;step<600;++step) {
        const auto key=step%31==0?UINT64_MAX:rng()%160;
        if(step%4==0){tree.erase(key);model.erase(key);}
        else {model[key]=step;CHECK(tree.insert(key,&model[key])==RCOK);}
        check(key);check(0);check(UINT64_MAX);check(rng()%161);
        if(!tree.validate())throw std::runtime_error(std::string(typeid(Tree).name())+" invalid at step="+std::to_string(step)+" key="+std::to_string(key));
        std::vector<idx_key_t> keys;CHECK(tree.key_range_into(KeyRangeEnt::half_open(30,90),keys));
        std::vector<idx_key_t> want;
        for(auto p:model)if(p.first>=30 && p.first<90)want.push_back(p.first);
        CHECK(keys==want);
    }
}
static void check_duplicates(){
    for(auto order:{4u,128u}){
        BTreeLatch tree;CHECK(tree.init(order)==RCOK);
        std::map<idx_key_t,uint64_t> keys;
        std::mt19937_64 gen(101);
        for(unsigned i=0;i<2048;++i){
            const idx_key_t k=i%5==0?128:i%31==0?UINT64_MAX:2*(gen()%128);
            CHECK(tree.insert_duplicate(k,&keys[k])==RCOK);
        }
        for(idx_key_t k=0;k<260;++k){
            IndexKeyNeighbors got;CHECK(tree.key_neighbors(k,got));
            auto lo=keys.lower_bound(k),hi=keys.upper_bound(k);
            CHECK(got.present==(lo!=hi));
            CHECK(got.has_predecessor==(lo!=keys.begin()));
            CHECK(got.has_successor==(hi!=keys.end()));
            if(got.has_predecessor)CHECK(got.predecessor==std::prev(lo)->first);
            if(got.has_successor)CHECK(got.successor==hi->first);
        }
        IndexKeyNeighbors last;
        CHECK(tree.key_neighbors(UINT64_MAX,last) && last.present && !last.has_successor);
        CHECK(tree.validate());
    }
}
int main(){try{check_duplicates();check_tree<BTreeSingle>();check_tree<BTreeLatch>();
    std::cout<<"Neighbor metadata: empty, cross-leaf, splits, physical deletion, uint64 bounds OK\n";return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}}
