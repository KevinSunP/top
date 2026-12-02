#include <algorithm>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <numeric>
#include <stdexcept>
#include <string_view>
#include <vector>
#include <parallel/algorithm>

namespace fs=std::filesystem;
using View=std::string_view;

template<class K> struct Intern {
    std::vector<K> keys;
    std::vector<uint32_t> slots;
    Intern():slots(1<<20,0) {}
    size_t locate(K value) const {
        size_t p=std::hash<K>{}(value)&(slots.size()-1);
        while(slots[p] && keys[slots[p]-1]!=value) p=(p+1)&(slots.size()-1);
        return p;
    }
    void grow() {
        slots.assign(slots.size()*2,0);
        for(size_t i=0;i<keys.size();++i) slots[locate(keys[i])]=i+1;
    }
    template<class Store> int insert(K k,Store store) {
        auto p=locate(k);
        if(slots[p]) return slots[p]-1;
        int id=keys.size(); keys.push_back(store(k)); slots[p]=id+1;
        if(keys.size()*10>slots.size()*7) grow();
        return id;
    }
};

struct Hits {
    fs::path work;
    std::deque<std::vector<char>> strings;
    size_t used=0;
    Intern<View> urls;
    Intern<int64_t> users;
    std::vector<int32_t> ids;
    std::vector<int32_t> first;
    explicit Hits(const char* path):work(path) {}
    View keep(View value) {
        if(strings.empty() || strings.back().size()-used<value.size()) {
            strings.emplace_back(std::max<size_t>(1<<22,value.size())); used=0;
        }
        char* ptr=strings.back().data()+used; memcpy(ptr,value.data(),value.size());
        used+=value.size(); first.push_back(ids.size());
        return View(ptr,value.size());
    }
    template<class V> void write(const char* name,const std::vector<V>& v) {
        std::ofstream out(work/name,std::ios::binary);
        out.exceptions(std::ios::failbit|std::ios::badbit);
        out.write(reinterpret_cast<const char*>(v.data()),v.size()*sizeof(V));
    }
};
extern "C" {
void* hits_open(const char* path) { return new Hits(path); }
void hits_urls(void* state,const int32_t* offset,const char* bytes,size_t size) {
    auto& h=*static_cast<Hits*>(state);
    for(size_t i=0;i<size;++i) {
        View word(bytes+offset[i],offset[i+1]-offset[i]);
        h.ids.push_back(h.urls.insert(word,[&h](View s) {return h.keep(s);}));
    }
}
void hits_users(void* state,const int64_t* numbers,size_t size) {
    auto& h=*static_cast<Hits*>(state);
    for(size_t i=0;i<size;++i) h.ids.push_back(h.users.insert(numbers[i],[](int64_t n){return n;}));
}
void hits_finish(void* state,int url,int save_users,int unsigned_users) {
    auto& h=*static_cast<Hits*>(state);
    const size_t n=url?h.urls.keys.size():h.users.keys.size();
    std::vector<uint32_t>().swap(h.urls.slots); std::vector<uint32_t>().swap(h.users.slots);
    std::vector<int32_t> order(n), id(n);
    std::iota(order.begin(),order.end(),0);
    if(url) __gnu_parallel::sort(order.begin(),order.end(),[&](int a,int b){return h.urls.keys[a]<h.urls.keys[b];});
    else if(unsigned_users) __gnu_parallel::sort(order.begin(),order.end(),[&](int a,int b){return uint64_t(h.users.keys[a])<uint64_t(h.users.keys[b]);});
    else __gnu_parallel::sort(order.begin(),order.end(),[&](int a,int b){return h.users.keys[a]<h.users.keys[b];});
    for(size_t i=0;i<n;++i) id[order[i]]=i;
    if(url) {
        std::vector<int32_t> first(n);
        for(size_t i=0;i<n;++i) first[id[i]]=h.first[i];
        h.write("dictionary.rows",first);
    } else if(save_users) {
        std::vector<int64_t> dict(n);
        for(size_t i=0;i<n;++i) dict[i]=h.users.keys[order[i]];
        h.write("dictionary.i64",dict);
    }
    #pragma omp parallel for num_threads(8)
    for(size_t i=0;i<h.ids.size();++i) h.ids[i]=id[h.ids[i]];
    h.write("input.bin",h.ids);
}
void hits_close(void* state) { delete static_cast<Hits*>(state); }
}
