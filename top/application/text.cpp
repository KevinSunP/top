#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <fcntl.h>
#include <omp.h>
#include <numeric>
#include <parallel/algorithm>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
namespace fs = std::filesystem;
using View = std::string_view;
constexpr int workers = 8;

struct Mapped {
    int fd;
    size_t size;
    char* data;
    explicit Mapped(const fs::path& path, bool writable=false) {
        fd = open(path.c_str(), writable ? O_RDWR : O_RDONLY);
        if(fd < 0) throw std::runtime_error("open " + path.string());
        struct stat st;
        if(fstat(fd,&st)) throw std::runtime_error("stat");
        size=st.st_size;
        data = size ? static_cast<char*>(mmap(nullptr,size,PROT_READ|(writable?PROT_WRITE:0),MAP_SHARED,fd,0)) : nullptr;
        if(data==MAP_FAILED) throw std::runtime_error("mmap " + path.string());
        if(size) madvise(data,size,MADV_SEQUENTIAL);
    }
    ~Mapped() { if(size) munmap(data,size); close(fd); }
};
static std::ofstream output(const fs::path& path) {
    std::ofstream out(path,std::ios::binary);
    out.exceptions(std::ios::badbit|std::ios::failbit);
    return out;
}
static size_t boundary(const Mapped& m, int part) {
    size_t n=m.size*part/workers;
    if(n && n<m.size) while(n<m.size && m.data[n-1]!='\n') ++n;
    return n;
}
template<class F> static void lines(const fs::path& input, bool header, F visit) {
    Mapped m(input);
    if (!m.size) return;
    #pragma omp parallel for num_threads(workers)
    for(int p=0;p<workers;++p) {
        const char* s=m.data+boundary(m,p);
        const char* limit=m.data+boundary(m,p+1);
        if (s == limit) continue;
        if (header && s == m.data) {
            const char* newline = static_cast<const char*>(memchr(s, '\n', limit - s));
            s = newline ? newline + 1 : limit;
        }
        while(s<limit) {
            const char* e=static_cast<const char*>(memchr(s,'\n',limit-s));
            if(!e) e=limit;
            visit(p,View(s,e-s));
            s=e+(e<limit);
        }
    }
}
static int number(View v) {
    int value=0;
    auto read=std::from_chars(v.data(),v.data()+v.size(),value);
    if(read.ec!=std::errc()) throw std::runtime_error("invalid integer");
    return value;
}
static View field(View& row, char delimiter) {
    auto pos=row.find(delimiter);
    auto v=row.substr(0,pos);
    row.remove_prefix(pos==View::npos ? row.size() : pos+1);
    return v;
}
static void encode_rows(const std::string& w, const fs::path& src, const fs::path& work) {
    std::array<std::vector<int>,workers> rows;
    const bool q13=w=="tpch_q13", q18=w=="tpch_q18";
    const bool h2o=!q13 && !q18;
    fs::path path = h2o ? src : src/(q13?"orders.tbl":"lineitem.tbl");
    lines(path,h2o,[&](int p,View row) {
        int key,value=1;
        if(h2o) {
            int k=number(field(row,',').substr(2))-1;
            int j=number(field(row,',').substr(2))-1;
            for(int i=0;i<4;++i) field(row,',');
            key=(w=="h2o_q2")?k*100+j:k;
            value=number(field(row,','));
        } else if(q13) {
            field(row,'|');
            key=number(field(row,'|'));
            for(int i=0;i<6;++i) field(row,'|');
            auto pos=row.find("special");
            if(pos!=View::npos && row.find("requests",pos+7)!=View::npos) return;
        } else {
            int order=number(field(row,'|'));
            key=(order>>5)*8+(order&7)-1;
            for(int i=0;i<3;++i) field(row,'|');
            value=number(field(row,'|'));
        }
        rows[p].push_back(key);
        if(!q13) rows[p].push_back(value);
    });
    auto out=output(work/"input.bin");
    if(q13) {
        std::array<size_t,workers> n{};
        lines(src/"customer.tbl",false,[&](int p,View) { ++n[p]; });
        size_t customers=0;
        for(auto a:n) customers+=a;
        output(work/"customers")<<customers;
        std::vector<int> rank(customers+1,0);
        for(auto& v:rows) for(int k:v) rank.at(k)=1;
        int next=0;
        for(int& k:rank) if(k) k=next++;
        std::array<int,65536> buf;
        for(auto& v:rows) {
            size_t used=0;
            for(int k:v) {
                buf[used++]=rank[k]; buf[used++]=1;
                if(used==buf.size()) { out.write(reinterpret_cast<char*>(buf.data()),used*4); used=0; }
            }
            if(used) out.write(reinterpret_cast<char*>(buf.data()),used*4);
        }
    } else for(auto& v:rows) out.write(reinterpret_cast<char*>(v.data()),v.size()*4);
}
static bool space(unsigned char c) { return c==32 || (c>=9 && c<=13); }
struct Vocabulary {
    std::deque<std::vector<char>> buffers;
    size_t used=0;
    std::vector<View> words;
    std::vector<uint32_t> slots;
    std::vector<int> ids;
    Vocabulary():slots(1<<20,0) {}
    void grow() {
        std::vector<uint32_t> next(slots.size()*2,0);
        for(size_t i=0;i<words.size();++i) {
            auto j=std::hash<View>{}(words[i]) & (next.size()-1);
            while(next[j]) j=(j+1)&(next.size()-1);
            next[j]=i+1;
        }
        slots.swap(next);
    }
    int intern(View word) {
        auto position=std::hash<View>{}(word)&(slots.size()-1);
        while(slots[position]) {
            auto id=slots[position]-1;
            if(words[id]==word) return id;
            position=(position+1)&(slots.size()-1);
        }
        if(buffers.empty() || buffers.back().size()-used<word.size()) {
            buffers.emplace_back(std::max<size_t>(1<<22,word.size())); used=0;
        }
        auto address=buffers.back().data()+used;
        memcpy(address,word.data(),word.size()); used+=word.size();
        auto id=words.size();
        words.emplace_back(address,word.size()); slots[position]=id+1;
        if(words.size()*10>slots.size()*7) grow();
        return id;
    }
};
static void wordcount(const fs::path& source,const fs::path& work) {
    Mapped m(source);
    std::array<size_t,33> offsets{};
    std::array<size_t,32> sizes{};
    const size_t block=(m.size+31)/32;
    for(int p=0;p<32;++p) {
        auto end=p==31?m.size:std::min(m.size,offsets[p]+block);
        while(end<m.size && end && !space(m.data[end-1])) ++end;
        offsets[p+1]=end;
    }
    std::array<Vocabulary,workers> vocabs;
    #pragma omp parallel for num_threads(workers)
    for(int g=0;g<workers;++g) {
        auto& v=vocabs[g];
        v.ids.reserve((offsets[(g+1)*4]-offsets[g*4])/5);
        for(int p=g*4;p<(g+1)*4;++p) {
            const size_t begin=v.ids.size(),end=offsets[p+1];
            size_t i=offsets[p];
            while(i<end) {
                while(i<end && space(m.data[i])) ++i;
                size_t j=i;
                while(i<end && !space(m.data[i])) ++i;
                if(i>j) v.ids.push_back(v.intern(View(m.data+j,i-j)));
            }
            sizes[p]=v.ids.size()-begin;
        }
        std::vector<uint32_t>().swap(v.slots);
    }
    struct Entry { View word; int group,id; };
    size_t entries=0;
    for(auto& v:vocabs) entries+=v.words.size();
    std::vector<Entry> words;
    words.reserve(entries);
    std::array<std::vector<int>,workers> ranks;
    for(int g=0;g<workers;++g) {
        auto& v=vocabs[g];
        ranks[g].resize(v.words.size());
        for(size_t i=0;i<v.words.size();++i) words.push_back({v.words[i],g,int(i)});
        std::vector<View>().swap(v.words);
    }
    __gnu_parallel::sort(words.begin(),words.end(),[](const Entry& a,const Entry& b){return a.word<b.word;});
    auto dict=output(work/"dictionary.txt");
    View previous{}; int rank=-1;
    for(const auto& e:words) {
        if(e.word!=previous) { ++rank; dict<<e.word<<'\n'; previous=e.word; }
        ranks[e.group][e.id]=rank;
    }
    dict.close();
    std::vector<Entry>().swap(words);
    std::array<size_t,workers+1> starts{};
    for(int g=0;g<workers;++g) { starts[g+1]=starts[g]+vocabs[g].ids.size(); vocabs[g].buffers.clear(); }
    auto lengths=output(work/"sizes");
    for(auto n:sizes) lengths<<n<<"\n";
    auto path=work/"input.bin";
    output(path).close(); fs::resize_file(path,starts.back()*4);
    Mapped result(path,true);
    auto dst=reinterpret_cast<int*>(result.data);
    #pragma omp parallel for num_threads(workers)
    for(int g=0;g<workers;++g) {
        const auto& ids=vocabs[g].ids;
        for(size_t i=0;i<ids.size();++i) dst[starts[g]+i]=ranks[g][ids[i]];
    }
}
static void decoded_words(const fs::path& work) {
    Mapped counts(work/"counts.bin"), dict(work/"dictionary.txt");
    const int* values=reinterpret_cast<const int*>(counts.data);
    auto out=output(work/"answer");
    size_t start=0;
    for(size_t i=0;i<counts.size/4;++i) {
        auto end=static_cast<const char*>(memchr(dict.data+start,'\n',dict.size-start));
        if(!end) throw std::runtime_error("short dictionary");
        out.write(dict.data+start,end-(dict.data+start));
        char digits[16]; auto n=std::to_chars(digits,digits+16,values[i]);
        out.put('\t'); out.write(digits,n.ptr-digits); out.put('\n');
        start=end-dict.data+1;
    }
    if(start!=dict.size) throw std::runtime_error("long dictionary");
}
static void q18_finish(const fs::path& src,const fs::path& work) {
    Mapped selection(work/"selected.bin");
    auto pairs=reinterpret_cast<const int*>(selection.data);
    std::unordered_map<int,int> wanted;
    for(size_t i=0;i<selection.size/4;i+=2) {
        int ordinal=pairs[i]+1; wanted.emplace((ordinal/8)*32+ordinal%8,pairs[i+1]);
    }
    struct Order {int id, customer, cents, quantity; std::string price,date;};
    std::array<std::vector<Order>,workers> hits;
    lines(src/"orders.tbl",false,[&](int p,View row) {
        int id=number(field(row,'|'));
        auto it=wanted.find(id);
        if(it==wanted.end()) return;
        int customer=number(field(row,'|')); field(row,'|');
        auto price=field(row,'|'), date=field(row,'|');
        auto dot=price.find('.');
        int cents=number(price.substr(0,dot))*100+number(price.substr(dot+1));
        hits[p].push_back({id,customer,cents,it->second,std::string(price),std::string(date)});
    });
    std::vector<Order> orders;
    for(auto& h:hits) orders.insert(orders.end(),h.begin(),h.end());
    std::sort(orders.begin(),orders.end(),[](const Order& a,const Order& b){
        if(a.cents!=b.cents) return a.cents>b.cents;
        if(a.date!=b.date) return a.date<b.date;
        return a.id<b.id;
    });
    if(orders.size()>100) orders.resize(100);
    std::unordered_map<int,int> which;
    for(auto& o:orders) which[o.customer]=1;
    std::array<std::unordered_map<int,std::string>,workers> names;
    lines(src/"customer.tbl",false,[&](int p,View row) {
        int id=number(field(row,'|'));
        if(which.count(id)) names[p][id]=std::string(field(row,'|'));
    });
    auto out=output(work/"answer");
    for(auto& o:orders) {
        std::string name;
        for(auto& map:names) if(map.count(o.customer)) name=map.at(o.customer);
        if(name.empty()) throw std::runtime_error("missing customer");
        out<<"[\""<<name<<"\","<<o.customer<<","<<o.id<<",\""<<o.price<<"\",\""<<o.date<<"\",\""<<o.quantity<<".00\"]\n";
    }
}
int main(int argc,char** argv) {
    if(argc!=5) return 2;
    std::string phase=argv[1], w=argv[2];
    fs::path source=argv[3], work=argv[4];
    if(phase=="pre" && w=="wordcount") wordcount(source,work);
    else if(phase=="pre") encode_rows(w,source,work);
    else if(w=="wordcount") decoded_words(work);
    else if(w=="tpch_q18") q18_finish(source,work);
    else return 2;
}
