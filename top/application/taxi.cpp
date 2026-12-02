#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>
namespace fs=std::filesystem;
using Code=uint64_t;
constexpr size_t batch=1<<19;
struct Page {
    std::array<uint64_t,64> bits{};
    std::array<uint32_t,64> rank{};
};
static void encode(const fs::path& work) {
    std::unordered_map<Code,Page> pages;
    std::vector<Code> buffer(batch);
    std::ifstream in(work/"codes.bin",std::ios::binary);
    if(!in) throw std::runtime_error("open codes");
    while(in.read(reinterpret_cast<char*>(buffer.data()),batch*8) || in.gcount()) {
        for(size_t i=0;i<size_t(in.gcount())/8;++i) {
            Code k=buffer[i]; pages[k>>12].bits[(k>>6)&63] |= uint64_t(1)<<(k&63);
        }
    }
    std::vector<Code> order;
    order.reserve(pages.size());
    for(auto& x:pages) order.push_back(x.first);
    std::sort(order.begin(),order.end());
    std::ofstream dict(work/"dictionary.u64",std::ios::binary);
    dict.exceptions(std::ios::failbit|std::ios::badbit);
    uint32_t rank=0;
    for(Code p:order) {
        auto& page=pages.at(p);
        for(size_t word=0;word<64;++word) {
            page.rank[word]=rank;
            uint64_t bits=page.bits[word];
            rank+=__builtin_popcountll(bits);
            while(bits) {
                Code k=p*4096+word*64+__builtin_ctzll(bits);
                dict.write(reinterpret_cast<const char*>(&k),8); bits&=bits-1;
            }
        }
    }
    dict.close();
    in.clear(); in.seekg(0);
    std::ofstream out(work/"input.bin",std::ios::binary);
    out.exceptions(std::ios::failbit|std::ios::badbit);
    std::vector<int32_t> pairs(2*batch,1);
    while(in.read(reinterpret_cast<char*>(buffer.data()),batch*8) || in.gcount()) {
        const auto n=size_t(in.gcount())/8;
        #pragma omp parallel for num_threads(8)
        for(size_t i=0;i<n;++i) {
            Code k=buffer[i];
            const Page& p=pages.at(k>>12);
            auto word=(k>>6)&63;
            pairs[2*i]=p.rank[word]+__builtin_popcountll(p.bits[word]&((uint64_t(1)<<(k&63))-1));
        }
        out.write(reinterpret_cast<char*>(pairs.data()),n*8);
    }
    out.close(); in.close();
    fs::remove(work/"codes.bin");
}
static std::string hour(uint32_t code) {
    if(!code) return "null";
    time_t seconds=(static_cast<int64_t>(code)-2147483648LL)*3600;
    std::tm calendar;
    if(!gmtime_r(&seconds,&calendar)) throw std::runtime_error("Calendar hour out of range");
    char s[64];
    std::strftime(s,sizeof s,"\"%Y-%m-%dT%H:%M:%S\"",&calendar);
    return s;
}
static void decode(bool od,const fs::path& work) {
    std::ifstream keys(work/"dictionary.u64",std::ios::binary), counts(work/"counts.bin",std::ios::binary);
    std::ofstream out(work/"answer",std::ios::binary);
    if(!keys || !counts || !out) throw std::runtime_error("open decoded output");
    out.exceptions(std::ios::failbit|std::ios::badbit);
    std::array<std::string,65536> location;
    location[0]="null";
    for(size_t i=1;i<location.size();++i) location[i]=std::to_string(i-1);
    std::unordered_map<uint32_t,std::string> dates;
    std::vector<Code> codes(batch);
    std::vector<int32_t> values(batch);
    std::string rows; rows.reserve(batch*48);
    while(keys.read(reinterpret_cast<char*>(codes.data()),batch*8) || keys.gcount()) {
        const auto n=size_t(keys.gcount())/8;
        if(!counts.read(reinterpret_cast<char*>(values.data()),n*4)) throw std::runtime_error("short counts");
        rows.clear();
        for(size_t i=0;i<n;++i) {
            auto k=codes[i];
            uint32_t h=k;
            auto it=dates.find(h);
            if(it==dates.end()) it=dates.emplace(h,hour(h)).first;
            rows+='['; rows+=location[k>>48]; rows+=',';
            if(od) {rows+=location[(k>>32)&65535]; rows+=',';}
            rows+=it->second; rows+=',';
            char digits[16]; auto d=std::to_chars(digits,digits+16,values[i]);
            rows.append(digits,d.ptr); rows+="]\n";
        }
        out.write(rows.data(),rows.size());
    }
    if(counts.peek()!=EOF) throw std::runtime_error("extra counts");
}
int main(int argc,char** argv) {
    if(argc!=4) return 2;
    if(std::string(argv[1])=="encode") encode(argv[3]);
    else decode(std::string(argv[2])=="tlc_od_hour",argv[3]);
}
