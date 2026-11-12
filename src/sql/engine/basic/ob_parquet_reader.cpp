// Copyright (c) 2025 OceanBase. Apache-2.0.
#include "sql/engine/basic/ob_parquet_reader.h"
#include "sql/engine/basic/ob_file_scan_utils.h"
#include "lib/worker.h"
#include "lib/charset/ob_charset.h"
#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <set>
#include <ctime>
#include <charconv>

namespace oceanbase { namespace sql {
namespace parquet_internal {
using namespace oceanbase::common;
constexpr size_t max_bytes = 16U << 20;
constexpr size_t max_memory = 64U << 20;
constexpr size_t max_nodes = 100000;
constexpr int64_t max_values = 1U << 20;

uint64_t little(const char *p, size_t n) {
  uint64_t v = 0;
  for (size_t i = 0; i < n; ++i) { v |= uint64_t(static_cast<unsigned char>(p[i])) << (8 * i); }
  return v;
}
bool varint(const std::string &s, size_t &p, uint64_t &v) {
  v = 0;
  for (unsigned shift = 0; shift < 64 && p < s.size(); shift += 7) {
    const auto b = static_cast<unsigned char>(s[p++]);
    if (shift == 63 && b > 1) { return false; }
    v |= uint64_t(b & 127) << shift;
    if ((b & 128) == 0) { return true; }
  }
  return false;
}
int64_t zigzag(uint64_t v) { return static_cast<int64_t>((v >> 1) ^ (0 - (v & 1))); }
struct Node {
  int id = 0, type = 0;
  int64_t number = 0;
  std::string text;
  std::vector<Node> children;
  const Node *field(int key) const {
    for (const auto &n : children) { if (n.id == key) { return &n; } }
    return nullptr;
  }
  bool integer(int key, int64_t &v) const {
    const auto *n = field(key);
    if (!n || n->type < 3 || n->type > 6) { return false; }
    v = n->number; return true;
  }
  int64_t value(int key, int64_t fallback = -1) const { int64_t v; return integer(key, v) ? v : fallback; }
};
// Compact Thrift with limits applied before allocation, including unknown fields.
class Compact {
public:
  explicit Compact(const std::string &s) : s_(s) {}
  bool parse(Node &n) { n.type = 12; return structure(n, 0); }
  size_t position() const { return p_; }
private:
  bool structure(Node &n, int depth) {
    if (depth > 32) { return false; }
    int previous = 0;
    std::set<int> ids;
    while (p_ < s_.size()) {
      const unsigned b = static_cast<unsigned char>(s_[p_++]);
      if (b == 0) { return true; }
      Node item; item.type = b & 15;
      if (b >> 4) { item.id = previous + (b >> 4); }
      else { uint64_t v; if (!varint(s_,p_,v)) { return false; } item.id = zigzag(v); }
      if (item.id <= 0 || item.id > 32767 || !ids.insert(item.id).second) { return false; }
      previous = item.id;
      if (!read(item,depth + 1,false)) { return false; }
      n.children.push_back(std::move(item));
    }
    return false;
  }
  bool read(Node &n, int depth, bool collection) {
    if (++nodes_ > max_nodes || depth > 32) { return false; }
    if (n.type == 1 || n.type == 2) {
      if (collection) { if (p_ == s_.size()) { return false; } n.type = static_cast<unsigned char>(s_[p_++]); }
      if (n.type != 1 && n.type != 2) { return false; }
      n.number = n.type == 1; return true;
    }
    if (n.type == 3) { if (p_ == s_.size()) { return false; } n.number = static_cast<int8_t>(s_[p_++]); return true; }
    if (n.type >= 4 && n.type <= 6) {
      uint64_t v; if (!varint(s_,p_,v)) { return false; } n.number = zigzag(v);
      return (n.type == 6 || (n.type == 5 && n.number >= INT32_MIN && n.number <= INT32_MAX)
          || (n.type == 4 && n.number >= INT16_MIN && n.number <= INT16_MAX));
    }
    if (n.type == 7) { if (s_.size()-p_ < 8) { return false; } p_ += 8; return true; }
    if (n.type == 8) {
      uint64_t size; if (!varint(s_,p_,size) || size > s_.size()-p_) { return false; }
      n.text.assign(s_,p_,size); p_ += size; return true;
    }
    if (n.type == 12) { return structure(n,depth); }
    if (n.type == 9 || n.type == 10 || n.type == 11) {
      uint64_t count; unsigned a, b = 0;
      if (n.type == 11) {
        if (!varint(s_,p_,count)) { return false; }
        if (count == 0) { return true; }
        if (p_ == s_.size()) { return false; }
        unsigned types = static_cast<unsigned char>(s_[p_++]); a = types >> 4; b = types & 15;
      } else {
        if (p_ == s_.size()) { return false; }
        const unsigned h = static_cast<unsigned char>(s_[p_++]); a = h & 15; count = h >> 4;
        if (count == 15 && !varint(s_,p_,count)) { return false; }
      }
      if (count > (max_nodes-nodes_) / (b ? 2 : 1)) { return false; }
      for (uint64_t i=0;i<count;++i) {
        Node item; item.type = a;
        if (!read(item,depth+1,true)) { return false; } n.children.push_back(std::move(item));
        if (b) { Node value; value.type=b; if (!read(value,depth+1,true)) { return false; } n.children.push_back(std::move(value)); }
      }
      return true;
    }
    return false;
  }
  const std::string &s_; size_t p_ = 0, nodes_ = 0;
};
const Node *field(const Node &n, int id, int type) {
  const auto *v=n.field(id); return v && v->type==type ? v : nullptr;
}

bool snappy(const std::string &in, size_t expected, std::string &out) {
  size_t p=0; uint64_t size;
  if (!varint(in,p,size) || size != expected || size > max_bytes) { return false; }
  out.clear(); out.reserve(size);
  while (p<in.size()) {
    const unsigned tag=static_cast<unsigned char>(in[p++]);
    size_t len=0,offset=0;
    if ((tag&3)==0) {
      len=tag>>2;
      if (len<60) { ++len; }
      else { const size_t n=len-59; if (in.size()-p<n) { return false; } len=little(in.data()+p,n)+1; p+=n; }
      if (len>size-out.size() || len>in.size()-p) { return false; }
      out.append(in,p,len); p+=len;
    } else {
      if ((tag&3)==1) {
        if (p==in.size()) { return false; }
        len=4+((tag>>2)&7); offset=((tag&224)<<3)|static_cast<unsigned char>(in[p++]);
      } else {
        const size_t n=(tag&3)==2 ? 2 : 4;
        if (in.size()-p<n) { return false; }
        len=1+(tag>>2); offset=little(in.data()+p,n); p+=n;
      }
      if (offset==0 || offset>out.size() || len>size-out.size()) { return false; }
      for (size_t i=0;i<len;++i) { out.push_back(out[out.size()-offset]); }
    }
  }
  return out.size()==size;
}
uint32_t checksum(const std::string &s) {
  static const std::array<uint32_t,256> table=[] {
    std::array<uint32_t,256> t{};
    for (uint32_t i=0;i<256;++i) { uint32_t v=i; for (int j=0;j<8;++j) { v=(v>>1)^(0xedb88320U & (0-(v&1))); } t[i]=v; }
    return t;
  }();
  uint32_t crc=~0U;
  for (unsigned char c:s) { crc=table[(crc^c)&255]^(crc>>8); }
  return ~crc;
}

// Only the final packed run may contain up to seven padding values.
struct Hybrid {
  const std::string *bytes=nullptr;
  size_t pos=0,end=0,bit=0,remaining=0;
  unsigned width=0; uint64_t repeated=0; bool packed=false;
  void init(const std::string &s,size_t begin,size_t size,unsigned bits) {
    bytes=&s; pos=begin; end=begin+size; bit=0; remaining=0; width=bits; packed=false;
  }
  bool get(uint64_t &v) {
    if (width>32 || !bytes || end>bytes->size()) { return false; }
    if (remaining==0) {
      uint64_t header=0; size_t p=pos;
      for (unsigned shift=0;;shift+=7) {
        if (shift>=64 || p>=end) { return false; }
        unsigned b=static_cast<unsigned char>((*bytes)[p++]);
        if (shift==63 && b>1) { return false; }
        header|=uint64_t(b&127)<<shift;
        if (!(b&128)) { break; }
      }
      pos=p; packed=header&1;
      if (header==0 || (packed && header>>1 > max_values/8)) { return false; }
      remaining=packed ? (header>>1)*8 : header>>1;
      if (remaining>max_values+7 || remaining==0) { return false; }
      if (packed) {
        if (remaining*width/8>end-pos) { return false; }
        bit=pos*8; pos+=remaining*width/8;
      } else {
        size_t n=(width+7)/8;
        if (n>end-pos) { return false; }
        repeated=little(bytes->data()+pos,n); pos+=n;
        if (width<32 && repeated>=(uint64_t(1)<<width)) { return false; }
      }
    }
    v=repeated;
    if (packed) {
      v=0;
      for (unsigned i=0;i<width;++i,++bit) { v|=uint64_t((static_cast<unsigned char>((*bytes)[bit/8])>>(bit%8))&1)<<i; }
    }
    --remaining; return true;
  }
  bool finished() const { return pos==end && (remaining==0 || (packed && remaining<=7)); }
};
struct Column {
  FileColumn sql;
  int physical=-1, length=0, converted=-1, logical=-1, unit=-1, int_bits=0, scale=0, precision=0;
  bool unsigned_integer=false, optional=false;
};
struct Chunk { int codec=-1; int64_t start=0,end=0,data=0,rows=0; };
struct Group { int64_t rows=0; std::vector<Chunk> chunks; };
struct Stream {
  int64_t offset=0,rows=0,page_rows=0,page_read=0,non_null=0,expected_nulls=-1;
  int encoding=-1;
  std::string page;
  size_t value_pos=0,boolean_bit=0;
  Hybrid levels,ids;
  std::vector<FileCell> dictionary;
  bool dictionary_seen=false;
  size_t dictionary_memory=0;
  size_t memory() const { return page.capacity()+dictionary_memory; }
};
} // namespace parquet_internal

struct ParquetReader::State {
  using Column=parquet_internal::Column;
  using Chunk=parquet_internal::Chunk;
  using Group=parquet_internal::Group;
  using Stream=parquet_internal::Stream;
  FILE *file=nullptr;
  int64_t size=0,footer_start=0,total_rows=0,row=0,group_row=0;
  size_t group=0;
  std::string error;
  std::vector<Column> columns;
  std::vector<FileColumn> schema;
  std::vector<Group> groups;
  std::vector<int64_t> projection;
  std::vector<Stream> streams;
  int fail(const char *text,int code=OB_INVALID_DATA) { error="Parquet: "+std::string(text); return code; }
  int read(int64_t pos,size_t count,std::string &out) {
    if (count>parquet_internal::max_bytes || pos<4 || pos>size || count>static_cast<uint64_t>(size-pos)) { return fail("read offset/size outside file"); }
    out.resize(count);
    if (::fseeko(file,pos,SEEK_SET)!=0 || ::fread(out.data(),1,count,file)!=count) { return fail("truncated file or I/O error",OB_IO_ERROR); }
    return THIS_WORKER.check_status();
  }
  int metadata();
  int column(const parquet_internal::Node &n,Column &c);
  int page(size_t index);
  int value(const Column &c,const std::string &bytes,size_t &pos,size_t &bit,FileCell &cell);
  int next_cell(size_t index,FileCell &cell);
  int finish_page(size_t index);
  size_t memory() const { size_t sum=0; for (const auto &s:streams) { sum+=s.memory(); } return sum; }
};

int ParquetReader::State::column(const parquet_internal::Node &n,Column &c) {
  using namespace parquet_internal;
  const auto *name=field(n,4,8);
  int64_t valid=0;
  if (name) { ObCharset::well_formed_len(CS_TYPE_UTF8MB4_BIN,name->text.data(),name->text.size(),valid); }
  if (!name || name->text.empty() || name->text.find('\0')!=std::string::npos
      || name->text.size()>max_bytes || valid!=static_cast<int64_t>(name->text.size())) { return fail("invalid column name"); }
  c.sql.name=name->text;
  int64_t physical,rep;
  if (!n.integer(1,physical) || !n.integer(3,rep) || n.field(5) || rep==2) { return fail("nested/repeated schema is unsupported",OB_NOT_SUPPORTED); }
  if (physical<0 || physical>7 || rep<0 || rep>1) { return fail("invalid physical type or repetition"); }
  c.physical=physical; c.sql.nullable=rep==1; c.optional=rep==1;
  c.length=n.value(2,0); c.converted=n.value(6,-1); c.scale=n.value(7,0); c.precision=n.value(8,0);
  if (c.physical==7 && (c.length<=0 || c.length>static_cast<int>(max_bytes))) { return fail("invalid fixed byte length"); }
  const auto *logical=field(n,10,12);
  if (logical) {
    if (logical->children.size()!=1 || logical->children[0].type!=12) { return fail("invalid logical type"); }
    const auto &kind=logical->children[0]; c.logical=kind.id;
    if (c.logical==8) {
      const auto *unit=field(kind,2,12);
      if (!unit || unit->children.size()!=1) { return fail("missing timestamp unit"); }
      c.unit=unit->children[0].id;
      if (c.unit<1 || c.unit>2) { return fail("nanosecond timestamps are unsupported",OB_NOT_SUPPORTED); }
    } else if (c.logical==10) {
      const auto *sign=kind.field(2);
      c.int_bits=kind.value(1,0);
      if (!sign || (sign->type!=1 && sign->type!=2) || (c.int_bits!=8 && c.int_bits!=16 && c.int_bits!=32 && c.int_bits!=64)) { return fail("invalid integer annotation"); }
      c.unsigned_integer=!sign->number;
    } else if (c.logical==5) { c.scale=kind.value(1,-1); c.precision=kind.value(2,0); }
    else if (c.logical!=1 && c.logical!=4 && c.logical!=6 && c.logical!=11 && c.logical!=12) { return fail("unsupported logical type",OB_NOT_SUPPORTED); }
  } else if (c.converted>=11 && c.converted<=18) {
    c.unsigned_integer=c.converted<=14;
    c.int_bits=8<<(c.unsigned_integer ? c.converted-11 : c.converted-15);
  }
  const bool date=c.logical==6 || (c.logical<0 && c.converted==6);
  const bool stamp=c.logical==8 || (c.logical<0 && (c.converted==9 || c.converted==10));
  const bool decimal=c.logical==5 || (c.logical<0 && c.converted==5);
  if (stamp && c.unit<0) { c.unit=c.converted==9 ? 1 : 2; }
  if ((date && c.physical!=1) || (stamp && c.physical!=2)
      || (c.int_bits && ((c.int_bits<=32 && c.physical!=1) || (c.int_bits==64 && c.physical!=2)))
      || ((c.logical==1 || c.logical==4 || c.logical==12 || c.converted==0) && c.physical!=6)) { return fail("logical and physical types disagree"); }
  if (decimal && (c.precision<1 || c.precision>38 || c.scale<0 || c.scale>c.precision
      || (c.physical!=1 && c.physical!=2 && c.physical!=6 && c.physical!=7))) { return fail("unsupported decimal annotation",OB_NOT_SUPPORTED); }
  if (c.logical<0 && c.converted>=0 && c.converted!=0 && c.converted!=4 && c.converted!=5
      && c.converted!=6 && c.converted!=9 && c.converted!=10 && (c.converted<11 || c.converted>19)) { return fail("unsupported converted type",OB_NOT_SUPPORTED); }
  if (c.logical==11) { c.sql.type=FileColumnType::NULL_VALUE; c.sql.nullable=true; }
  else if (date) { c.sql.type=FileColumnType::DATE; }
  else if (stamp || c.physical==3) { c.sql.type=FileColumnType::DATETIME; c.sql.fractional_scale=c.unit==1 ? 3 : 6; }
  else if (decimal || (c.unsigned_integer && c.int_bits==64) || c.physical>=6) { c.sql.type=FileColumnType::VARCHAR; c.sql.max_length=max_bytes; }
  else if (c.physical==0) { c.sql.type=FileColumnType::BOOLEAN; }
  else if (c.physical==1 || c.physical==2) { c.sql.type=FileColumnType::BIGINT; }
  else { c.sql.type=FileColumnType::DOUBLE; }
  return OB_SUCCESS;
}

int ParquetReader::State::metadata() {
  using namespace parquet_internal;
  if (size<12) { return fail("file is shorter than header/footer"); }
  char magic[4];
  if (::fseeko(file,0,SEEK_SET)!=0 || ::fread(magic,1,4,file)!=4 || std::memcmp(magic,"PAR1",4)) { return fail("invalid or encrypted file magic"); }
  std::string tail;
  int ret=read(size-8,8,tail);
  if (ret!=OB_SUCCESS) { return ret; }
  if (tail.compare(4,4,"PAR1")) { return fail("invalid footer magic"); }
  const uint64_t length=little(tail.data(),4);
  if (length>max_bytes) { return fail("footer exceeds 16 MiB",OB_SIZE_OVERFLOW); }
  if (!length || length>static_cast<uint64_t>(size-12)) { return fail("invalid footer length"); }
  footer_start=size-8-length;
  std::string bytes; if ((ret=read(footer_start,length,bytes))!=OB_SUCCESS) { return ret; }
  Node footer; Compact compact(bytes);
  if (!compact.parse(footer) || compact.position()!=bytes.size()) { return fail("invalid Compact Thrift footer"); }
  if (footer.value(1)!=1 && footer.value(1)!=2) { return fail("unsupported file version",OB_NOT_SUPPORTED); }
  if (!footer.integer(3,total_rows) || total_rows<0) { return fail("invalid row count"); }
  if (footer.field(8) || footer.field(9)) { return fail("encrypted footer unsupported",OB_NOT_SUPPORTED); }
  const auto *s=field(footer,2,9),*r=field(footer,4,9);
  if (!s || !r || s->children.empty() || s->children.size()>1025) { return fail("missing/oversized schema or row groups"); }
  const auto &root=s->children[0];
  if (root.type!=12 || root.field(1) || root.value(5)!=static_cast<int64_t>(s->children.size()-1)) { return fail("nested schema unsupported",OB_NOT_SUPPORTED); }
  for (size_t i=1;i<s->children.size();++i) {
    Column c;
    if (s->children[i].type!=12 || (ret=column(s->children[i],c))!=OB_SUCCESS) { return ret==OB_SUCCESS ? fail("invalid schema element") : ret; }
    for (const auto &previous:columns) {
      if (ObCharset::case_insensitive_equal(ObString(previous.sql.name.size(),previous.sql.name.data()),ObString(c.sql.name.size(),c.sql.name.data()))) { return fail("ambiguous SQL column names"); }
    }
    schema.push_back(c.sql); columns.push_back(std::move(c));
  }
  int64_t sum=0;
  for (const auto &rg:r->children) {
    const int status=THIS_WORKER.check_status(); if (status!=OB_SUCCESS) { return status; }
    const auto *chunks=field(rg,1,9); Group g;
    if (rg.type!=12 || !chunks || chunks->children.size()!=columns.size() || !rg.integer(3,g.rows)
        || g.rows<0 || g.rows>total_rows-sum) { return fail("invalid row group/count"); }
    sum+=g.rows;
    for (size_t i=0;i<columns.size();++i) {
      const auto &chunk=chunks->children[i]; const auto *m=field(chunk,3,12);
      if (chunk.type!=12 || !m || chunk.field(1) || chunk.field(8) || chunk.field(9)) { return fail("external/encrypted column chunk unsupported",OB_NOT_SUPPORTED); }
      const auto *path=field(*m,3,9);
      Chunk c; int64_t codec;
      if (m->value(1)!=columns[i].physical || !path || path->children.size()!=1 || path->children[0].type!=8
          || path->children[0].text!=columns[i].sql.name || !m->integer(4,codec)
          || !m->integer(5,c.rows) || c.rows!=g.rows || !m->integer(9,c.data)) { return fail("invalid column chunk metadata"); }
      if (codec<0 || codec>7) { return fail("invalid compression codec"); }
      c.codec=codec; c.start=m->value(11,c.data);
      const int64_t length=m->value(7);
      if (g.rows==0 && c.start==0 && length==0) { c.start=4; }
      if (length<0 || c.start<4 || c.start>footer_start || length>footer_start-c.start
          || (g.rows>0 && (c.data<c.start || c.data>=c.start+length))) { return fail("column chunk outside data region"); }
      c.end=c.start+length; g.chunks.push_back(c);
    }
    groups.push_back(std::move(g));
  }
  return sum==total_rows ? OB_SUCCESS : fail("footer and row group counts differ");
}

int ParquetReader::State::value(const Column &c,const std::string &bytes,size_t &pos,size_t &bit,FileCell &cell) {
  using namespace parquet_internal;
  cell.is_null=false; cell.text.clear();
  if (pos>bytes.size()) { return fail("value offset exceeds page"); }
  const char *p=bytes.data()+pos;
  size_t len=0;
  int64_t integer=0; uint64_t raw=0;
  if (c.physical==0) {
    if (bit/8>=bytes.size()-pos) { return fail("truncated boolean value"); }
    cell.text=((static_cast<unsigned char>(p[bit/8])>>(bit%8))&1) ? "true" : "false"; ++bit; return OB_SUCCESS;
  }
  if (c.physical==6) {
    if (bytes.size()-pos<4) { return fail("truncated byte array length"); }
    len=little(p,4); pos+=4; p+=4;
  } else { static const size_t widths[]={0,4,8,12,4,8,0,0}; len=c.physical==7 ? c.length : widths[c.physical]; }
  if (len>max_bytes || len>bytes.size()-pos) { return fail("truncated or oversized value"); }
  pos+=len;
  const bool decimal=c.logical==5 || (c.logical<0 && c.converted==5);
  if (c.physical==1 || c.physical==2) { raw=little(p,len); integer=c.physical==1 ? static_cast<int32_t>(raw) : static_cast<int64_t>(raw); }
  if (decimal) {
    __int128 v=integer;
    if (c.physical>=6) {
      if (len==0 || len>16) { return fail("decimal exceeds 128 bits",OB_NOT_SUPPORTED); }
      unsigned __int128 bits=0;
      for (size_t i=0;i<len;++i) { bits=(bits<<8)|static_cast<unsigned char>(p[i]); }
      if (len<16 && (static_cast<unsigned char>(p[0])&128)) { bits|=(~static_cast<unsigned __int128>(0))<<(len*8); }
      v=static_cast<__int128>(bits);
    }
    const bool negative=v<0;
    unsigned __int128 abs=negative ? 0-static_cast<unsigned __int128>(v) : v;
    std::string digits;
    do { digits.push_back('0'+abs%10); abs/=10; } while (abs);
    std::reverse(digits.begin(),digits.end());
    if (digits.size()>static_cast<size_t>(c.precision)) { return fail("decimal exceeds declared precision"); }
    if (c.scale) { if (digits.size()<=static_cast<size_t>(c.scale)) { digits.insert(0,c.scale+1-digits.size(),'0'); } digits.insert(digits.size()-c.scale,1,'.'); }
    cell.text=(negative ? "-" : "")+digits; return OB_SUCCESS;
  }
  if (c.sql.type==FileColumnType::DATE || c.sql.type==FileColumnType::DATETIME) {
    int64_t seconds=0,micros=0;
    if (c.physical==3) {
      int64_t nanos=static_cast<int64_t>(little(p,8)),day=little(p+8,4);
      // Legacy Arrow writers can store a negative nanoseconds-of-day for
      // pre-epoch values. Normalize it before interpreting the Julian date.
      if (nanos<=-86400000000000LL || nanos>=86400000000000LL || nanos%1000) { return fail("INT96 requires microsecond precision",OB_NOT_SUPPORTED); }
      if (nanos<0) { nanos+=86400000000000LL; --day; }
      seconds=(day-2440588)*86400+nanos/1000000000; micros=(nanos/1000)%1000000;
    } else if (c.sql.type==FileColumnType::DATE) { seconds=integer*86400; }
    else {
      const int64_t factor=c.unit==1 ? 1000 : 1000000;
      seconds=integer/factor; int64_t remainder=integer%factor;
      if (remainder<0) { --seconds; remainder+=factor; } micros=remainder*(1000000/factor);
    }
    if (seconds < -62135596800LL || seconds>253402300799LL) { return fail("date/timestamp outside SQL range"); }
    const time_t t=seconds; struct tm tm{};
    if (!::gmtime_r(&t,&tm)) { return fail("invalid date/timestamp"); }
    char text[40];
    if (c.sql.type==FileColumnType::DATE) { std::snprintf(text,sizeof(text),"%04d-%02d-%02d",tm.tm_year+1900,tm.tm_mon+1,tm.tm_mday); }
    else { std::snprintf(text,sizeof(text),"%04d-%02d-%02d %02d:%02d:%02d.%06ld",tm.tm_year+1900,tm.tm_mon+1,tm.tm_mday,tm.tm_hour,tm.tm_min,tm.tm_sec,static_cast<long>(micros)); }
    cell.text=text; return OB_SUCCESS;
  }
  if (c.physical==1 || c.physical==2) {
    if (c.unsigned_integer) {
      if (c.physical==1) { raw=static_cast<uint32_t>(raw); }
      if (c.int_bits<64 && raw>=(uint64_t(1)<<c.int_bits)) { return fail("integer exceeds declared bit width"); }
      cell.text=std::to_string(raw);
    } else {
      if (c.int_bits>0 && c.int_bits<64 && (integer<-(int64_t(1)<<(c.int_bits-1))
          || integer>=(int64_t(1)<<(c.int_bits-1)))) { return fail("integer exceeds declared bit width"); }
      cell.text=std::to_string(integer);
    }
  } else if (c.physical==4 || c.physical==5) {
    double v;
    if (c.physical==4) { uint32_t bits=little(p,4); float f; std::memcpy(&f,&bits,4); v=f; }
    else { uint64_t bits=little(p,8); std::memcpy(&v,&bits,8); }
    if (!std::isfinite(v)) { return fail("non-finite floating-point value",OB_NOT_SUPPORTED); }
    char text[64]; const auto result=std::to_chars(text,text+sizeof(text),v,std::chars_format::general,std::numeric_limits<double>::max_digits10);
    if (result.ec!=std::errc()) { return fail("cannot format floating-point value"); }
    cell.text.assign(text,result.ptr);
  } else { cell.text.assign(p,len); }
  return OB_SUCCESS;
}

int ParquetReader::State::finish_page(size_t index) {
  auto &s=streams[index]; const auto &c=columns[projection[index]];
  if (s.page_rows==0) { return OB_SUCCESS; }
  if ((c.optional && !s.levels.finished()) || (s.expected_nulls>=0 && s.page_rows-s.non_null!=s.expected_nulls)) { return fail("definition levels/null count mismatch"); }
  if (s.encoding==2 || s.encoding==8 || s.encoding==3) {
    if (!s.ids.finished()) { return fail("invalid trailing RLE/dictionary indices"); }
  } else {
    const size_t end=s.value_pos+(c.physical==0 ? (s.boolean_bit+7)/8 : 0);
    if (end!=s.page.size()) { return fail("trailing or missing plain values"); }
  }
  s.page_rows=0; s.page_read=0; return OB_SUCCESS;
}

int ParquetReader::State::page(size_t index) {
  using namespace parquet_internal;
  auto &s=streams[index]; const size_t col=projection[index]; const auto &c=columns[col]; const auto &chunk=groups[group].chunks[col];
  if (chunk.codec!=0 && chunk.codec!=1) { return fail("only UNCOMPRESSED and SNAPPY codecs are supported",OB_NOT_SUPPORTED); }
  int ret=finish_page(index); if (ret!=OB_SUCCESS) { return ret; }
  while (s.offset<chunk.end) {
    std::string bytes;
    if ((ret=read(s.offset,std::min<int64_t>(65536,chunk.end-s.offset),bytes))!=OB_SUCCESS) { return ret; }
    Node h; Compact compact(bytes);
    if (!compact.parse(h)) { return fail("invalid/oversized page header"); }
    const int64_t kind=h.value(1),uncompressed=h.value(2),compressed=h.value(3);
    const int64_t body=s.offset+compact.position();
    if (kind<0 || kind>3 || compressed<0 || uncompressed<0 || compressed>static_cast<int64_t>(max_bytes)
        || uncompressed>static_cast<int64_t>(max_bytes)) { return fail("invalid/oversized page",OB_SIZE_OVERFLOW); }
    if (body>chunk.end || compressed>chunk.end-body) { return fail("page exceeds column chunk"); }
    s.offset=body+compressed;
    if ((ret=read(body,compressed,bytes))!=OB_SUCCESS) { return ret; }
    int64_t crc;
    if (h.integer(4,crc) && checksum(bytes)!=static_cast<uint32_t>(crc)) { return fail("page checksum mismatch"); }
    if (kind==1) { continue; }
    const auto *header=field(h,kind==0 ? 5 : kind==2 ? 7 : 8,12);
    if (!header) { return fail("missing page-specific header"); }
    int64_t count=header->value(1);
    if (count<0 || count>max_values) { return fail("page value count exceeds limit",OB_SIZE_OVERFLOW); }
    int64_t level_size=0,rep_size=0;
    bool decompress=chunk.codec!=0;
    if (kind==3) {
      level_size=header->value(5); rep_size=header->value(6);
      const int64_t nulls=header->value(2);
      if (level_size<0 || rep_size!=0 || level_size>compressed || level_size>uncompressed
          || nulls<0 || nulls>count || header->value(3)!=count) { return fail("invalid V2 levels/counts"); }
      const auto *flag=header->field(7);
      if (flag && flag->type!=1 && flag->type!=2) { return fail("invalid V2 compression flag"); }
      decompress=decompress && (!flag || flag->number);
      s.expected_nulls=nulls;
    } else { s.expected_nulls=-1; }
    if (memory()+bytes.capacity()+2*uncompressed+compressed>max_memory) { return fail("projected pages exceed 64 MiB",OB_SIZE_OVERFLOW); }
    s.page.clear();
    if (decompress) {
      std::string raw;
      const std::string encoded=bytes.substr(level_size);
      if (!snappy(encoded,uncompressed-level_size,raw)) { return fail("invalid Snappy page"); }
      s.page.assign(bytes,0,level_size); s.page+=raw;
    } else {
      if (compressed!=uncompressed) { return fail("uncompressed page size mismatch"); }
      s.page=std::move(bytes);
    }
    s.value_pos=0; s.boolean_bit=0;
    if (kind==2) {
      if (s.dictionary_seen || s.rows!=0 || header->value(2)!=0 || count>262144) { return fail("invalid dictionary page"); }
      s.dictionary_memory=count*sizeof(FileCell);
      if (memory()>max_memory) { return fail("dictionary exceeds memory limit",OB_SIZE_OVERFLOW); }
      s.dictionary_seen=true; s.dictionary.reserve(count);
      for (int64_t i=0;i<count;++i) {
        if ((i&1023)==0) { const int status=THIS_WORKER.check_status(); if (status!=OB_SUCCESS) { return status; } }
        FileCell v;
        if ((ret=value(c,s.page,s.value_pos,s.boolean_bit,v))!=OB_SUCCESS) { return ret; }
        s.dictionary_memory+=v.text.capacity();
        if (memory()>max_memory) { return fail("dictionary exceeds memory limit",OB_SIZE_OVERFLOW); }
        s.dictionary.push_back(std::move(v));
      }
      if (s.value_pos+(c.physical==0 ? (s.boolean_bit+7)/8 : 0)!=s.page.size()) { return fail("invalid dictionary size"); }
      continue;
    }
    if (count==0 || count>chunk.rows-s.rows) { return fail("data page count exceeds row group"); }
    s.page_rows=count; s.page_read=0; s.non_null=0;
    s.encoding=header->value(kind==3 ? 4 : 2);
    if (kind==0 && (header->value(3)!=3 || header->value(4)!=3)) { return fail("unsupported level encoding",OB_NOT_SUPPORTED); }
    if (c.optional) {
      if (kind==0) {
        if (s.page.size()<4) { return fail("missing definition levels"); }
        level_size=little(s.page.data(),4); s.value_pos=4;
      }
      if (level_size<0 || static_cast<uint64_t>(level_size)>s.page.size()-s.value_pos) { return fail("definition levels exceed page"); }
      s.levels.init(s.page,s.value_pos,level_size,1); s.value_pos+=level_size;
    } else if (level_size!=0) { return fail("required column contains definition levels"); }
    if (s.encoding==2 || s.encoding==8) {
      if (!s.dictionary_seen || s.value_pos>=s.page.size()) { return fail("missing dictionary/bit width"); }
      const unsigned width=static_cast<unsigned char>(s.page[s.value_pos++]);
      if (width>32) { return fail("invalid dictionary bit width"); }
      s.ids.init(s.page,s.value_pos,s.page.size()-s.value_pos,width);
    } else if (s.encoding==3 && c.physical==0) {
      if (s.page.size()-s.value_pos<4) { return fail("missing boolean RLE size"); }
      const uint64_t length=little(s.page.data()+s.value_pos,4); s.value_pos+=4;
      if (length!=s.page.size()-s.value_pos) { return fail("invalid boolean RLE size"); }
      s.ids.init(s.page,s.value_pos,length,1);
    } else if (s.encoding!=0) { return fail("unsupported data encoding",OB_NOT_SUPPORTED); }
    return OB_SUCCESS;
  }
  return s.rows==chunk.rows ? OB_ITER_END : fail("column chunk ended before its rows");
}

int ParquetReader::State::next_cell(size_t index,FileCell &cell) {
  using namespace parquet_internal;
  auto &s=streams[index]; const auto &c=columns[projection[index]];
  int ret=OB_SUCCESS;
  if (s.page_read==s.page_rows && (ret=page(index))!=OB_SUCCESS) { return ret; }
  uint64_t defined=1;
  if (c.optional && (!s.levels.get(defined) || defined>1)) { return fail("invalid definition level"); }
  cell=FileCell();
  if (defined) {
    ++s.non_null;
    if (c.sql.type==FileColumnType::NULL_VALUE) { return fail("non-null value in NULL logical column"); }
    if (s.encoding==2 || s.encoding==8) {
      uint64_t id;
      if (!s.ids.get(id) || id>=s.dictionary.size()) { return fail("dictionary index out of range"); }
      cell=s.dictionary[id];
    } else if (s.encoding==3) {
      uint64_t v; if (!s.ids.get(v) || v>1) { return fail("invalid boolean RLE"); }
      cell.is_null=false; cell.text=v ? "true" : "false";
    } else if ((ret=value(c,s.page,s.value_pos,s.boolean_bit,cell))!=OB_SUCCESS) { return ret; }
  }
  ++s.page_read; ++s.rows;
  if (s.page_read==s.page_rows) {
    ret=finish_page(index);
    const auto &chunk=groups[group].chunks[projection[index]];
    if (ret==OB_SUCCESS && s.rows==chunk.rows && s.offset<chunk.end) {
      ret=page(index); // Only optional index pages may follow the final data row.
      if (ret==OB_ITER_END) { ret=OB_SUCCESS; }
    }
    return ret;
  }
  return OB_SUCCESS;
}

ParquetReader::ParquetReader() : state_(new State) {}
ParquetReader::~ParquetReader() = default;
const std::vector<FileColumn> &ParquetReader::schema() const { return state_->schema; }
const std::string &ParquetReader::error() const { return state_->error; }
int ParquetReader::open(FILE *file,int64_t size,const std::vector<int64_t> *projection) {
  state_.reset(new State);
  auto &s=*state_; s.file=file; s.size=size;
  int ret=s.metadata();
  if (ret!=OB_SUCCESS) { return ret; }
  if (projection) { s.projection=*projection; }
  else { for (size_t i=0;i<s.columns.size();++i) { s.projection.push_back(i); } }
  std::set<int64_t> unique;
  for (int64_t i:s.projection) {
    if (i<0 || i>=static_cast<int64_t>(s.columns.size()) || !unique.insert(i).second) { return s.fail("invalid column projection",OB_INVALID_ARGUMENT); }
  }
  s.streams.resize(s.projection.size());
  return OB_SUCCESS;
}
int ParquetReader::next(std::vector<FileCell> &cells) {
  auto &s=*state_;
  const int status=THIS_WORKER.check_status(); if (status!=OB_SUCCESS) { return status; }
  if (s.row==s.total_rows) { return OB_ITER_END; }
  while (s.group<s.groups.size() && s.group_row==s.groups[s.group].rows) { ++s.group; s.group_row=0; }
  if (s.group==s.groups.size()) { return s.fail("missing row group"); }
  if (s.group_row==0) {
    s.streams=std::vector<parquet_internal::Stream>(s.projection.size());
    for (size_t i=0;i<s.projection.size();++i) { s.streams[i].offset=s.groups[s.group].chunks[s.projection[i]].start; }
  }
  cells.assign(s.columns.size(),FileCell());
  size_t bytes=0;
  for (size_t i=0;i<s.projection.size();++i) {
    int ret=s.next_cell(i,cells[s.projection[i]]);
    if (ret!=OB_SUCCESS) { return ret; }
    bytes+=cells[s.projection[i]].text.size();
    if (bytes>parquet_internal::max_bytes) { return s.fail("row exceeds 16 MiB",OB_SIZE_OVERFLOW); }
  }
  ++s.row; ++s.group_row; return OB_SUCCESS;
}
} } // namespace oceanbase::sql
