#define USING_LOG_PREFIX SQL_RESV
#include "sql/ai_column/ai_column.h"
#include "share/schema/ob_column_schema.h"
#include "share/schema/ob_table_schema.h"
#include "share/schema/ob_schema_struct.h"
#include "share/json/ob_json_helper.h"
#include "sql/parser/ob_parser.h"
#include "share/schema/ob_ai_model_mgr.h"
#include "sql/privilege_check/ob_ai_model_priv_util.h"
#include "sql/session/ob_sql_session_info.h"
#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <set>

namespace oceanbase { namespace sql {
using namespace common;
using namespace share::schema;
namespace {
thread_local bool ai_internal = false;
std::string str(const ObString &s) { return std::string(s.ptr() ? s.ptr() : "", s.length()); }
std::string trim(std::string s) {
  auto first=s.find_first_not_of(" \t\r\n");
  return first==std::string::npos ? "" : s.substr(first, s.find_last_not_of(" \t\r\n")-first+1);
}
std::string lower(std::string s) { for (char &c:s) c=std::tolower(static_cast<unsigned char>(c)); return s; }
std::string json_string(const std::string &s) {
  std::string out="\"";
  for (unsigned char c:s) {
    if (c=='"' || c=='\\') { out+='\\'; out+=c; }
    else if (c<32) { char hex[7]; snprintf(hex,sizeof(hex),"\\u%04x", c); out+=hex; }
    else out+=c;
  }
  return out+'"';
}
// Only split the already parsed outer call/options, honoring MySQL quoting.
int split(const std::string &s, std::vector<std::string> &args) {
  int depth=0; char q=0; size_t start=0;
  for (size_t i=0;i<s.size();++i) {
    const char c=s[i];
    if (q) {
      if (c=='\\' && q!='`' && i+1<s.size()) ++i;
      else if(c==q) { if(i+1<s.size() && s[i+1]==q) ++i; else q=0; }
    } else if(c=='\'' || c=='"' || c=='`') q=c;
    else if(c=='(' || c=='[' || c=='{') ++depth;
    else if(c==')' || c==']' || c=='}') --depth;
    else if(c==',' && depth==0) { args.push_back(trim(s.substr(start,i-start))); start=i+1; }
    if(depth<0) return OB_INVALID_ARGUMENT;
  }
  args.push_back(trim(s.substr(start)));
  return q || depth ? OB_INVALID_ARGUMENT : OB_SUCCESS;
}
int parse_expr(const std::string &expr, ObIAllocator &alloc, ParseResult &parsed) {
  ObParser parser(alloc, DEFAULT_MYSQL_MODE);
  std::string sql="SELECT "+expr;
  return parser.parse(ObString(sql.size(),sql.data()),parsed);
}
// Extract only a single literal. SQL expressions must never be persisted for
// execution with the background worker's privileges in model/config positions.
const ParseNode *projection(const ParseNode *n) {
  if(!n) return nullptr;
  if(n->type_==T_PROJECT_STRING) return n->num_child_==1?n->children_[0]:nullptr;
  for(int i=0;i<n->num_child_;++i) { const auto *p=projection(n->children_[i]); if(p) return p; }
  return nullptr;
}
int literal(const std::string &sql, ObIAllocator &alloc, std::string &value, bool nullable=false) {
  ParseResult parsed; int ret=parse_expr(sql,alloc,parsed);
  if(OB_FAIL(ret)) return ret;
  const ParseNode *n=projection(parsed.result_tree_);
  if(nullable && n && n->type_==T_NULL) {value.clear();return OB_SUCCESS;}
  if(!n || n->type_!=T_VARCHAR) return OB_INVALID_ARGUMENT;
  value.assign(n->str_value_?n->str_value_:"",n->str_len_);return OB_SUCCESS;
}
int collect_deps(const ParseNode *n, const ObTableSchema &table, std::set<uint64_t> &deps, int depth=0) {
  int ret=OB_SUCCESS;
  if(!n) return ret;
  if(depth>128) return OB_SIZE_OVERFLOW;
  if(n->type_==T_FUN_SYS && n->num_child_>0 && n->children_[0]) {
    const auto *fn=n->children_[0];
    const auto name=lower(std::string(fn->str_value_?fn->str_value_:"",fn->str_len_));
    if(name=="ai_complete" || name=="ai_embed" || name=="ai_rerank") {
      LOG_USER_ERROR(OB_NOT_SUPPORTED,"nested model calls in AI COLUMN input");return OB_NOT_SUPPORTED;
    }
  }
  if(n->type_==T_COLUMN_REF) {
    const ParseNode *name=n->num_child_==3 ? n->children_[2] : nullptr;
    const ObColumnSchemaV2 *c=name ? table.get_column_schema(ObString(name->str_len_,name->str_value_)) : nullptr;
    if(!c) { ret=OB_ERR_BAD_FIELD_ERROR; }
    else if(c->is_ai_column()) {
      ret=OB_NOT_SUPPORTED;
    } else { deps.insert(c->get_column_id()); }
  } else if(n->type_==T_SELECT && depth>3) {
    ret=OB_NOT_SUPPORTED; LOG_USER_ERROR(OB_NOT_SUPPORTED,"subqueries in AI COLUMN");
  } else {
    for(int i=0;OB_SUCC(ret)&&i<n->num_child_;++i) ret=collect_deps(n->children_[i],table,deps,depth+1);
  }
  return ret;
}
int finish_definition(ObColumnSchemaV2 &column, const ObTableSchema &table,
                      uint64_t &next_id, ObIAllocator &alloc, AiColumnDefinition &def) {
  int ret=def.load(column.get_ai_column_info(),alloc);
  ParseResult parsed;
  std::set<uint64_t> deps;
  if(OB_SUCC(ret)) ret=parse_expr(def.input_sql,alloc,parsed);
  if(OB_SUCC(ret)) ret=collect_deps(parsed.result_tree_,table,deps);
  if(OB_SUCC(ret)) {
    def.dependencies.assign(deps.begin(),deps.end());
    def.state_id=++next_id; def.request_id=++next_id; def.spec_id=++next_id;
    const std::string info=def.dump();
    ret=column.set_ai_column_info(ObString(info.size(),info.data()));
  }
  return ret;
}
int make_hidden(ObColumnSchemaV2 &col, const ObColumnSchemaV2 &parent, uint64_t id,
                const std::string &name, bool state) {
  int ret=OB_SUCCESS;
  col.set_table_id(parent.get_table_id()); col.set_column_id(id);
  col.set_data_type(state ? ObIntType : ObVarcharType);
  col.set_data_length(state ? 8 : 128);
  col.set_charset_type(CHARSET_UTF8MB4); col.set_collation_type(CS_TYPE_UTF8MB4_BIN);
  col.set_is_hidden(true); col.set_nullable(true);
  ObObj value; value.set_null();
  if(OB_FAIL(col.set_column_name(ObString(name.size(),name.data())))) {}
  else if(OB_FAIL(col.set_cur_default_value(value,false))) {}
  else if(OB_FAIL(col.set_orig_default_value(value))) {}
  return ret;
}
}
AiColumnSQL::InternalGuard::InternalGuard():saved_(ai_internal) { ai_internal=true; }
AiColumnSQL::InternalGuard::~InternalGuard() { ai_internal=saved_; }
bool AiColumnSQL::internal() { return ai_internal; }
std::string AiColumnSQL::quote(const std::string &s) {
  // Hex literals are independent of NO_BACKSLASH_ESCAPES and cannot inject SQL.
  static const char hex[]="0123456789abcdef";
  std::string out="CONVERT(X'"; out.reserve(s.size()*2+32);
  for(unsigned char c:s) { out+=hex[c>>4]; out+=hex[c&15]; }
  return out+"' USING utf8mb4)";
}
std::string AiColumnSQL::ident(const std::string &s) {
  std::string out="`"; for(char c:s) { out+=c; if(c=='`') out+=c; } return out+'`';
}
std::string AiColumnSQL::state_name(uint64_t id) { return "__ai_state_"+std::to_string(id); }
std::string AiColumnSQL::request_name(uint64_t id) { return "__ai_request_"+std::to_string(id); }
std::string AiColumnSQL::spec_name(uint64_t id) { return "__ai_spec_"+std::to_string(id); }
std::string AiColumnDefinition::dump() const {
  std::string out="{\"expr\":"+json_string(expr)+",\"model\":"+json_string(model_sql)
    +",\"input\":"+json_string(input_sql)+",\"config\":"+json_string(config_sql)
    +",\"contract\":"+json_string(contract)+",\"result_type\":"+json_string(result_type)
    +",\"embedding\":"+(embedding ? "1":"0")+",\"max_retries\":"+std::to_string(max_retries)
    +",\"state_column_id\":"+std::to_string(state_id)+",\"request_column_id\":"+std::to_string(request_id)
    +",\"result_spec_column_id\":"+std::to_string(spec_id)+",\"dependencies\":[";
  for(size_t i=0;i<dependencies.size();++i) { if(i) out+=','; out+=std::to_string(dependencies[i]); }
  return out+"]}";
}
int AiColumnDefinition::load(const ObString &json, ObIAllocator &alloc) {
  int ret=OB_SUCCESS;
  share::ObJsonReaderHelper reader(alloc); ObJsonNode *root=nullptr;
  if(OB_FAIL(reader.parse(json.ptr(),json.length(),root))) {}
  else if(!root || root->json_type()!=ObJsonNodeType::J_OBJECT) ret=OB_INVALID_DATA;
  else {
    ObJsonObject *o=static_cast<ObJsonObject*>(root);
    auto text=[&](const char *key,std::string &dst) {
      ObJsonNode *n=o->get_value(key);
      if(!n || n->json_type()!=ObJsonNodeType::J_STRING) ret=OB_INVALID_DATA;
      else dst=str(static_cast<ObJsonString*>(n)->get_str());
    };
    auto number=[&](const char *key)->int64_t { ObJsonNode *n=o->get_value(key); if(!n) {ret=OB_INVALID_DATA;return 0;} return n->get_int(); };
    text("expr",expr);text("model",model_sql);text("input",input_sql);text("config",config_sql);
    text("contract",contract);text("result_type",result_type);
    embedding=number("embedding")!=0; max_retries=number("max_retries");
    state_id=number("state_column_id");request_id=number("request_column_id");spec_id=number("result_spec_column_id");
    ObJsonNode *n=o->get_value("dependencies");
    if(!n || n->json_type()!=ObJsonNodeType::J_ARRAY) ret=OB_INVALID_DATA;
    else { dependencies.clear(); auto *a=static_cast<ObJsonArray*>(n); for(uint64_t i=0;i<a->element_count();++i) { ObIJsonBase *e=nullptr; if(OB_FAIL(reader.get_array_element(a,i,e))) break; dependencies.push_back(e->get_int()); } }
  }
  if(OB_FAIL(ret)) LOG_ERROR("AI column definition decoding failed",K(ret),"length",json.length());
  return ret;
}
int AiColumnSQL::resolve_definition(const ParseNode &node, ObColumnSchemaV2 &col,
                                   ObSQLSessionInfo &session, ObSchemaGetterGuard &guard, ObIAllocator &alloc) {
  int ret=OB_SUCCESS;
  if(node.num_child_!=6) return ret;
  if(col.is_generated_column() || col.is_autoincrement() || !col.is_nullable()) {
    ret=OB_NOT_SUPPORTED; LOG_USER_ERROR(OB_NOT_SUPPORTED,"this AI COLUMN declaration"); return ret;
  }
  AiColumnDefinition def;
  const ParseNode *expr=node.children_[4];
  if(!expr || !expr->str_value_ || expr->str_len_>12000) return OB_INVALID_ARGUMENT;
  std::string raw=trim(std::string(expr->str_value_,expr->str_len_));
  auto open=raw.find('('),close=raw.find_last_of(')');
  const std::string name=lower(trim(raw.substr(0,open)));
  if(open==std::string::npos || close!=raw.size()-1 || (name!="ai_complete" && name!="ai_embed")) {
    ret=OB_NOT_SUPPORTED; LOG_USER_ERROR(OB_NOT_SUPPORTED,"AI COLUMN expression other than AI_COMPLETE or AI_EMBED");return ret;
  }
  std::vector<std::string> args;
  if(OB_FAIL(split(raw.substr(open+1,close-open-1),args))) return ret;
  if(args.size()<2 || args.size()>3 || args[0].size()<2 || args[0][0]!='\'') return OB_INVALID_ARGUMENT;
  def.embedding=name=="ai_embed";def.model_sql=args[0];def.input_sql=args[1];def.config_sql=args.size()==3 ? args[2] : "NULL";
  std::string model_name,config;
  if(OB_FAIL(literal(def.model_sql,alloc,model_name))) return ret;
  const ObAiModelSchema *model=nullptr;
  if(OB_FAIL(guard.get_ai_model_schema(ObString(model_name.size(),model_name.data()),model))) return ret;
  if(!model || model->get_type()!=(def.embedding?share::EndpointType::DENSE_EMBEDDING:share::EndpointType::COMPLETION)) return OB_INVALID_ARGUMENT;
  ObSessionPrivInfo priv; bool allowed=false;
  ObAIServiceEndpointPrivUtil privileges(guard);
  if(OB_FAIL(guard.get_session_priv_info(session.get_priv_user_id(),session.get_database_name(),priv))) return ret;
  if(OB_FAIL(privileges.check_access_ai_model_priv(alloc,priv,allowed))) return ret;
  if(!allowed) return OB_ERR_NO_PRIVILEGE;
  def.model_sql=quote(model_name);
  if(!def.embedding) {
    if(OB_FAIL(literal(def.config_sql,alloc,config,true))) return ret;
    if(lower(trim(def.config_sql))!="null") {
      share::ObJsonReaderHelper reader(alloc);ObJsonNode *root=nullptr;
      if(OB_FAIL(reader.parse(config.data(),config.size(),root))) return ret;
      if(!root || root->json_type()!=ObJsonNodeType::J_OBJECT) return OB_INVALID_ARGUMENT;
      def.config_sql=quote(config);
    }
  }
  if(def.embedding) {
    if(!col.is_collection() || col.get_extended_type_info().count()!=1) return OB_INVALID_ARGUMENT;
    def.result_type=str(col.get_extended_type_info().at(0));
    const auto dim_open=def.result_type.find('(');
    const int dim=dim_open==std::string::npos ? 0 : std::atoi(def.result_type.c_str()+dim_open+1);
    if(dim<=0) return OB_INVALID_ARGUMENT;
    if(args.size()==3) { char *end=nullptr;long requested=strtol(args[2].c_str(),&end,10); if(!end || *end) return OB_INVALID_ARGUMENT; if(requested!=dim) { LOG_USER_ERROR(OB_ERR_INVALID_VECTOR_DIM,static_cast<uint32_t>(dim),static_cast<uint32_t>(requested));return OB_ERR_INVALID_VECTOR_DIM; } }
    def.config_sql="NULL";
  } else if(col.is_json()) { def.result_type="JSON";def.contract="Return exactly one valid JSON value. No Markdown or commentary."; }
  else if(ob_is_integer_type(col.get_data_type())) { def.result_type=col.get_meta_type().is_unsigned_integer() ? "UNSIGNED" : "SIGNED";def.contract="Return exactly one base-10 integer. No Markdown or commentary."; }
  else if(col.get_data_type()==ObFloatType || col.get_data_type()==ObUFloatType || col.get_data_type()==ObDoubleType || col.get_data_type()==ObUDoubleType) { def.result_type=(col.get_data_type()==ObFloatType || col.get_data_type()==ObUFloatType)?"FLOAT":"DOUBLE";def.contract="Return exactly one finite decimal number. No Markdown or commentary."; }
  else if(ob_is_numeric_type(col.get_data_type()) || ob_is_decimal_int(col.get_data_type())) { def.result_type="DECIMAL("+std::to_string(std::max<int>(1,col.get_data_precision()))+","+std::to_string(std::max<int>(0,col.get_data_scale()))+")";def.contract="Return exactly one finite decimal number. No Markdown or commentary."; }
  else if(col.is_string_type()) { def.result_type="CHAR";def.contract="Return only the requested text value. No Markdown or commentary."; }
  else if(col.get_data_type()==ObDateTimeType || col.get_data_type()==ObMySQLDateTimeType || col.get_data_type()==ObTimestampType) { def.result_type="DATETIME";def.contract="Return exactly one datetime in YYYY-MM-DD HH:MM:SS format."; }
  else { ret=OB_NOT_SUPPORTED; LOG_USER_ERROR(OB_NOT_SUPPORTED,"this AI COLUMN result type");return ret; }
  if(node.children_[5]) {
    const ParseNode &o=*node.children_[5];
    std::vector<std::string> opts;
    if(OB_FAIL(split(std::string(o.str_value_,o.str_len_),opts))) return ret;
    std::set<std::string> seen;
    for(const auto &opt:opts) {
      auto equal=opt.find('=');
      std::string key=lower(trim(opt.substr(0,equal))),value=trim(opt.substr(equal+1));
      if(equal==std::string::npos || !seen.insert(key).second) return OB_INVALID_ARGUMENT;
      if(key=="sync_mode") { if(lower(value)!="'async'") {ret=OB_NOT_SUPPORTED;LOG_USER_ERROR(OB_NOT_SUPPORTED,"synchronous AI columns");return ret;} }
      else if(key=="max_retries") { char *end=nullptr;def.max_retries=strtol(value.c_str(),&end,10); if(!end || *end || def.max_retries<0 || def.max_retries>32) return OB_INVALID_ARGUMENT; }
      else return OB_INVALID_ARGUMENT;
    }
  }
  // A task stores the row-evaluated input; only the worker constructs messages.
  def.expr=(def.embedding?"AI_EMBED(":"AI_COMPLETE(")+args[0]+", "+def.input_sql;
  if(!def.embedding) def.expr+=", JSON_SET(COALESCE("+def.config_sql+", JSON_OBJECT()), '$.system_prompt', "+"'"+def.contract+"')";
  def.expr+=")";
  const std::string info=def.dump();
  if(info.size()>16384) return OB_SIZE_OVERFLOW;
  return col.set_ai_column_info(ObString(info.size(),info.data()));
}
int AiColumnSQL::prepare_table(ObTableSchema &table, ObIAllocator &alloc) {
  int ret=OB_SUCCESS;
  const int64_t count=table.get_column_count(); uint64_t next=table.get_max_used_column_id();
  for(int64_t i=0;i<count;++i) next=std::max(next,table.get_column_schema_by_idx(i)->get_column_id());
  for(int64_t i=0;OB_SUCC(ret)&&i<count;++i) {
    ObColumnSchemaV2 *c=table.get_column_schema_by_idx(i);
    if(!c->is_ai_column()) continue;
    AiColumnDefinition def;
    if(OB_FAIL(finish_definition(*c,table,next,alloc,def))) break;
    for(int j=0;OB_SUCC(ret)&&j<3;++j) {
      ObColumnSchemaV2 hidden;
      const uint64_t cid=c->get_column_id();
      const uint64_t id=j==0?def.state_id:j==1?def.request_id:def.spec_id;
      const std::string name=j==0?state_name(cid):j==1?request_name(cid):spec_name(cid);
      if(OB_FAIL(make_hidden(hidden,*c,id,name,j==0))) {}
      else if(OB_FAIL(table.add_column(hidden))) {}
    }
  }
  if(OB_SUCC(ret)) table.set_max_used_column_id(next);
  return ret;
}
int AiColumnSQL::prepare_alter(AlterColumnSchema &column, const ObTableSchema &table,
                              AlterTableSchema &alter, ObIAllocator &alloc) {
  if(!column.is_ai_column()) return OB_SUCCESS;
  int ret=OB_SUCCESS;
  uint64_t added=0;
  for(int64_t i=0;i<alter.get_column_count();++i) {
    const auto *c=static_cast<const AlterColumnSchema*>(alter.get_column_schema_by_idx(i));
    if(c->alter_type_==OB_DDL_ADD_COLUMN) ++added;
  }
  uint64_t next=std::max(table.get_max_used_column_id()+added,alter.get_max_used_column_id());
  const auto *old=table.get_column_schema(column.get_column_name_str());
  if(column.alter_type_==OB_DDL_MODIFY_COLUMN && old && old->is_ai_column()) {
    AiColumnDefinition original,updated;
    if(OB_FAIL(original.load(old->get_ai_column_info(),alloc))) return ret;
    if(OB_FAIL(finish_definition(column,table,next,alloc,updated))) return ret;
    updated.state_id=original.state_id;updated.request_id=original.request_id;updated.spec_id=original.spec_id;
    const auto info=updated.dump();return column.set_ai_column_info(ObString(info.size(),info.data()));
  }
  column.set_column_id(++next);
  AiColumnDefinition def;
  if(OB_FAIL(finish_definition(column,table,next,alloc,def))) return ret;
  // Rootserver assigns ADD ids in list order. Keep the parent before its three
  // hidden columns, matching the ids and names persisted in the definition.
  if(OB_FAIL(alter.add_alter_column(column,true))) return ret;
  for(int j=0;OB_SUCC(ret)&&j<3;++j) {
    AlterColumnSchema hidden;
    uint64_t id=j==0?def.state_id:j==1?def.request_id:def.spec_id;
    std::string name=j==0?state_name(column.get_column_id()):j==1?request_name(column.get_column_id()):spec_name(column.get_column_id());
    if(OB_FAIL(make_hidden(hidden,column,id,name,j==0))) {}
    else { hidden.alter_type_=OB_DDL_ADD_COLUMN;ret=alter.add_alter_column(hidden,true); }
  }
  alter.set_max_used_column_id(next);
  return ret;
}
}}
