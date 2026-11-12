#define USING_LOG_PREFIX SQL_ENG
#include "sql/ai_column/ai_column.h"
#include "common/mysqlclient/ob_mysql_proxy.h"
#include "common/mysqlclient/ob_mysql_transaction.h"
#include "share/json/ob_json_helper.h"
#include "lib/time/ob_time_utility.h"
#include "common/object/ob_obj_type.h"
#include "common/number/ob_number_v2.h"
#include "common/timezone/ob_time_convert.h"
#include <limits>
#include <atomic>
#include <mutex>
#include <set>
#include <cstdlib>
#include <cerrno>
#include <cmath>

namespace oceanbase { namespace sql {
using namespace common;
namespace {
const char *TASK="oceanbase.__all_ai_column_task";
std::atomic<uint64_t> owners{0};
struct Task {
  uint64_t tid=0,cid=0;int64_t version=0,state=0,retries=0,max_retries=0,length=0,type=0;
  bool due=false;std::string pk,request,db,table,column,call,result,info;
};
std::string txt(const ObString &s) { return std::string(s.ptr()?s.ptr():"",s.length()); }
int field(sqlclient::ObMySQLResult &r,const char *key,std::string &value,bool nullable=false) {
  ObString s;int ret=r.get_varchar(key,s);
  if(nullable && ret==OB_ERR_NULL_VALUE) {value.clear();return OB_SUCCESS;}
  if(OB_SUCCESS==ret) value=txt(s);return ret;
}
std::string group_where(const Task &t) {
  return "table_id="+std::to_string(t.tid)+" AND rowkey_hash=MD5("+AiColumnSQL::quote(t.pk)+") AND request_id="+AiColumnSQL::quote(t.request);
}
int write(ObISQLClient &client,const std::string &sql,int64_t *changed=nullptr) {
  int64_t n=0;int ret=client.write(sql.c_str(),n);if(changed) *changed=n;return ret;
}
int read_tasks(ObISQLClient &client,const Task &group,std::vector<Task> &tasks) {
  std::string sql="SELECT t.column_id,t.definition_version,t.state,t.retry_count,t.max_retries,t.database_name,t.table_name,t.column_name,CAST(t.call_sql AS CHAR) AS call_sql,CAST(t.result_value AS CHAR) AS result_value,t.eligible_ts<=NOW(6) AS due,CASE WHEN d.in_recyclebin=0 AND d.database_name<>'__recyclebin' THEN c.ai_column_info END AS ai_column_info,c.data_length,c.data_type FROM "+std::string(TASK)
    +" t LEFT JOIN oceanbase.__all_column c ON c.table_id=t.table_id AND c.column_id=t.column_id LEFT JOIN oceanbase.__all_table b ON b.table_id=t.table_id LEFT JOIN oceanbase.__all_database d ON d.database_id=b.database_id WHERE t."
    +group_where(group)+" ORDER BY t.column_id";
  ObISQLClient::ReadResult result;int ret=client.read(result,sql.c_str());
  if(OB_FAIL(ret) || !result.get_result()) return OB_FAIL(ret)?ret:OB_ERR_UNEXPECTED;
  auto &r=*result.get_result();int next=OB_SUCCESS;
  while(OB_SUCC(ret) && (next=r.next())==OB_SUCCESS) {
    Task t;t.tid=group.tid;t.pk=group.pk;t.request=group.request;int64_t cid=0,due=0;
    if(OB_FAIL(r.get_int("column_id",cid)) || OB_FAIL(r.get_int("definition_version",t.version))
       || OB_FAIL(r.get_int("state",t.state)) || OB_FAIL(r.get_int("retry_count",t.retries))
       || OB_FAIL(r.get_int("max_retries",t.max_retries)) || OB_FAIL(r.get_int("due",due))
       || OB_FAIL(field(r,"database_name",t.db)) || OB_FAIL(field(r,"table_name",t.table))
       || OB_FAIL(field(r,"column_name",t.column)) || OB_FAIL(field(r,"call_sql",t.call,true))
       || OB_FAIL(field(r,"result_value",t.result,true)) || OB_FAIL(field(r,"ai_column_info",t.info,true))) break;
    if(!t.info.empty() && OB_FAIL(r.get_int("data_type",t.type))) break;
    int len_ret=r.get_int("data_length",t.length);if(len_ret!=OB_SUCCESS && len_ret!=OB_ERR_NULL_VALUE) {ret=len_ret;break;}
    t.cid=cid;t.due=due!=0;tasks.push_back(std::move(t));
  }
  if(OB_SUCC(ret) && next!=OB_ITER_END) ret=next;return ret;
}
int validate_result(const Task &task,const AiColumnDefinition &def,ObIAllocator &alloc) {
  const std::string &s=task.result;
  if(s.size()>16*1024*1024) return OB_SIZE_OVERFLOW;
  if(def.result_type=="CHAR") return task.length>0 && s.size()>static_cast<size_t>(task.length) ? OB_ERR_DATA_TOO_LONG : OB_SUCCESS;
  if(def.result_type=="SIGNED" || def.result_type=="UNSIGNED") {
    if(s.empty()) return OB_INVALID_DATA;char *end=nullptr;errno=0;
    const bool uns=def.result_type=="UNSIGNED";
    const int width[]={8,16,24,32,64};
    const int index=task.type-(uns?ObUTinyIntType:ObTinyIntType);
    if(index<0 || index>=5) return OB_INVALID_DATA;
    if(uns) {
      if(s[0]=='-') return OB_INVALID_DATA;
      uint64_t n=std::strtoull(s.c_str(),&end,10);
      if(width[index]<64 && n>=(uint64_t(1)<<width[index])) return OB_INVALID_DATA;
    } else {
      int64_t n=std::strtoll(s.c_str(),&end,10);
      if(width[index]<64 && (n<-(int64_t(1)<<(width[index]-1)) || n>=(int64_t(1)<<(width[index]-1)))) return OB_INVALID_DATA;
    }
    return errno || end!=s.c_str()+s.size() ? OB_INVALID_DATA:OB_SUCCESS;
  }
  if(def.result_type.rfind("DECIMAL",0)==0 || def.result_type=="FLOAT" || def.result_type=="DOUBLE") {
    char *end=nullptr;errno=0;long double value=std::strtold(s.c_str(),&end);
    if(s.empty() || errno || end!=s.c_str()+s.size() || !std::isfinite(value)) return OB_INVALID_DATA;
    if((task.type==ObUNumberType || task.type==ObUFloatType || task.type==ObUDoubleType) && value<0) return OB_INVALID_DATA;
    if(def.result_type=="FLOAT") return std::fabs(value)>std::numeric_limits<float>::max()?OB_INVALID_DATA:OB_SUCCESS;
    if(def.result_type=="DOUBLE") return std::fabs(value)>std::numeric_limits<double>::max()?OB_INVALID_DATA:OB_SUCCESS;
    int precision=0,scale=0;
    if(sscanf(def.result_type.c_str(),"DECIMAL(%d,%d)",&precision,&scale)!=2 || precision<scale) return OB_INVALID_DATA;
    number::ObNumber n,limit;std::string bound="1"+std::string(precision-scale,'0');
    int ret=n.from(s.data(),s.size(),alloc);
    if(OB_SUCC(ret)) ret=n.round(scale);
    if(OB_SUCC(ret)) ret=limit.from(bound.data(),bound.size(),alloc);
    if(OB_FAIL(ret) || n.abs_compare(limit)>=0) return OB_INVALID_DATA;
  }
  if(def.result_type=="DATETIME") {
    ObTimeConvertCtx ctx(nullptr,false);int64_t value=0;
    if(OB_SUCCESS!=ObTimeConverter::str_to_datetime(ObString(s.size(),s.data()),ctx,value) || value<=0) return OB_INVALID_DATA;
  }
  if(def.result_type=="JSON" || def.embedding) {
    share::ObJsonReaderHelper reader(alloc);ObJsonNode *root=nullptr;
    int ret=reader.parse(s.data(),s.size(),root);if(OB_FAIL(ret) || !root) return OB_INVALID_DATA;
    if(def.embedding) {
      auto open=def.result_type.find('(');int dim=open==std::string::npos?0:std::atoi(def.result_type.c_str()+open+1);
      if(root->json_type()!=ObJsonNodeType::J_ARRAY || root->element_count()!=static_cast<uint64_t>(dim)) return OB_INVALID_DATA;
      for(int i=0;i<dim;++i) {ObIJsonBase *n=nullptr;float v=0;if(OB_SUCCESS!=reader.get_array_element(root,i,n) || OB_SUCCESS!=reader.get_float_value(n,v) || !std::isfinite(v)) return OB_INVALID_DATA;}
    }
  }
  return OB_SUCCESS;
}
int call(ObMySQLProxy &proxy,Task &t) {
  if(t.call.empty()) return OB_INVALID_ARGUMENT;
  ObISQLClient::ReadResult result;int ret=proxy.read(result,t.call.c_str());
  if(OB_FAIL(ret)) return ret;
  if(!result.get_result()) return OB_ERR_UNEXPECTED;
  if(OB_FAIL(result.get_result()->next())) return ret;
  return field(*result.get_result(),"result_value",t.result);
}
// Discover only new schema versions. Existing rows are reconciled with the
// same transactional RETRY path as SQL users; unchanged fingerprints do no work.
int reconcile_definitions(ObMySQLProxy &proxy) {
  static std::mutex mutex;
  static int64_t version=0,table_id=0,column_id=0,next_scan=0;
  std::unique_lock<std::mutex> lock(mutex,std::try_to_lock);
  if(!lock.owns_lock() || ObTimeUtility::current_time()<next_scan) return OB_SUCCESS;
  int ret=OB_SUCCESS;int64_t v=0,t=0,c=0;std::string db,table,column,info;
  {
    const std::string sql="SELECT a.definition_version,a.table_id,a.column_id,a.ai_column_info,a.column_name,t.table_name,d.database_name FROM oceanbase.__all_ai_column a JOIN oceanbase.__all_table t ON t.table_id=a.table_id JOIN oceanbase.__all_database d ON d.database_id=t.database_id WHERE d.in_recyclebin=0 AND d.database_name<>'__recyclebin' AND (a.definition_version,a.table_id,a.column_id)>("
      +std::to_string(version)+","+std::to_string(table_id)+","+std::to_string(column_id)+") ORDER BY a.definition_version,a.table_id,a.column_id LIMIT 1";
    ObISQLClient::ReadResult result;if(OB_FAIL(proxy.read(result,sql.c_str()))) return ret;
    if(!result.get_result()) return OB_ERR_UNEXPECTED;
    auto &r=*result.get_result();ret=r.next();
    if(ret==OB_ITER_END) {next_scan=ObTimeUtility::current_time()+1000000;return OB_SUCCESS;}
    if(OB_FAIL(ret) || OB_FAIL(r.get_int("definition_version",v)) || OB_FAIL(r.get_int("table_id",t)) || OB_FAIL(r.get_int("column_id",c))
       || OB_FAIL(field(r,"ai_column_info",info)) || OB_FAIL(field(r,"column_name",column)) || OB_FAIL(field(r,"table_name",table)) || OB_FAIL(field(r,"database_name",db))) return ret;
  }
  const auto spec=AiColumnSQL::ident(AiColumnSQL::spec_name(c));
  ret=write(proxy,"ALTER TABLE "+AiColumnSQL::ident(db)+"."+AiColumnSQL::ident(table)+" RETRY AI COLUMN "+AiColumnSQL::ident(column)
    +" WHERE "+spec+" IS NULL OR "+spec+"<>SHA2("+AiColumnSQL::quote(info)+",256)");
  if(OB_SUCC(ret) || ret==OB_TABLE_NOT_EXIST || ret==OB_ERR_OPERATION_ON_RECYCLE_OBJECT) {version=v;table_id=t;column_id=c;}
  else next_scan=ObTimeUtility::current_time()+1000000;
  return ret;
}
int publish(ObMySQLProxy &proxy,const Task &group,const std::vector<Task> &tasks,const std::string &owner) {
  int ret=OB_SUCCESS;ObMySQLTransaction tx;if(OB_FAIL(tx.start(&proxy))) return ret;
  ObArenaAllocator alloc("AiColPublish");
  std::string sql="UPDATE "+AiColumnSQL::ident(group.db)+"."+AiColumnSQL::ident(group.table)+" SET ";
  std::string guards=group.pk;bool first=true;
  for(const auto &t:tasks) {
    AiColumnDefinition def;if(t.info.empty() || OB_FAIL(def.load(ObString(t.info.size(),t.info.data()),alloc))) {ret=OB_ERR_UNEXPECTED;break;}
    if(!first) sql+=",";first=false;
    const bool implicit=def.embedding || def.result_type=="FLOAT" || def.result_type=="DOUBLE";
    const std::string converted=implicit?AiColumnSQL::quote(t.result):"CAST("+AiColumnSQL::quote(t.result)+" AS "+def.result_type+")";
    sql+=AiColumnSQL::ident(t.column)+"="+(t.state==4?converted:"NULL")
      +","+AiColumnSQL::ident(AiColumnSQL::state_name(t.cid))+"="+(t.state==4?"1":"2");
    guards+=" AND "+AiColumnSQL::ident(AiColumnSQL::request_name(t.cid))+"="+AiColumnSQL::quote(t.request)
      +" AND "+AiColumnSQL::ident(AiColumnSQL::spec_name(t.cid))+"="+"SHA2("+AiColumnSQL::quote(t.info)+",256)"
      +" AND EXISTS (SELECT 1 FROM oceanbase.__all_column c WHERE c.table_id="+std::to_string(t.tid)
      +" AND c.column_id="+std::to_string(t.cid)+" AND c.ai_column_info="+AiColumnSQL::quote(t.info)+")";
  }
  guards+=" AND EXISTS (SELECT 1 FROM "+std::string(TASK)+" WHERE "+group_where(group)+" AND owner="+AiColumnSQL::quote(owner)+" AND lease_until>NOW(6))";
  if(OB_SUCC(ret)) ret=write(tx,sql+" WHERE "+guards);
  if(OB_SUCC(ret)) ret=write(tx,"DELETE FROM "+std::string(TASK)+" WHERE "+group_where(group)+" AND owner="+AiColumnSQL::quote(owner));
  const int end=tx.end(OB_SUCC(ret));return OB_SUCC(ret)?end:ret;
}
}
int AiColumnSQL::worker_round(ObMySQLProxy &proxy) {
  InternalGuard internal;Task group;int ret=OB_SUCCESS;
  // seekdb owns one local runtime. No owner from the previous process can still
  // execute after reopening its storage, so restart recovery need not wait for a lease.
  static std::mutex startup_mutex;
  static bool recovered=false;
  {
    std::lock_guard<std::mutex> lock(startup_mutex);
    if(!recovered) {
      ret=write(proxy,"UPDATE oceanbase.__all_ai_column_task SET owner=NULL,lease_until=NULL WHERE owner IS NOT NULL");
      if(OB_FAIL(ret)) return ret;
      recovered=true;
    }
  }

  const int reconcile_ret=reconcile_definitions(proxy);
  if(reconcile_ret!=OB_SUCCESS) LOG_WARN("AI definition reconciliation deferred",K(reconcile_ret));

  {
    ObISQLClient::ReadResult result;
    const std::string sql="SELECT table_id,rowkey_predicate,request_id FROM "+std::string(TASK)
      +" WHERE eligible_ts<=NOW(6) AND (lease_until IS NULL OR lease_until<NOW(6)) ORDER BY eligible_ts LIMIT 1";
    if(OB_FAIL(proxy.read(result,sql.c_str()))) return ret;
    if(!result.get_result()) return OB_ERR_UNEXPECTED;
    auto &r=*result.get_result();if(OB_FAIL(r.next())) return ret;
    int64_t id=0;if(OB_FAIL(r.get_int("table_id",id)) || OB_FAIL(field(r,"rowkey_predicate",group.pk)) || OB_FAIL(field(r,"request_id",group.request))) return ret;
    group.tid=id;
  }
  const std::string owner=std::to_string(ObTimeUtility::current_time())+"-"+std::to_string(++owners);
  // Claim the entire request group, then release database locks before any HTTP.
  {
    ObMySQLTransaction tx;if(OB_FAIL(tx.start(&proxy))) return ret;int64_t n=0;
    ret=write(tx,"UPDATE "+std::string(TASK)+" SET owner="+quote(owner)+",lease_until=DATE_ADD(NOW(6),INTERVAL 120 SECOND) WHERE "
      +group_where(group)+" AND (lease_until IS NULL OR lease_until<NOW(6))",&n);
    const int end=tx.end(OB_SUCC(ret));if(OB_SUCC(ret)) ret=end;if(OB_FAIL(ret)) return ret;if(n==0) return OB_ITER_END;
  }
  std::vector<Task> tasks;
  if(OB_FAIL(read_tasks(proxy,group,tasks))) { LOG_WARN("AI task group read failed",K(ret));return ret; }
  if(tasks.empty()) return OB_ITER_END;
  group.db=tasks[0].db;group.table=tasks[0].table;
  bool terminal=true,missing=false;
  for(auto &t:tasks) {
    if(t.info.empty()) {missing=true;break;}
    if(t.state>=4) continue;
    if(!t.due) {terminal=false;continue;}
    ObArenaAllocator alloc("AiColCall");AiColumnDefinition def;
    int attempt=def.load(ObString(t.info.size(),t.info.data()),alloc);
    // Keep every member's lease alive while a group is evaluated sequentially.
    // Do not start another HTTP request after losing even part of the group.
    int64_t owned=0;
    if(OB_FAIL(write(proxy,"UPDATE "+std::string(TASK)+" SET lease_until=GREATEST(DATE_ADD(NOW(6),INTERVAL 120 SECOND),DATE_ADD(lease_until,INTERVAL 1 MICROSECOND)) WHERE "+group_where(group)+" AND owner="+quote(owner)+" AND lease_until>NOW(6)",&owned))) return ret;
    if(owned!=static_cast<int64_t>(tasks.size())) return OB_ITER_END;
    if(OB_SUCCESS==attempt) attempt=call(proxy,t);
    if(OB_SUCCESS==attempt) attempt=validate_result(t,def,alloc);
    if(OB_SUCCESS==attempt) t.state=4;
    else if(t.retries<t.max_retries) {++t.retries;t.state=3;terminal=false;}
    else t.state=5;
    std::string update="UPDATE "+std::string(TASK)+" SET state="+std::to_string(t.state)+",retry_count="+std::to_string(t.retries)
      +",last_error="+std::to_string(attempt)+",result_value="+(t.state==4?quote(t.result):"NULL")
      +",lease_until=DATE_ADD(NOW(6),INTERVAL 120 SECOND)";
    if(t.state==3) update+=",eligible_ts=DATE_ADD(NOW(6),INTERVAL 1 SECOND)";
    update+=" WHERE "+group_where(t)+" AND column_id="+std::to_string(t.cid)+" AND owner="+quote(owner);
    int64_t n=0;if(OB_FAIL(write(proxy,update,&n))) return ret;if(n==0) return OB_ITER_END;
  }
  if(missing) return write(proxy,"DELETE FROM "+std::string(TASK)+" WHERE "+group_where(group)+" AND owner="+quote(owner));
  if(terminal) {
    ret=publish(proxy,group,tasks,owner);
    if(OB_FAIL(ret)) {
      // Converted model outcomes are durable; retry only publication, never HTTP.
      const int release=write(proxy,"UPDATE "+std::string(TASK)+" SET owner=NULL,lease_until=NULL,eligible_ts=DATE_ADD(NOW(6),INTERVAL 1 SECOND),last_error="+std::to_string(ret)+" WHERE "+group_where(group)+" AND owner="+quote(owner));
      if(OB_SUCCESS!=release) LOG_WARN("AI publication lease release failed",K(release));
    }
    return ret;
  }
  ret=write(proxy,"UPDATE "+std::string(TASK)+" SET owner=NULL,lease_until=NULL WHERE "+group_where(group)+" AND owner="+quote(owner));
  return OB_SUCC(ret)?OB_ITER_END:ret;
}
}}
