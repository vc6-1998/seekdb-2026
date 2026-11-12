#define USING_LOG_PREFIX SQL_ENG
#include "sql/ai_column/ai_column_retry.h"
#include "sql/ai_column/ai_column.h"
#include "sql/resolver/ob_resolver.h"
#include "sql/resolver/ob_schema_checker.h"
#include "sql/engine/ob_exec_context.h"
#include "sql/engine/ob_physical_plan_ctx.h"
#include "sql/session/ob_inner_sql_connection.h"
#include "query/session/ob_inner_sql_connection_access.h"
#include "share/schema/ob_schema_getter_guard.h"
#include "sql/parser/ob_parser.h"
#include "lib/time/ob_time_utility.h"
#include <cctype>
#include <atomic>
namespace oceanbase { namespace sql {
using namespace common;
using namespace share::schema;
namespace {
std::string value(const ObString &s) { return std::string(s.ptr()?s.ptr():"",s.length()); }
std::string predicate(std::string s,uint64_t cid) {
  std::string out;char quote=0;
  for(size_t i=0;i<s.size();) {
    char c=s[i];
    if(quote) {
      out+=c;++i;
      if(c=='\\' && quote!='`' && i<s.size()) out+=s[i++];
      else if(c==quote) {if(i<s.size() && s[i]==quote) out+=s[i++];else quote=0;}
    } else if(c=='\'' || c=='"' || c=='`') {quote=c;out+=c;++i;}
    else if(std::isalpha(static_cast<unsigned char>(c)) || c=='_') {
      size_t start=i;while(i<s.size() && (std::isalnum(static_cast<unsigned char>(s[i]))||s[i]=='_'||s[i]=='$')) ++i;
      std::string word=s.substr(start,i-start),lower=word;for(char &w:lower) w=std::tolower(static_cast<unsigned char>(w));
      if(lower=="status") out+="(CASE COALESCE("+AiColumnSQL::ident(AiColumnSQL::state_name(cid))+",0) WHEN 1 THEN 'READY' WHEN 2 THEN 'FAILED' ELSE 'PENDING' END)";
      else out+=word;
    } else {out+=c;++i;}
  }
  auto first=out.find_first_not_of(" \t\n\r");
  if(first!=std::string::npos) {std::string head=out.substr(first,5);for(char &c:head)c=std::tolower(c);if(head=="where")out.erase(first,5);}
  return out.empty()?"1":out;
}
std::string key_expression(const ObTableSchema &table) {
  std::string out="CONCAT(";const auto &keys=table.get_rowkey_info();
  for(int64_t i=0;i<keys.get_size();++i) {
    const ObRowkeyColumn *key=keys.get_column(i);if(!key)return "";
    const auto *c=table.get_column_schema(key->column_id_);if(!c)return "";
    if(i)out+=",";
    const auto name=AiColumnSQL::ident(value(c->get_column_name_str()));
    out+=AiColumnSQL::quote((i?" AND ":"")+name+" = ")+",";
    if(ob_is_numeric_type(c->get_data_type()))out+="CAST("+name+" AS CHAR)";
    else out+="QUOTE("+name+")";
  }
  return keys.get_size()==0?"":out+")";
}
}
int ObAiColumnRetryResolver::resolve(const ParseNode &tree) {
  int ret=OB_SUCCESS;
  if(!schema_checker_ || !session_info_ || tree.num_child_!=4 || !tree.children_[1])return OB_ERR_UNEXPECTED;
  const ParseNode *list=tree.children_[1];
  if(list->num_child_!=1 || !list->children_[0] || list->children_[0]->type_!=T_AI_COLUMN_RETRY) {
    ret=OB_NOT_SUPPORTED;LOG_USER_ERROR(OB_NOT_SUPPORTED,"combining AI COLUMN RETRY with another ALTER action");return ret;
  }
  const ParseNode *action=list->children_[0];
  auto *s=create_stmt<AiColumnRetryStmt>();if(!s)return OB_ALLOCATE_MEMORY_FAILED;stmt_=s;
  if(OB_FAIL(resolve_table_relation_node(tree.children_[0],s->table_,s->database_)))return ret;
  const ObTableSchema *table=nullptr;
  if(OB_FAIL(schema_checker_->get_table_schema(s->database_,s->table_,false,table)))return ret;
  if(!table)return OB_TABLE_NOT_EXIST;
  const auto *name=action->children_[0];
  const auto *c=name?table->get_column_schema(ObString(name->str_len_,name->str_value_)):nullptr;
  if(!c || !c->is_ai_column()) {ret=OB_NOT_SUPPORTED;LOG_USER_ERROR(OB_NOT_SUPPORTED,"retrying a column that is not an AI column");return ret;}
  s->table_id_=table->get_table_id();s->column_id_=c->get_column_id();
  std::string raw=action->children_[1]?std::string(action->children_[1]->str_value_,action->children_[1]->str_len_):"1";
  raw=predicate(raw,s->column_id_);
  return ob_write_string(*allocator_,ObString(raw.size(),raw.data()),s->predicate_);
}
int ObAiColumnRetryResolver::resolve_show(const ParseNode &tree,ObStmt *&stmt) {
  int ret=OB_SUCCESS;ObString db=session_info_->get_database_name(),table;
  if(tree.children_[0] && OB_FAIL(resolve_table_relation_node(tree.children_[0],table,db)))return ret;
  std::string sql="SELECT a.column_name,a.normalized_expr,a.max_retries,'async' AS sync_mode FROM oceanbase.__all_ai_column a JOIN oceanbase.__all_table t ON t.table_id=a.table_id JOIN oceanbase.__all_database d ON d.database_id=t.database_id WHERE d.database_name="+AiColumnSQL::quote(value(db));
  if(!table.empty())sql+=" AND t.table_name="+AiColumnSQL::quote(value(table));
  sql+=" ORDER BY a.table_id,a.column_id";
  ObParser parser(*allocator_,session_info_->get_sql_mode());ParseResult parsed;
  if(OB_FAIL(parser.parse(ObString(sql.size(),sql.data()),parsed)))return ret;
  ObResolver resolver(params_);return resolver.resolve(ObResolver::IS_NOT_PREPARED_STMT,*parsed.result_tree_->children_[0],stmt);
}
int AiColumnRetryExecutor::execute(ObExecContext &ctx,AiColumnRetryStmt &stmt) {
  int ret=AiColumnSQL::retry(ctx,stmt.table_id_,stmt.column_id_,stmt.predicate_);
  if(OB_FAIL(ret)) LOG_ERROR("AI retry execution failed",K(ret),"table_id",stmt.table_id_,"column_id",stmt.column_id_);
  return ret;
}
int AiColumnSQL::retry(ObExecContext &ctx,uint64_t tid,uint64_t cid,const ObString &where) {
  int ret=OB_SUCCESS;auto *session=ctx.get_my_session();if(!session || !ctx.get_sql_ctx())return OB_ERR_UNEXPECTED;
  const ObTableSchema *table=nullptr;const ObDatabaseSchema *db=nullptr;
  auto &schemas=*ctx.get_sql_ctx()->schema_guard_;
  if(OB_FAIL(schemas.get_table_schema(tid,table)) || !table)return OB_FAIL(ret)?ret:OB_ERR_UNEXPECTED;
  const auto *col=table->get_column_schema(cid);if(!col || !col->is_ai_column())return OB_ERR_UNEXPECTED;
  if(OB_FAIL(schemas.get_database_schema(table->get_database_id(),db)) || !db)return OB_FAIL(ret)?ret:OB_ERR_UNEXPECTED;
  AiColumnDefinition def;if(OB_FAIL(def.load(col->get_ai_column_info(),ctx.get_allocator())))return ret;
  const std::string pk=key_expression(*table);if(pk.empty())return OB_NOT_SUPPORTED;
  sqlclient::ObISQLConnectionGuard guard;
  if(OB_FAIL(query::ObInnerSQLConnectionAccess::create_spi_connection_with_external_session(session,guard)))return ret;
  auto *conn=as_inner_sql_connection(guard.get_ptr());if(!conn)return OB_ERR_UNEXPECTED;
  const bool own_tx=!session->is_in_transaction();if(own_tx && OB_FAIL(conn->start_transaction())) { LOG_ERROR("AI retry start transaction failed",K(ret));return ret; }
  // This is a command executor with no running physical operator. The SPI
  // connection reuses its transaction, as other native SQL commands do.
  InternalGuard internal;
  static std::atomic<uint64_t> serial{0};
  std::string request="retry-"+std::to_string(ObTimeUtility::current_time())+"-"+std::to_string(++serial);
  const std::string target=ident(value(db->get_database_name_str()))+"."+ident(value(table->get_table_name_str()));
  auto write_sql=[&](const std::string &sql) {int64_t n=0;int ret=conn->execute_write(ObString(sql.size(),sql.data()),n);if(OB_FAIL(ret))LOG_ERROR("AI retry nested write failed",K(ret));return ret;};
  if(OB_SUCC(ret))ret=write_sql("UPDATE "+target+" SET "+ident(value(col->get_column_name_str()))+"=NULL,"+ident(state_name(cid))+"=0,"+ident(request_name(cid))+"="+quote(request)+","+ident(spec_name(cid))+"="+"SHA2("+quote(value(col->get_ai_column_info()))+",256) WHERE "+value(where));
  std::string config=def.config_sql;
  if(!def.embedding)config="JSON_SET(COALESCE("+config+",JSON_OBJECT()),'$.system_prompt',"+quote(def.contract)+")";
  const std::string prefix="SELECT CAST("+(def.embedding?std::string("AI_EMBED("):std::string("AI_COMPLETE("))+def.model_sql+", CONVERT(";
  const std::string suffix=" USING utf8mb4)"+(def.embedding?std::string(""):std::string(", ")+config)+") AS CHAR) AS result_value";
  const std::string call="CONCAT("+quote(prefix)+",CHAR(88,39),HEX(CAST(("+def.input_sql+") AS CHAR)),CHAR(39),"+quote(suffix)+")";
  std::string sql="REPLACE INTO oceanbase.__all_ai_column_task (table_id,rowkey_hash,rowkey_predicate,column_id,request_id,definition_version,column_name,database_name,table_name,call_sql,state,retry_count,max_retries,eligible_ts) SELECT "
    +std::to_string(tid)+",MD5("+pk+"),"+pk+","+std::to_string(cid)+","+quote(request)+","+std::to_string(col->get_schema_version())+","+quote(value(col->get_column_name_str()))+","+quote(value(db->get_database_name_str()))+","+quote(value(table->get_table_name_str()))+","+call+",0,0,"+std::to_string(def.max_retries)+",NOW(6) FROM "+target+" WHERE "+ident(request_name(cid))+"="+quote(request);
  if(OB_SUCC(ret))ret=write_sql(sql);
  if(own_tx) {int end=OB_SUCC(ret)?conn->commit():conn->rollback();if(OB_SUCC(ret))ret=end;}
  return ret;
}
}}
