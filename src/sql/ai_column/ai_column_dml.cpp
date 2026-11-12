#define USING_LOG_PREFIX SQL_ENG
#include "sql/ai_column/ai_column.h"
#include "sql/engine/dml/ob_table_modify_op.h"
#include "sql/engine/dml/ob_dml_ctx_define.h"
#include "sql/engine/ob_exec_context.h"
#include "sql/resolver/dml/ob_select_stmt.h"
#include "sql/resolver/dml/ob_stmt_expr_visitor.h"
#include "sql/resolver/expr/ob_raw_expr_util.h"
#include "sql/ob_sql_context.h"
#include "sql/session/ob_inner_sql_connection.h"
#include "query/session/ob_inner_sql_connection_access.h"
#include "share/schema/ob_schema_getter_guard.h"
#include "share/schema/ob_table_schema.h"
#include "lib/time/ob_time_utility.h"
#include <atomic>
#include <algorithm>

namespace oceanbase { namespace sql {
using namespace common;
using namespace share::schema;
namespace {
std::atomic<uint64_t> request_serial{0};
std::string text(const ObString &s) { return std::string(s.ptr()?s.ptr():"",s.length()); }
int write(ObTableModifyOp &op,const std::string &sql) {
  int ret=op.execute_write(sql.c_str());
  if(OB_FAIL(ret)) LOG_ERROR("AI column transactional maintenance write failed",K(ret));
  return ret;
}
int row_literal(ObTableModifyOp &op,const ObExprPtrIArray &row,int64_t idx,std::string &literal) {
  int ret=OB_SUCCESS;ObDatum *datum=nullptr;ObObj obj;
  if(idx<0 || idx>=row.count()) { LOG_ERROR("AI row column index out of range",K(idx),"row_count",row.count());return OB_ERR_UNEXPECTED; }
  ObExpr *e=row.at(idx);
  if(OB_FAIL(e->eval(op.get_eval_ctx(),datum))) {}
  else if(OB_FAIL(datum->to_obj(obj,e->obj_meta_))) {}
  else {
    char *buf=nullptr;int64_t size=0,pos=0;
    if(OB_FAIL(obj.print_sql_literal(buf,size,pos,op.get_exec_ctx().get_allocator(),op.get_obj_print_params()))) {}
    else literal.assign(buf,pos);
  }
  return ret;
}
int column_index(const ObDMLBaseCtDef &ct,uint64_t id) {
  for(int64_t i=0;i<ct.column_ids_.count();++i) if(ct.column_ids_.at(i)==id) return i;
  return -1;
}
int key_predicate(ObTableModifyOp &op,const ObDMLBaseCtDef &ct,const ObExprPtrIArray &row,
                  const ObTableSchema &table,std::string &out) {
  int ret=OB_SUCCESS;out.clear();
  const auto &keys=table.get_rowkey_info();
  if(keys.get_size()==0) return OB_NOT_SUPPORTED;
  for(int64_t i=0;OB_SUCC(ret)&&i<keys.get_size();++i) {
    const ObRowkeyColumn *key=keys.get_column(i);
    if(!key) {ret=OB_ERR_UNEXPECTED;break;}
    const auto *col=table.get_column_schema(key->column_id_);std::string value;
    if(!col) ret=OB_ERR_UNEXPECTED;
    else if(OB_FAIL(row_literal(op,row,column_index(ct,key->column_id_),value))) {}
    else { if(i) out+=" AND ";out+=AiColumnSQL::ident(text(col->get_column_name_str()))+" = "+value; }
  }
  if(out.size()>4096) ret=OB_SIZE_OVERFLOW;
  return ret;
}
std::string request_token() { return std::to_string(ObTimeUtility::current_time())+"-"+std::to_string(++request_serial); }
std::string task_call_expression(const AiColumnDefinition &def) {
  const std::string prefix="SELECT CAST("+(def.embedding?std::string("AI_EMBED("):std::string("AI_COMPLETE("))+def.model_sql+", CONVERT(";
  std::string config=def.config_sql;
  if(!def.embedding) config="JSON_SET(COALESCE("+config+",JSON_OBJECT()), '$.system_prompt', "+AiColumnSQL::quote(def.contract)+")";
  const std::string suffix=" USING utf8mb4)"+(def.embedding?std::string(""):std::string(", ")+config)+") AS CHAR) AS result_value";
  // HEX freezes the input without executing an AI function or relying on SQL escaping modes.
  return "CONCAT("+AiColumnSQL::quote(prefix)+", 'X''', HEX(CAST(("+def.input_sql+") AS CHAR)), '''', "+AiColumnSQL::quote(suffix)+")";
}
int enqueue(ObTableModifyOp &op,const ObTableSchema &table,const std::string &db,
            const std::string &pk,const ObColumnSchemaV2 &col,const AiColumnDefinition &def,const std::string &request) {
  int ret=OB_SUCCESS;const uint64_t cid=col.get_column_id();
  const std::string target=AiColumnSQL::ident(db)+"."+AiColumnSQL::ident(text(table.get_table_name_str()));
  std::string sql="UPDATE "+target+" SET "+AiColumnSQL::ident(text(col.get_column_name_str()))+"=NULL, "
    +AiColumnSQL::ident(AiColumnSQL::state_name(cid))+"=0, "+AiColumnSQL::ident(AiColumnSQL::request_name(cid))+"="
    +AiColumnSQL::quote(request)+", "+AiColumnSQL::ident(AiColumnSQL::spec_name(cid))+"="
    +"SHA2("+AiColumnSQL::quote(text(col.get_ai_column_info()))+",256) WHERE "+pk;
  if(OB_FAIL(write(op,sql))) return ret;
  sql="REPLACE INTO oceanbase.__all_ai_column_task (table_id,rowkey_hash,rowkey_predicate,column_id,request_id,definition_version,"
      "column_name,database_name,table_name,call_sql,state,retry_count,max_retries,eligible_ts) SELECT "
    +std::to_string(table.get_table_id())+",MD5("+AiColumnSQL::quote(pk)+"),"+AiColumnSQL::quote(pk)+","+std::to_string(cid)+","+AiColumnSQL::quote(request)+","
    +std::to_string(col.get_schema_version())+","+AiColumnSQL::quote(text(col.get_column_name_str()))+","+AiColumnSQL::quote(db)+","
    +AiColumnSQL::quote(text(table.get_table_name_str()))+","+task_call_expression(def)+",0,0,"+std::to_string(def.max_retries)
    +",NOW(6) FROM "+target+" WHERE "+pk;
  return write(op,sql);
}
class NestedSQL {
public:
  explicit NestedSQL(ObSQLSessionInfo &s):session_(s),conn_(nullptr),begun_(false) {}
  int begin() {
    int ret=query::ObInnerSQLConnectionAccess::create_spi_connection_with_external_session(&session_,guard_);
    if(OB_SUCC(ret) && !(conn_=as_inner_sql_connection(guard_.get_ptr()))) ret=OB_ERR_UNEXPECTED;
    if(OB_SUCC(ret)) {ret=conn_->begin_nested_session(saved_,saved_conn_,true);begun_=OB_SUCC(ret);}return ret;
  }
  int finish(int ret) { if(begun_) {int end=conn_->end_nested_session(saved_,saved_conn_);begun_=false;if(OB_SUCC(ret)) ret=end;}return ret; }
  ~NestedSQL() { if(begun_) conn_->end_nested_session(saved_,saved_conn_); }
  ObIInnerSQLConnection *conn() { return conn_; }
private:
  ObSQLSessionInfo &session_;sqlclient::ObISQLConnectionGuard guard_;ObIInnerSQLConnection *conn_;bool begun_;
  ObSQLSessionInfo::StmtSavedValue saved_;ObIInnerSQLConnection::SavedValue saved_conn_;
};
}
bool AiColumnSQL::has_columns(ObExecContext &ctx,uint64_t tid) {
  if(internal() || !ctx.get_sql_ctx() || !ctx.get_sql_ctx()->schema_guard_) return false;
  const ObTableSchema *table=nullptr;
  if(OB_SUCCESS!=ctx.get_sql_ctx()->schema_guard_->get_table_schema(tid,table) || !table) return false;
  for(int64_t i=0;i<table->get_column_count();++i) if(table->get_column_schema_by_idx(i)->is_ai_column()) return true;
  return false;
}
int AiColumnSQL::after_row(ObDMLModifyRowNode &row) {
  auto maintain=[&]() -> int {
  int ret=OB_SUCCESS;if(internal() || !row.dml_ctdef_->is_primary_index_) return ret;
  ObTableModifyOp &op=*row.dml_op_;const auto &ct=*row.dml_ctdef_;const uint64_t tid=ct.das_base_ctdef_.index_tid_;
  if(!has_columns(op.get_exec_ctx(),tid)) return ret;
  auto &guard=*op.get_exec_ctx().get_sql_ctx()->schema_guard_;
  const ObTableSchema *table=nullptr;const ObDatabaseSchema *db=nullptr;
  if(OB_FAIL(guard.get_table_schema(tid,table))) return ret;
  if(!table) return OB_ERR_UNEXPECTED;
  if(OB_FAIL(guard.get_database_schema(table->get_database_id(),db))) return ret;
  if(!db) return OB_ERR_UNEXPECTED;
  const bool del=row.dml_event_==ObDmlEventType::DE_DELETING,upd=row.dml_event_==ObDmlEventType::DE_UPDATING;
  std::string old_pk,new_pk;
  if((del||upd) && OB_FAIL(key_predicate(op,ct,ct.old_row_,*table,old_pk))) return ret;
  if(!del && OB_FAIL(key_predicate(op,ct,ct.new_row_,*table,new_pk))) return ret;
  std::vector<std::pair<const ObColumnSchemaV2*,AiColumnDefinition>> changed;
  for(int64_t i=0;OB_SUCC(ret)&&!del&&i<table->get_column_count();++i) {
    const auto *c=table->get_column_schema_by_idx(i);if(!c->is_ai_column()) continue;AiColumnDefinition def;
    if(OB_FAIL(def.load(c->get_ai_column_info(),op.get_exec_ctx().get_allocator()))) break;
    bool affects=!upd || old_pk!=new_pk;
    for(uint64_t dep:def.dependencies) {
      if(affects) break;const int idx=column_index(ct,dep);std::string old_v,new_v;
      if(idx<0) {ret=OB_ERR_UNEXPECTED;break;}
      if(OB_FAIL(row_literal(op,ct.old_row_,idx,old_v))) break;
      if(OB_FAIL(row_literal(op,ct.new_row_,idx,new_v))) break;
      affects=old_v!=new_v;
    }
    if(affects) changed.emplace_back(c,std::move(def));
  }
  if(OB_FAIL(ret) || (!del && changed.empty())) return ret;
  InternalGuard internal;
  if(OB_FAIL(op.open_inner_conn())) { LOG_ERROR("AI nested connection open failed",K(ret));return ret; }
  if(OB_FAIL(op.begin_nested_session(true))) { LOG_ERROR("AI nested session begin failed",K(ret));return ret; }
  const bool saved_iter = op.get_exec_ctx().get_das_ctx().iter_uncommitted_row_;
  op.get_exec_ctx().get_das_ctx().iter_uncommitted_row_ = true;
  if(del || (upd && old_pk!=new_pk)) ret=write(op,"DELETE FROM oceanbase.__all_ai_column_task WHERE table_id="+std::to_string(tid)+" AND rowkey_predicate="+quote(old_pk));
  const std::string request=request_token();
  for(const auto &entry:changed) {if(OB_FAIL(ret)) break;ret=enqueue(op,*table,text(db->get_database_name_str()),new_pk,*entry.first,entry.second,request);}
  int end=op.end_nested_session();
  op.get_exec_ctx().get_das_ctx().iter_uncommitted_row_ = saved_iter;
  if(OB_SUCC(ret)) ret=end;return ret;
  };
  int ret=maintain();
  if(OB_SUCCESS!=ret) LOG_ERROR("AI row maintenance failed",K(ret),
      "columns",row.dml_ctdef_->column_ids_,"new_count",row.dml_ctdef_->new_row_.count(),
      "old_count",row.dml_ctdef_->old_row_.count());
  return ret;
}
int AiColumnSQL::collect_strict_refs(const ObDMLStmt &stmt,ObSqlSchemaGuard &guard,ObIArray<uint64_t> &refs) {
  int ret=OB_SUCCESS;if(stmt.is_insert_stmt()) return ret;
  ObSEArray<ObRawExpr*,16> expressions, columns;
  ObStmtExprGetter visitor;
  visitor.set_relation_scope();
  visitor.remove_scope(SCOPE_DML_COLUMN);
  visitor.remove_scope(SCOPE_DML_CONSTRAINT);
  visitor.remove_scope(SCOPE_INSERT_DESC);
  visitor.remove_scope(SCOPE_INSERT_VECTOR);
  if(OB_FAIL(stmt.get_relation_exprs(expressions,visitor))) return ret;
  if(OB_FAIL(ObRawExprUtils::extract_column_exprs(expressions,columns))) return ret;
  for(int64_t i=0;OB_SUCC(ret)&&i<columns.count();++i) {
    const auto *expr=static_cast<const ObColumnRefRawExpr*>(columns.at(i));
    TableItem *t=stmt.get_table_item_by_id(expr->get_table_id());
    if(!t || !t->is_basic_table()) continue;
    const ObTableSchema *table=nullptr;
    if(OB_FAIL(guard.get_table_schema(t->ref_id_,table))) break;
    const auto *c=table?table->get_column_schema(expr->get_column_id()):nullptr;
    if(c && c->is_ai_column()) {
      if(OB_FAIL(refs.push_back(t->ref_id_))) break;
      if(OB_FAIL(refs.push_back(c->get_column_id()))) break;
    }
  }
  ObSEArray<ObSelectStmt*,4> children;if(OB_SUCC(ret)) ret=stmt.get_child_stmts(children);
  for(int64_t i=0;OB_SUCC(ret)&&i<children.count();++i) ret=collect_strict_refs(*children.at(i),guard,refs);return ret;
}
int AiColumnSQL::check_strict(ObExecContext &ctx,const ObIArray<uint64_t> &refs) {
  if(internal() || refs.empty()) return OB_SUCCESS;
  int ret=OB_SUCCESS;bool strict=false;
  if(OB_FAIL(ctx.get_my_session()->get_sys_variable(share::SYS_VAR_AI_COLUMN_STRICT_READ,strict)) || !strict) return ret;
  InternalGuard internal;NestedSQL nested(*ctx.get_my_session());if(OB_FAIL(nested.begin())) return ret;
  for(int64_t i=0;OB_SUCC(ret)&&i+1<refs.count();i+=2) {
    const ObTableSchema *table=nullptr;const ObDatabaseSchema *db=nullptr;auto &guard=*ctx.get_sql_ctx()->schema_guard_;
    if(OB_FAIL(guard.get_table_schema(refs.at(i),table))) break;
    const auto *c=table?table->get_column_schema(refs.at(i+1)):nullptr;
    if(!c || !c->is_ai_column()) {ret=OB_ERR_UNEXPECTED;break;}
    if(OB_FAIL(guard.get_database_schema(table->get_database_id(),db))) break;
    std::string sql="SELECT 1 FROM "+ident(text(db->get_database_name_str()))+"."+ident(text(table->get_table_name_str()))+" WHERE COALESCE("+ident(state_name(c->get_column_id()))+",0)<>1 LIMIT 1";
    ObISQLClient::ReadResult result;if(OB_FAIL(nested.conn()->execute_read(ObString(sql.size(),sql.data()),result))) break;
    if(!result.get_result()) {ret=OB_ERR_UNEXPECTED;break;}
    int next=result.get_result()->next();
    if(next==OB_SUCCESS) {ret=OB_AI_COLUMN_UNFINISHED;LOG_USER_ERROR(OB_AI_COLUMN_UNFINISHED,refs.at(i),refs.at(i+1));}
    else if(next!=OB_ITER_END) ret=next;
  }
  return nested.finish(ret);
}
}}
