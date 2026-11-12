#pragma once
#include "sql/resolver/cmd/ob_cmd_stmt.h"
#include "sql/resolver/ob_stmt_resolver.h"
namespace oceanbase { namespace sql {
class ObExecContext;
class AiColumnRetryStmt : public ObCMDStmt {
public:
  AiColumnRetryStmt():ObCMDStmt(stmt::T_AI_COLUMN_RETRY),table_id_(0),column_id_(0) {}
  uint64_t table_id_,column_id_;
  common::ObString database_,table_,predicate_;
};
class ObAiColumnRetryResolver : public ObStmtResolver {
public:
  explicit ObAiColumnRetryResolver(ObResolverParams &params):ObStmtResolver(params) {}
  int resolve(const ParseNode &) override;
  int resolve_show(const ParseNode &,ObStmt *&);
};
class AiColumnRetryExecutor {
public: int execute(ObExecContext &,AiColumnRetryStmt &);
};
}}
