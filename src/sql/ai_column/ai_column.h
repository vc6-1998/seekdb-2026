#pragma once

#include <string>
#include <vector>
#include "lib/string/ob_string.h"
#include "lib/allocator/ob_allocator.h"
#include "lib/container/ob_se_array.h"

#include "query/parser/parse_node.h"
namespace oceanbase {
namespace common { class ObMySQLProxy; }
namespace share { namespace schema {
class ObSchemaGetterGuard; class ObColumnSchemaV2; class ObTableSchema; class AlterColumnSchema; class AlterTableSchema;
}}
namespace sql {
class ObSQLSessionInfo; class ObExecContext; class ObTableModifyOp;
class ObPhysicalPlan; class ObDMLStmt; class ObSqlSchemaGuard;
struct ObDMLBaseCtDef; struct ObDMLModifyRowNode;
struct AiColumnDefinition {
  std::string expr, model_sql, input_sql, config_sql, contract, result_type;
  std::vector<uint64_t> dependencies;
  uint64_t state_id=0, request_id=0, spec_id=0;
  int64_t max_retries=2;
  bool embedding=false;
  int load(const common::ObString &json, common::ObIAllocator &alloc);
  std::string dump() const;
};
class AiColumnSQL {
public:
  // Scoped to nested maintenance on this execution thread, never a session option
  // exposed to applications. Other workers/sessions cannot inherit it.
  class InternalGuard {
  public: InternalGuard(); ~InternalGuard();
  private: bool saved_;
  };
  static bool internal();
  static int resolve_definition(const ParseNode &, share::schema::ObColumnSchemaV2 &,
                                ObSQLSessionInfo &, share::schema::ObSchemaGetterGuard &, common::ObIAllocator &);
  static int prepare_table(share::schema::ObTableSchema &, common::ObIAllocator &);
  static int prepare_alter(share::schema::AlterColumnSchema &, const share::schema::ObTableSchema &,
                           share::schema::AlterTableSchema &, common::ObIAllocator &);
  static bool has_columns(ObExecContext &, uint64_t table_id);
  static int after_row(ObDMLModifyRowNode &);
  static int collect_strict_refs(const ObDMLStmt &, ObSqlSchemaGuard &,
                                common::ObIArray<uint64_t> &refs);
  static int check_strict(ObExecContext &, const common::ObIArray<uint64_t> &refs);
  static int retry(ObExecContext &, uint64_t table_id, uint64_t column_id,
                   const common::ObString &predicate);
  static int worker_round(common::ObMySQLProxy &);
  static std::string quote(const std::string &s);
  static std::string ident(const std::string &s);
  static std::string state_name(uint64_t id);
  static std::string request_name(uint64_t id);
  static std::string spec_name(uint64_t id);
};
}}
