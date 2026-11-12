/*
 * Copyright (c) 2025 OceanBase.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once
#include "sql/engine/expr/ob_expr.h"

namespace oceanbase
{
namespace sql
{

inline int normalize_json_extract_document_error(int ret)
{
  using common::OB_ERR_INVALID_TYPE_FOR_JSON;
  using common::OB_ERR_INVALID_JSON_TEXT_IN_PARAM;
  if (ret == common::OB_ERR_INVALID_TYPE_FOR_JSON) {
    LOG_USER_ERROR(OB_ERR_INVALID_TYPE_FOR_JSON, 1, "json_extract");
  } else if (ret != common::OB_ERR_INVALID_JSON_CHARSET) {
    ret = common::OB_ERR_INVALID_JSON_TEXT_IN_PARAM;
    LOG_USER_ERROR(OB_ERR_INVALID_JSON_TEXT_IN_PARAM);
  }
  return ret;
}

// These JSON functions always evaluate their document argument. Evaluate it
// as a batch before their scalar JSON logic so batch-aware children can merge
// requests, while paths and the remaining arguments retain their existing logic.
template <int document_error = common::OB_SUCCESS>
inline int eval_json_document_batch(const ObExpr &expr, ObEvalCtx &ctx,
                                   const ObBitVector &skip, const int64_t batch_size)
{
  int ret = common::OB_SUCCESS;
  const ObBitVector &evaluated = expr.get_evaluated_flags(ctx);
  bool has_active_row = false;
  for (int64_t i = 0; i < batch_size && !has_active_row; ++i) {
    has_active_row = !skip.at(i) && !evaluated.at(i);
  }
  if (has_active_row) {
    if (OB_FAIL(expr.args_[0]->eval_batch(ctx, skip, batch_size))) {
      if (document_error == common::OB_ERR_INVALID_JSON_TEXT_IN_PARAM) {
        ret = normalize_json_extract_document_error(ret);
      } else if (document_error != common::OB_SUCCESS) {
        ret = document_error;
      }
    } else {
      ret = expr_default_eval_batch_func(expr, ctx, skip, batch_size);
    }
  }
  return ret;
}

} // namespace sql
} // namespace oceanbase
