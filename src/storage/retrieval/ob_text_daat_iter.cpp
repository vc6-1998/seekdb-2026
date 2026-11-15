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

#define USING_LOG_PREFIX STORAGE

#include "ob_text_daat_iter.h"

namespace oceanbase
{
namespace storage
{
int ObTextDaaTIter::init(const ObTextDaaTParam &param)
{
  int ret = OB_SUCCESS;
  if (OB_ISNULL(param.base_param_) || OB_ISNULL(param.dim_iters_) || OB_ISNULL(param.allocator_)
      || OB_ISNULL(param.relevance_collector_)) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_FAIL(ObSRDaaTIterImpl::init(*param.base_param_, *param.dim_iters_,
                                            *param.allocator_, *param.relevance_collector_))) {
  } else if (nullptr != param.base_param_->relevance_expr_
             && OB_FAIL(bm25_param_estimator_.init(param.bm25_param_est_ctx_))) {
  } else {
    mode_flag_ = param.mode_flag_;
    function_lookup_mode_ = param.function_lookup_mode_;
  }
  return ret;
}

void ObTextDaaTIter::reset()
{
  bm25_param_estimator_.reset();
  // this class can know the type of dim_iters_, but ObSRDaaTIterImpl maybe not
  if (OB_NOT_NULL(dim_iters_)) {
    for (int64_t i = 0; i < dim_iters_->count(); ++i) {
      static_cast<ObTextRetrievalDaaTTokenIter *>(dim_iters_->at(i))->reset();
    }
  }
  ObSRDaaTIterImpl::reset();
}

void ObTextDaaTIter::reuse(const bool switch_tablet)
{
  if ((OB_NOT_NULL(dim_iters_) && 0 == dim_iters_->count())) {
    // do nothing
  } else {
    bm25_param_estimator_.reuse(switch_tablet);
  }
  if (OB_NOT_NULL(dim_iters_)) {
    for (int64_t i = 0; i < dim_iters_->count(); ++i) {
      static_cast<ObTextRetrievalDaaTTokenIter *>(dim_iters_->at(i))->reuse();
    }
  }
  ObSRDaaTIterImpl::reuse(switch_tablet);
}

int ObTextDaaTIter::pre_process()
{
  int ret = OB_SUCCESS;
  if (dim_iters_->count() == 0) {
    ret = OB_ITER_END;
  } else if (nullptr != iter_param_->relevance_expr_) {
    if (OB_FAIL(bm25_param_estimator_.do_estimation(*iter_param_->eval_ctx_))) {
    }
  }
  return ret;
}

int ObTextDaaTIter::do_one_merge_round(int64_t &count)
{
  // A few membership-only streams can be merged without maintaining a sorted
  // container. Keep ranking, Boolean evaluation and function lookup unchanged.
  const int64_t dim_count = dim_iters_->count();
  if (nullptr != iter_param_->relevance_expr_ || function_lookup_mode_
      || mode_flag_ != sql::ObMatchAgainstMode::NATURAL_LANGUAGE_MODE
      || dim_count <= 0 || dim_count > ObSRSimpleMerger::USE_SIMPLE_MERGER_MAX_TABLE_CNT) {
    return ObSRDaaTIterImpl::do_one_merge_round(count);
  }

  int ret = OB_SUCCESS;
  ObISRDaaTDimIter *const *dim_iters = dim_iters_->get_data();
  const ObDatum **domain_ids = iter_domain_ids_.get_data();
  int64_t *next_idxes = next_round_iter_idxes_.get_data();
  // init/reuse schedules every stream. Later rounds advance only the streams
  // consumed by the preceding document; other head datums remain valid.
  for (int64_t i = 0; OB_SUCC(ret) && i < next_round_cnt_; ++i) {
    const int64_t idx = next_idxes[i];
    if (OB_ISNULL(dim_iters[idx])) {
      ret = OB_ERR_UNEXPECTED;
    } else if (OB_FAIL(dim_iters[idx]->get_next_row())) {
      if (OB_ITER_END == ret) {
        domain_ids[idx] = nullptr;
        ret = OB_SUCCESS;
      }
    } else if (OB_FAIL(dim_iters[idx]->get_curr_id(domain_ids[idx]))) {
    } else if (OB_ISNULL(domain_ids[idx])) {
      ret = OB_ERR_UNEXPECTED;
    }
  }

  ObSRMergeItem min_item;
  ObSRMergeItem item;
  const sql::ObDatumMeta &id_meta = iter_param_->id_proj_expr_->datum_meta_;
  const bool binary_ids = id_meta.type_ == ObVarcharType && id_meta.cs_type_ == CS_TYPE_BINARY;
  uint64_t matched_mask = 0;
  for (int64_t i = 0; OB_SUCC(ret) && i < dim_count; ++i) {
    if (nullptr != domain_ids[i]) {
      int64_t cmp = -1;
      item.iter_idx_ = i;
      if (min_item.iter_idx_ >= 0) {
        const ObDatum &left = *domain_ids[i];
        const ObDatum &right = *domain_ids[min_item.iter_idx_];
        // FTS-generated document IDs are fixed-width binary strings. Compare
        // the already-loaded heads directly; other ID types and lengths keep
        // the general comparator, including its NULL and collation semantics.
        if (binary_ids && !left.is_null() && !right.is_null()
            && left.len_ == 16 && right.len_ == 16) {
          cmp = MEMCMP(left.ptr_, right.ptr_, 16);
        } else if (OB_FAIL(merge_cmp_.cmp(item, min_item, cmp))) {
        }
      }
      if (OB_FAIL(ret)) {
      } else if (cmp < 0) {
        min_item.iter_idx_ = i;
        matched_mask = uint64_t(1) << i;
      } else if (cmp == 0) {
        matched_mask |= uint64_t(1) << i;
      }
    }
  }

  if (OB_SUCC(ret)) {
    next_round_cnt_ = 0;
    if (min_item.iter_idx_ < 0) {
      ret = OB_ITER_END;
    } else {
      const ObDatum &id_datum = *domain_ids[min_item.iter_idx_];
      const double *weights = nullptr == iter_param_->dim_weights_
          ? nullptr : iter_param_->dim_weights_->get_data();
      // Match the existing merger's ascending stream-index order for ties.
      for (int64_t i = 0; OB_SUCC(ret) && i < dim_count; ++i) {
        if (0 != (matched_mask & (uint64_t(1) << i))) {
          double score = 0.0;
          if (OB_FAIL(dim_iters[i]->get_curr_score(score))) {
          } else {
            if (nullptr != weights) {
              score = score * iter_param_->field_boost_ * weights[i];
            }
            if (OB_FAIL(relevance_collector_->collect_one_dim(i, score))) {
            } else {
              next_idxes[next_round_cnt_++] = i;
            }
          }
        }
      }
      double relevance = 0.0;
      bool need_project = false;
      if (OB_FAIL(ret)) {
      } else if (OB_FAIL(relevance_collector_->get_result(relevance, need_project))) {
      } else if (need_project && OB_FAIL(process_collected_row(id_datum, relevance))) {
      } else if (need_project && OB_FAIL(filter_on_demand(count, relevance, need_project))) {
      } else if (need_project && OB_FAIL(cache_result(count, id_datum, relevance))) {
      }
      // cache_result copies the ID before any contributing stream advances.
    }
  }
  return ret;
}

ObTextBMWIter::ObTextBMWIter()
  : ObSRBMWIterImpl(),
    bm25_param_estimator_() {}

void ObTextBMWIter::reuse(const bool switch_tablet)
{
  bm25_param_estimator_.reuse(switch_tablet);
  if (OB_NOT_NULL(dim_iters_)) {
    for (int64_t i = 0; i < dim_iters_->count(); ++i) {
      static_cast<ObTextRetrievalBlockMaxIter *>(dim_iters_->at(i))->reuse();
    }
  }
  ObSRBMWIterImpl::reuse(switch_tablet);
}

void ObTextBMWIter::reset()
{
  bm25_param_estimator_.reset();
  if (OB_NOT_NULL(dim_iters_)) {
    for (int64_t i = 0; i < dim_iters_->count(); ++i) {
      static_cast<ObTextRetrievalBlockMaxIter *>(dim_iters_->at(i))->reset();
    }
  }
  ObSRBMWIterImpl::reset();
}

int ObTextBMWIter::init(const ObTextDaaTParam &param)
{
  int ret = OB_SUCCESS;
  if (OB_ISNULL(param.base_param_) || OB_ISNULL(param.dim_iters_) || OB_ISNULL(param.allocator_)
      || OB_ISNULL(param.relevance_collector_)) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_FAIL(ObSRBMWIterImpl::init(*param.base_param_, *param.dim_iters_,
                                           *param.allocator_, *param.relevance_collector_))) {
  } else if (OB_FAIL(bm25_param_estimator_.init(param.bm25_param_est_ctx_))) {
  }
  return ret;
}

int ObTextBMWIter::get_next_rows(const int64_t capacity, int64_t &count)
{
  int ret = OB_SUCCESS;
  if (IS_NOT_INIT) {
    ret = OB_NOT_INIT;
  } else if (dim_iters_->count() == 0) {
    ret = OB_ITER_END;
  } else if (OB_FAIL(bm25_param_estimator_.do_estimation(*iter_param_->eval_ctx_))) {
  }

  if (FAILEDx(ObSRBMWIterImpl::get_next_rows(capacity, count))) {
    if (OB_UNLIKELY(OB_ITER_END != ret)) {
    }
  }
  return ret;
}

int ObTextBMWIter::init_before_wand_process()
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(!bm25_param_estimator_.is_estimated())) {
    ret = OB_ERR_UNEXPECTED;
  }

  for (int64_t i = 0; OB_SUCC(ret) && i < dim_iters_->count(); ++i) {
    ObTextRetrievalBlockMaxIter *block_max_iter = static_cast<ObTextRetrievalBlockMaxIter *>(dim_iters_->at(i));
    if (OB_FAIL(block_max_iter->init_block_max_iter(
        bm25_param_estimator_.get_total_doc_cnt(), bm25_param_estimator_.get_avg_doc_token_cnt()))) {
    }
  }
  return ret;
}

} // namespace storage
} // namespace oceanbase
