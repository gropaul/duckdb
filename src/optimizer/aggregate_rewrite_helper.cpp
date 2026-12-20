#include "duckdb/optimizer/aggregate_rewrite_helper.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

optional_idx AggregateRewriteHelper::GetDirectReferenceIndex(const Expression &expression, LogicalOperator &input) {
	auto bindings = input.GetColumnBindings();
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto index = expression.Cast<BoundReferenceExpression>().Index();
		return index < bindings.size() ? optional_idx(index) : optional_idx();
	}
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return optional_idx();
	}
	auto binding = expression.Cast<BoundColumnRefExpression>().Binding();
	for (idx_t index = 0; index < bindings.size(); index++) {
		if (bindings[index] == binding) {
			return optional_idx(index);
		}
	}
	return optional_idx();
}

vector<Identifier> AggregateRewriteHelper::GenerateColumnNames(const string &prefix, idx_t column_count) {
	vector<Identifier> result;
	result.reserve(column_count);
	for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
		result.emplace_back(StringUtil::Format("%s_%llu", prefix, col_idx));
	}
	return result;
}

static void RebindExpression(unique_ptr<Expression> &expr, const column_binding_map_t<ColumnBinding> &replacement_map) {
	if (!expr || replacement_map.empty()) {
		return;
	}
	ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
	    expr, [&](BoundColumnRefExpression &colref, unique_ptr<Expression> &) {
		    auto entry = replacement_map.find(colref.Binding());
		    if (entry != replacement_map.end()) {
			    colref.BindingMutable() = entry->second;
		    }
	    });
}

unique_ptr<Expression>
AggregateRewriteHelper::CopyAndRebind(const Expression &expr,
                                      const column_binding_map_t<ColumnBinding> &replacement_map) {
	auto result = expr.Copy();
	RebindExpression(result, replacement_map);
	return result;
}

//! Whether the expression computes something from a VARIANT or nested column, e.g. a field extract
static bool ComputesFromNestedColumn(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	bool result = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &colref) {
		auto &type = colref.GetReturnType();
		result = result || type.id() == LogicalTypeId::VARIANT || type.IsNested();
	});
	return result;
}

static bool ShouldStage(const unique_ptr<Expression> &expr, bool stage_nested_inputs) {
	if (!expr || expr->IsFoldable()) {
		return false;
	}
	return expr->IsVolatile() || (stage_nested_inputs && ComputesFromNestedColumn(*expr));
}

//! Calls the callback for every group and every aggregate child, ORDER BY expression and filter
template <class CALLBACK>
static void ForEachAggregateInput(LogicalAggregate &aggr, CALLBACK &&callback) {
	for (auto &group : aggr.groups) {
		callback(group);
	}
	for (auto &expr : aggr.expressions) {
		auto &aggregate = expr->Cast<BoundAggregateExpression>();
		for (auto &child_expr : aggregate.GetChildrenMutable()) {
			callback(child_expr);
		}
		if (aggregate.GetOrderBys()) {
			for (auto &order : aggregate.GetOrderBysMutable()->orders) {
				callback(order.expression);
			}
		}
		callback(aggregate.GetFilterMutable());
	}
}

void AggregateRewriteHelper::StageAggregateInputs(Optimizer &optimizer, LogicalAggregate &aggr,
                                                  unique_ptr<LogicalOperator> &child, bool stage_nested_inputs) {
	bool has_staged_input = false;
	ForEachAggregateInput(aggr, [&](unique_ptr<Expression> &expr) {
		has_staged_input = has_staged_input || ShouldStage(expr, stage_nested_inputs);
	});
	if (!has_staged_input) {
		return;
	}

	auto child_bindings = child->GetColumnBindings();
	auto projection_index = optimizer.binder.GenerateTableIndex();
	auto projection = LogicalProjection::CreateIdentity(projection_index, std::move(child));
	auto &expressions = projection->expressions;
	const auto identity_count = expressions.size();

	ForEachAggregateInput(aggr, [&](unique_ptr<Expression> &expr) {
		if (!ShouldStage(expr, stage_nested_inputs)) {
			return;
		}
		// equal non-volatile inputs share one staged column
		idx_t column_index = expressions.size();
		if (!expr->IsVolatile()) {
			for (idx_t i = identity_count; i < expressions.size(); i++) {
				if (!expressions[i]->IsVolatile() && expressions[i]->Equals(*expr)) {
					column_index = i;
					break;
				}
			}
		}
		auto return_type = expr->GetReturnType();
		if (column_index == expressions.size()) {
			expressions.push_back(std::move(expr));
		}
		expr = make_uniq<BoundColumnRefExpression>(return_type,
		                                           ColumnBinding(projection_index, ProjectionIndex(column_index)));
	});

	// the remaining references to the child go through the identity columns
	column_binding_map_t<ColumnBinding> projection_replacements;
	for (idx_t col_idx = 0; col_idx < child_bindings.size(); col_idx++) {
		projection_replacements[child_bindings[col_idx]] = ColumnBinding(projection_index, ProjectionIndex(col_idx));
	}
	for (auto &group : aggr.groups) {
		RebindExpression(group, projection_replacements);
	}
	for (auto &expr : aggr.expressions) {
		RebindExpression(expr, projection_replacements);
	}
	child = std::move(projection);
}

unique_ptr<LogicalOperator> AggregateRewriteHelper::CreateCTERef(Optimizer &optimizer, TableIndex cte_index,
                                                                 const vector<LogicalType> &input_types,
                                                                 const vector<Identifier> &input_names,
                                                                 const vector<ColumnBinding> &input_bindings,
                                                                 column_binding_map_t<ColumnBinding> &replacement_map) {
	auto cte_ref_index = optimizer.binder.GenerateTableIndex();
	for (idx_t col_idx = 0; col_idx < input_bindings.size(); col_idx++) {
		replacement_map[input_bindings[col_idx]] = ColumnBinding(cte_ref_index, ProjectionIndex(col_idx));
	}
	return make_uniq<LogicalCTERef>(cte_ref_index, cte_index, input_types, input_names);
}

} // namespace duckdb
