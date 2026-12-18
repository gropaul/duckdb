#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/map_vector.hpp"
#include "duckdb/common/vector/shredded_vector.hpp"
#include "duckdb/common/vector/variant_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"
#include "duckdb/function/scalar/variant_functions.hpp"
#include "duckdb/function/scalar/regexp.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/storage/statistics/struct_stats.hpp"

namespace duckdb {

VariantExtractBindData::VariantExtractBindData(const string &str) : FunctionData(), component(str) {
}
VariantExtractBindData::VariantExtractBindData(uint32_t index) : FunctionData() {
	if (index == 0) {
		throw BinderException("Extracting index 0 from VARIANT(ARRAY) is invalid, indexes are 1-based");
	}
	component = VariantPathComponent(index - 1);
}

unique_ptr<FunctionData> VariantExtractBindData::Copy() const {
	return make_uniq<VariantExtractBindData>(*this);
}

bool VariantExtractBindData::Equals(const FunctionData &other) const {
	auto &bind_data = other.Cast<VariantExtractBindData>();
	return component == bind_data.component;
}

static unique_ptr<BaseStatistics> VariantExtractPropagateStats(ClientContext &context, FunctionStatisticsInput &input) {
	auto &child_stats = input.child_stats;
	auto &bind_data = input.bind_data;

	auto &info = bind_data->Cast<VariantExtractBindData>();
	auto &variant_stats = child_stats[0];
	const bool is_shredded = VariantStats::IsShredded(variant_stats);
	if (!is_shredded) {
		return nullptr;
	}
	// only the extracted field of an object has to be fully shredded: a row without an object here extracts NULL
	auto &shredded_stats = VariantStats::GetShreddedStats(variant_stats);
	if (info.component.lookup_mode != VariantChildLookupMode::BY_KEY &&
	    !VariantShreddedStats::IsFullyShredded(shredded_stats)) {
		return nullptr;
	}
	auto found_stats = VariantShreddedStats::FindChildStats(shredded_stats, info.component);
	if (!found_stats || !VariantShreddedStats::IsFullyShredded(*found_stats)) {
		return nullptr;
	}

	auto result = VariantStats::WrapExtractedFieldAsVariant(variant_stats, *found_stats);
	result->SetHasNull();
	if (info.component.lookup_mode == VariantChildLookupMode::BY_INDEX) {
		// Element statistics do not account for NULLs from out-of-bounds array indexes.
		result->SetHasNull();
	}
	return result;
}

static unique_ptr<FunctionData> VariantExtractBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();

	if (arguments.size() != 2) {
		throw BinderException("'variant_extract' expects two arguments, VARIANT column and VARCHAR path");
	}
	const auto &path = *arguments[1];
	if (path.GetReturnType().id() != LogicalTypeId::VARCHAR && !path.GetReturnType().IsIntegral()) {
		throw BinderException(
		    "'variant_extract' expects the second argument to be of type VARCHAR or any integer type, not %s",
		    path.GetReturnType().ToString());
	}

	auto constant_arg = input.GetNonNullConstant(1);

	if (constant_arg.type().id() == LogicalTypeId::VARCHAR) {
		return make_uniq<VariantExtractBindData>(constant_arg.GetValue<string>());
	} else if (constant_arg.type().IsIntegral()) {
		return make_uniq<VariantExtractBindData>(constant_arg.GetValue<uint32_t>());
	} else {
		throw InternalException("Constant-folded argument was not of type VARCHAR or any integer type");
	}
}

static bool TryShreddedExtractRecursive(const Vector &input, const vector<VariantPathComponent> &components,
                                        Vector &result, idx_t count, idx_t path_index = 0) {
	if (path_index >= components.size()) {
		// reached the end of the path - shred
		if (input.GetType().IsNested()) {
			// we only support this for non-nested types for now
			return false;
		}
		// create the shredded vector with an empty unshredded part
		auto shredded_type = VariantUtils::ShreddedType(input.GetType());
		Vector shredded_vector(shredded_type, count);
		auto &top_shredded = StructVector::GetEntries(shredded_vector);
		// NULL out everything in the unshredded part
		auto &unshredded_child = top_shredded[0];
		for (auto &unshredded_entry : StructVector::GetEntries(unshredded_child)) {
			ConstantVector::SetNull(unshredded_entry, count_t(count));
		}
		ConstantVector::SetNull(unshredded_child, count_t(count));
		auto &shredded_child = top_shredded[1];
		shredded_child.Reference(input);

		FlatVector::SetSize(shredded_vector, count_t(count));
		result.Shred(shredded_vector, count);
		return true;
	}
	auto &component = components[path_index];
	if (component.lookup_mode != VariantChildLookupMode::BY_KEY) {
		// only by key supported
		return false;
	}
	if (input.GetType().id() != LogicalTypeId::STRUCT) {
		//! Not shredded on OBJECT, can't extract a key
		return false;
	}
	// first entry is "typed_value"
	auto &typed_entries = StructVector::GetEntries(input);
	if (typed_entries.empty()) {
		// An empty shredded STRUCT has no typed_value child.
		return false;
	}
	auto &typed_value = typed_entries[0];
	if (typed_value.GetType().id() != LogicalTypeId::STRUCT) {
		// A shredded wrapper can also contain a primitive or an array.
		return false;
	}

	// find the type in the struct type
	auto &child_types = StructType::GetChildTypes(typed_value.GetType());
	auto &child_entries = StructVector::GetEntries(typed_value);
	for (idx_t child_idx = 0; child_idx < child_types.size(); child_idx++) {
		auto &entry = child_types[child_idx];
		if (entry.first.GetIdentifierName() == component.key) {
			// key found - move onto next component
			return TryShreddedExtractRecursive(child_entries[child_idx], components, result, count, path_index + 1);
		}
	}
	// key not found - bail (FIXME: could we emit constant NULL here?)
	return false;
}

//! Clears the rows of 'mask' where 'vector' is NULL
static void AndValidity(const Vector &vector, idx_t count, ValidityMask &mask) {
	UnifiedVectorFormat format;
	vector.ToUnifiedFormat(count, format);
	if (!format.validity.CanHaveNull()) {
		return;
	}
	for (idx_t i = 0; i < count; i++) {
		if (!format.validity.RowIsValid(format.sel->get_index(i))) {
			mask.SetInvalid(i);
		}
	}
}

//! Extract a shredded key by referencing its column in the shredded part. An object is always stored in the
//! 'typed_value' of a shredded object (so its leftover never holds a shredded key), so a row whose 'typed_value'
//! along the path is NULL does not hold an object there, and the key extracts to NULL. The unshredded part is kept
//! for the rows whose value of the key did not fit the shredded type.
static bool TryPartiallyShreddedExtract(const Vector &variant_vec, const vector<VariantPathComponent> &components,
                                        Vector &result, idx_t count) {
	auto &unshredded = ShreddedVector::GetUnshreddedVector(variant_vec);
	reference<const Vector> node(ShreddedVector::GetShreddedVector(variant_vec));
	ValidityMask validity(count);
	for (auto &component : components) {
		if (component.lookup_mode != VariantChildLookupMode::BY_KEY) {
			return false;
		}
		auto &node_type = node.get().GetType();
		if (node_type.id() != LogicalTypeId::STRUCT || node.get().GetVectorType() == VectorType::DICTIONARY_VECTOR) {
			return false;
		}
		auto &node_children = StructType::GetChildTypes(node_type);
		if (node_children.empty() || node_children[0].first.GetIdentifierName() != "typed_value") {
			return false;
		}
		auto &entries = StructVector::GetEntries(node.get());
		auto &typed_value = entries[0];
		if (typed_value.GetType().id() != LogicalTypeId::STRUCT ||
		    typed_value.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
			return false;
		}
		AndValidity(node.get(), count, validity);
		AndValidity(typed_value, count, validity);
		auto &field_types = StructType::GetChildTypes(typed_value.GetType());
		auto &field_entries = StructVector::GetEntries(typed_value);
		optional_idx field_idx;
		for (idx_t i = 0; i < field_types.size(); i++) {
			if (field_types[i].first.GetIdentifierName() == component.key) {
				field_idx = i;
				break;
			}
		}
		if (!field_idx.IsValid()) {
			return false;
		}
		node = field_entries[field_idx.GetIndex()];
	}
	// the leaf is a primitive, or a primitive 'typed_value' next to an 'untyped_value_index'
	auto &leaf_type = node.get().GetType();
	if (node.get().GetVectorType() == VectorType::DICTIONARY_VECTOR) {
		return false;
	}
	const bool struct_leaf = leaf_type.id() == LogicalTypeId::STRUCT;
	if (struct_leaf) {
		auto &leaf_children = StructType::GetChildTypes(leaf_type);
		if (leaf_children.empty() || leaf_children[0].first.GetIdentifierName() != "typed_value" ||
		    leaf_children[0].second.IsNested()) {
			return false;
		}
	} else if (leaf_type.IsNested()) {
		return false;
	}
	AndValidity(node.get(), count, validity);

	child_list_t<LogicalType> shredded_children;
	shredded_children.emplace_back("unshredded", unshredded.GetType());
	shredded_children.emplace_back("shredded", leaf_type);
	Vector shredded_vector(LogicalType::STRUCT(std::move(shredded_children)), count);
	auto &shredded_entries = StructVector::GetEntries(shredded_vector);
	shredded_entries[0].Reference(unshredded);
	auto &leaf = shredded_entries[1];
	if (!struct_leaf) {
		if (validity.CanHaveNull()) {
			// copy, so that the NULLs of the ancestors do not change the input
			VectorOperations::Copy(node.get(), leaf, count, 0, 0);
			leaf.Flatten();
			auto &leaf_validity = FlatVector::ValidityMutable(leaf);
			for (idx_t i = 0; i < count; i++) {
				if (!validity.RowIsValid(i)) {
					leaf_validity.SetInvalid(i);
				}
			}
		} else {
			leaf.Reference(node.get());
		}
	} else {
		auto &leaf_entries = StructVector::GetEntries(node.get());
		for (idx_t i = 0; i < leaf_entries.size(); i++) {
			StructVector::GetEntries(leaf)[i].Reference(leaf_entries[i]);
		}
		auto &leaf_validity = FlatVector::ValidityMutable(leaf);
		for (idx_t i = 0; i < count; i++) {
			if (!validity.RowIsValid(i)) {
				leaf_validity.SetInvalid(i);
			}
		}
		if (leaf_entries.size() > 1) {
			// a leftover VARIANT NULL extracts to a SQL NULL, like in the unshredded path
			UnifiedVectorFormat typed_format;
			UnifiedVectorFormat untyped_format;
			leaf_entries[0].ToUnifiedFormat(count, typed_format);
			leaf_entries[1].ToUnifiedFormat(count, untyped_format);
			RecursiveUnifiedVectorFormat unshredded_format;
			Vector::RecursiveToUnifiedFormat(unshredded, unshredded_format);
			UnifiedVariantVectorData variant(unshredded_format);
			auto untyped_data = UnifiedVectorFormat::GetData<uint32_t>(untyped_format);
			for (idx_t i = 0; i < count; i++) {
				if (!leaf_validity.RowIsValid(i) || typed_format.validity.RowIsValid(typed_format.sel->get_index(i))) {
					continue;
				}
				auto untyped_idx = untyped_format.sel->get_index(i);
				if (!untyped_format.validity.RowIsValid(untyped_idx) || untyped_data[untyped_idx] == 0 ||
				    variant.GetTypeId(i, untyped_data[untyped_idx] - 1) == VariantLogicalType::VARIANT_NULL) {
					leaf_validity.SetInvalid(i);
				}
			}
		}
	}
	FlatVector::SetSize(shredded_vector, count_t(count));
	result.Shred(shredded_vector, count);
	return true;
}

static bool TryFromShreddedExtract(const Vector &variant_vec, const vector<VariantPathComponent> &components,
                                   Vector &result, idx_t count) {
	if (variant_vec.GetVectorType() != VectorType::SHREDDED_VECTOR) {
		// input vector is not shredded
		return false;
	}
	if (TryPartiallyShreddedExtract(variant_vec, components, result, count)) {
		return true;
	}
	if (!ShreddedVector::IsFullyShredded(variant_vec)) {
		return false;
	}
	auto &shredded_vec = ShreddedVector::GetShreddedVector(variant_vec);
	return TryShreddedExtractRecursive(shredded_vec, components, result, count);
}

void VariantUtils::VariantExtract(const Vector &variant_vec, const vector<VariantPathComponent> &components,
                                  Vector &result, idx_t count) {
	if (TryFromShreddedExtract(variant_vec, components, result, count)) {
		return;
	}

	RecursiveUnifiedVectorFormat source_format;
	Vector::RecursiveToUnifiedFormat(variant_vec, source_format);

	UnifiedVariantVectorData variant(source_format);

	//! Extract always starts by looking at value_index 0
	SelectionVector value_index_sel;
	value_index_sel.Initialize(count);

	SelectionVector new_value_index_sel;
	new_value_index_sel.Initialize(count);

	for (idx_t i = 0; i < count; i++) {
		value_index_sel[i] = 0;
	}

	const auto owned_nested_data = make_unsafe_uniq_array_uninitialized<VariantNestedData>(count);
	array_ptr nested_data(owned_nested_data.get(), count);

	//! Perform the extract
	ValidityMask validity(count);
	for (idx_t i = 0; i < components.size(); i++) {
		auto &component = components[i];
		auto &input_indices = i % 2 == 0 ? value_index_sel : new_value_index_sel;
		auto &output_indices = i % 2 == 0 ? new_value_index_sel : value_index_sel;

		auto expected_type = component.lookup_mode == VariantChildLookupMode::BY_INDEX ? VariantLogicalType::ARRAY
		                                                                               : VariantLogicalType::OBJECT;

		(void)VariantUtils::CollectNestedData(variant, expected_type, input_indices, count, optional_idx(), 0,
		                                      nested_data, validity);
		//! Look up the value_index of the child we're extracting
		ValidityMask lookup_validity(count);
		VariantUtils::FindChildValues(variant, component, nullptr, output_indices, lookup_validity, nested_data,
		                              validity, count);

		for (idx_t j = 0; j < count; j++) {
			if (!validity.RowIsValid(j)) {
				continue;
			}
			if (lookup_validity.CanHaveNull() && !lookup_validity.RowIsValid(j)) {
				//! No child could be extracted, set to NULL
				validity.SetInvalid(j);
				continue;
			}
			//! Get the index into 'values'
			auto type_id = variant.GetTypeId(j, output_indices[j]);
			if (type_id == VariantLogicalType::VARIANT_NULL) {
				validity.SetInvalid(j);
			}
		}
	}

	//! We reference the input, creating a dictionary over the 'values' list entry to remap what value_index 0 points
	//! to. This way we can perform a zero-copy extract on the variant column (when there are no nulls). The following
	//! code looks complicated but is necessary to avoid modifying the 'input'

	auto &values = UnifiedVariantVector::GetValues(source_format);
	auto values_data = values.GetData<list_entry_t>(values);
	auto &raw_values = VariantVector::GetValues(variant_vec);
	auto values_list_size = ListVector::GetListSize(raw_values);

	//! Create a new Variant that references the existing data of the input Variant
	result.Initialize(VectorDataInitialization::UNINITIALIZED, count);
	VariantVector::GetKeys(result).Reference(VariantVector::GetKeys(variant_vec));
	VariantVector::GetChildren(result).Reference(VariantVector::GetChildren(variant_vec));
	VariantVector::GetData(result).Reference(VariantVector::GetData(variant_vec));

	//! Copy the existing 'values' list entry data
	auto &result_values = VariantVector::GetValues(result);
	result_values.Initialize(VectorDataInitialization::UNINITIALIZED, count);
	ListVector::Reserve(result_values, values_list_size);
	ListVector::SetListSize(result_values, values_list_size);
	auto result_data = FlatVector::Writer<list_entry_t>(result_values, count);
	for (idx_t i = 0; i < count; i++) {
		if (!validity.RowIsValid(i)) {
			result_data.WriteNull();
			continue;
		}
		result_data.WriteValue(values_data[values.sel->get_index(i)]);
	}

	auto &result_indices = components.size() % 2 == 0 ? value_index_sel : new_value_index_sel;

	//! Prepare the selection vector to remap index 0 of each row
	auto new_sel = SelectionVector::Incremental(values_list_size);
	for (idx_t i = 0; i < count; i++) {
		if (!validity.RowIsValid(i)) {
			continue;
		}
		auto &list_entry = values_data[values.sel->get_index(i)];
		new_sel.set_index(list_entry.offset, list_entry.offset + result_indices[i]);
	}

	auto &result_type_id = VariantVector::GetValuesTypeId(result);
	auto &result_byte_offset = VariantVector::GetValuesByteOffset(result);

	result_type_id.Slice(VariantVector::GetValuesTypeId(variant_vec), new_sel, values_list_size);
	result_byte_offset.Slice(VariantVector::GetValuesByteOffset(variant_vec), new_sel, values_list_size);

	if (validity.CanHaveNull()) {
		//! Create a copy of the vector, because we used Reference before, and we now need to adjust the data
		//! Which is a problem if we're still sharing the memory with 'input'
		Vector other(result.GetType(), count);
		VectorOperations::Copy(result, other, count, 0, 0);
		result.Reference(other);

		for (idx_t i = 0; i < count; i++) {
			if (!validity.RowIsValid(i)) {
				FlatVector::SetNull(result, i, true);
			}
		}
	}
	FlatVector::SetSize(result, count_t(count));
}

//! FIXME: it could make sense to allow a third argument: 'default'
//! This can currently be achieved with COALESCE(TRY(<extract method>), 'default')
static void VariantExtractFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto count = input.size();

	D_ASSERT(input.ColumnCount() == 2);
	const auto &variant_vec = input.data[0];
	D_ASSERT(variant_vec.GetType() == LogicalType::VARIANT());

	const auto &path = input.data[1];
	D_ASSERT(path.GetVectorType() == VectorType::CONSTANT_VECTOR);
	(void)path;

	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<VariantExtractBindData>();
	VariantUtils::VariantExtract(variant_vec, {info.component}, result, count);
}

ScalarFunctionSet VariantExtractFun::GetFunctions() {
	auto variant_type = LogicalType::VARIANT();

	ScalarFunctionSet fun_set;
	ScalarFunction variant_extract("variant_extract", {}, variant_type, VariantExtractFunction, VariantExtractBind,
	                               VariantExtractPropagateStats);

	variant_extract.GetSignature().AddParameter("input_variant", variant_type);
	variant_extract.GetSignature().AddParameter("field", LogicalType::VARCHAR);
	fun_set.AddFunction(variant_extract);

	variant_extract.GetSignature().GetParameter(1).SetType(LogicalType::UINTEGER);
	variant_extract.GetSignature().GetParameter(1).SetName("index");
	fun_set.AddFunction(variant_extract);
	return fun_set;
}

} // namespace duckdb
