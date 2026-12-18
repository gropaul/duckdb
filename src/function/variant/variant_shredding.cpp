#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/map_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/variant/variant_shredding.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"

namespace duckdb {

static void WriteShreddedPrimitive(UnifiedVariantVectorData &variant, Vector &result, const SelectionVector &sel,
                                   const SelectionVector &value_index_sel, const SelectionVector &result_sel,
                                   idx_t count, idx_t type_size) {
	auto result_data = FlatVector::GetDataMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		auto result_row = result_sel[i];
		auto value_index = value_index_sel[i];
		D_ASSERT(variant.RowIsValid(row));

		auto byte_offset = variant.GetByteOffset(row, value_index);
		auto &data = variant.GetData(row);
		auto value_ptr = data.GetData();
		auto result_offset = type_size * result_row;
		memcpy(result_data + result_offset, value_ptr + byte_offset, type_size);
	}
}

//! The value of an integer of any width, false if 'type_id' is not an integer
static bool TryDecodeInteger(UnifiedVariantVectorData &variant, idx_t row, uint32_t values_index,
                             VariantLogicalType type_id, hugeint_t &result) {
	auto ptr = const_data_ptr_cast(variant.GetData(row).GetData()) + variant.GetByteOffset(row, values_index);
	switch (type_id) {
	case VariantLogicalType::INT8:
		result = Load<int8_t>(ptr);
		return true;
	case VariantLogicalType::INT16:
		result = Load<int16_t>(ptr);
		return true;
	case VariantLogicalType::INT32:
		result = Load<int32_t>(ptr);
		return true;
	case VariantLogicalType::INT64:
		result = Load<int64_t>(ptr);
		return true;
	case VariantLogicalType::UINT8:
		result = Load<uint8_t>(ptr);
		return true;
	case VariantLogicalType::UINT16:
		result = Load<uint16_t>(ptr);
		return true;
	case VariantLogicalType::UINT32:
		result = Load<uint32_t>(ptr);
		return true;
	case VariantLogicalType::UINT64:
		result.upper = 0;
		result.lower = Load<uint64_t>(ptr);
		return true;
	default:
		return false;
	}
}

template <class T>
static void WriteShreddedInteger(UnifiedVariantVectorData &variant, Vector &result, const SelectionVector &sel,
                                 const SelectionVector &value_index_sel, const SelectionVector &result_sel,
                                 idx_t count) {
	auto result_data = FlatVector::GetDataMutable<T>(result);
	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		auto value_index = value_index_sel[i];
		hugeint_t value;
		if (!TryDecodeInteger(variant, row, value_index, variant.GetTypeId(row, value_index), value)) {
			throw InternalException("Shredded integer value is not an integer");
		}
		result_data[result_sel[i]] = Hugeint::Cast<T>(value);
	}
}

template <class T>
static void WriteShreddedDecimal(UnifiedVariantVectorData &variant, Vector &result, const SelectionVector &sel,
                                 const SelectionVector &value_index_sel, const SelectionVector &result_sel,
                                 idx_t count) {
	auto result_data = FlatVector::GetDataMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		auto result_row = result_sel[i];
		auto value_index = value_index_sel[i];
		D_ASSERT(variant.RowIsValid(row) && variant.GetTypeId(row, value_index) == VariantLogicalType::DECIMAL);

		auto decimal_data = VariantUtils::DecodeDecimalData(variant, row, value_index);
		D_ASSERT(decimal_data.width <= DecimalWidth<T>::max);
		auto result_offset = sizeof(T) * result_row;
		memcpy(result_data + result_offset, decimal_data.value_ptr, sizeof(T));
	}
}

#ifdef D_ASSERT_IS_ENABLED
static bool IsVariantStringType(VariantLogicalType type_id) {
	switch (type_id) {
	case VariantLogicalType::GEOMETRY:
	case VariantLogicalType::BITSTRING:
	case VariantLogicalType::BLOB:
	case VariantLogicalType::VARCHAR:
	case VariantLogicalType::BIGNUM:
		return true;
	default:
		return false;
	}
}
#endif

static void WriteShreddedString(UnifiedVariantVectorData &variant, Vector &result, const SelectionVector &sel,
                                const SelectionVector &value_index_sel, const SelectionVector &result_sel,
                                idx_t count) {
	auto result_data = FlatVector::ScatterWriter<string_t>(result);
	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		auto result_row = result_sel[i];
		auto value_index = value_index_sel[i];
		D_ASSERT(variant.RowIsValid(row) && IsVariantStringType(variant.GetTypeId(row, value_index)));

		auto string_data = VariantUtils::DecodeStringData(variant, row, value_index);
		result_data[result_row] = string_data;
	}
}

static void WriteShreddedBoolean(UnifiedVariantVectorData &variant, Vector &result, const SelectionVector &sel,
                                 const SelectionVector &value_index_sel, const SelectionVector &result_sel,
                                 idx_t count) {
	auto result_data = FlatVector::ScatterWriter<bool>(result);
	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		auto result_row = result_sel[i];
		auto value_index = value_index_sel[i];
		D_ASSERT(variant.RowIsValid(row));
		auto type_id = variant.GetTypeId(row, value_index);
		D_ASSERT(type_id == VariantLogicalType::BOOL_FALSE || type_id == VariantLogicalType::BOOL_TRUE);

		result_data[result_row] = type_id == VariantLogicalType::BOOL_TRUE;
	}
}

void VariantShredding::WriteTypedPrimitiveValues(UnifiedVariantVectorData &variant, Vector &result,
                                                 const SelectionVector &sel, const SelectionVector &value_index_sel,
                                                 const SelectionVector &result_sel, idx_t count) {
	auto &type = result.GetType();
	D_ASSERT(!type.IsNested());
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		WriteShreddedInteger<int8_t>(variant, result, sel, value_index_sel, result_sel, count);
		break;
	case LogicalTypeId::SMALLINT:
		WriteShreddedInteger<int16_t>(variant, result, sel, value_index_sel, result_sel, count);
		break;
	case LogicalTypeId::INTEGER:
		WriteShreddedInteger<int32_t>(variant, result, sel, value_index_sel, result_sel, count);
		break;
	case LogicalTypeId::BIGINT:
		WriteShreddedInteger<int64_t>(variant, result, sel, value_index_sel, result_sel, count);
		break;
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::UUID: {
		const auto physical_type = type.InternalType();
		WriteShreddedPrimitive(variant, result, sel, value_index_sel, result_sel, count, GetTypeIdSize(physical_type));
		break;
	}
	case LogicalTypeId::DECIMAL: {
		const auto physical_type = type.InternalType();
		switch (physical_type) {
		//! DECIMAL2 (doesn't exist in Parquet for some reason)
		case PhysicalType::INT16:
			WriteShreddedDecimal<int16_t>(variant, result, sel, value_index_sel, result_sel, count);
			break;
		//! DECIMAL4
		case PhysicalType::INT32:
			WriteShreddedDecimal<int32_t>(variant, result, sel, value_index_sel, result_sel, count);
			break;
		//! DECIMAL8
		case PhysicalType::INT64:
			WriteShreddedDecimal<int64_t>(variant, result, sel, value_index_sel, result_sel, count);
			break;
		//! DECIMAL16
		case PhysicalType::INT128:
			WriteShreddedDecimal<hugeint_t>(variant, result, sel, value_index_sel, result_sel, count);
			break;
		default:
			throw InvalidInputException("Can't shred on column of type '%s'", type.ToString());
		}
		break;
	}
	case LogicalTypeId::BLOB:
	case LogicalTypeId::BIGNUM:
	case LogicalTypeId::GEOMETRY:
	case LogicalTypeId::BIT:
	case LogicalTypeId::VARCHAR: {
		WriteShreddedString(variant, result, sel, value_index_sel, result_sel, count);
		break;
	}
	case LogicalTypeId::BOOLEAN:
		WriteShreddedBoolean(variant, result, sel, value_index_sel, result_sel, count);
		break;
	default:
		throw InvalidInputException("Can't shred on type: %s", type.ToString());
	}
}

void VariantShredding::WriteMissingField(Vector &vector, idx_t index) {
	FlatVector::GetDataMutable<uint32_t>(vector)[index] = 0;
}

void VariantShredding::WriteMissingFields(Vector &vector, idx_t count) {
	memset(FlatVector::GetDataMutable<uint32_t>(vector), 0, count * sizeof(uint32_t));
}

void VariantShredding::SetRowsInvalid(Vector &vector, idx_t count) {
	auto &validity = FlatVector::ValidityMutable(vector);
	validity.EnsureWritable();
	auto entries = validity.GetData();
	auto full_entries = count / ValidityMask::BITS_PER_VALUE;
	for (idx_t i = 0; i < full_entries; i++) {
		entries[i] = 0;
	}
	auto remaining_bits = count % ValidityMask::BITS_PER_VALUE;
	if (remaining_bits) {
		entries[full_entries] &= ~((validity_t(1) << remaining_bits) - 1);
	}
}

void VariantShredding::WriteTypedObjectValues(UnifiedVariantVectorData &variant, Vector &result,
                                              const VariantShreddingState &shredding_state) {
	auto &sel = shredding_state.shredded_sel;
	auto &value_index_sel = shredding_state.values_index_sel;
	auto &result_sel = shredding_state.result_sel;
	auto count = shredding_state.count;

	auto &type = result.GetType();
	D_ASSERT(type.id() == LogicalTypeId::STRUCT);

	auto &validity = FlatVector::ValidityMutable(result);
	(void)validity;

	auto &shredded_types = StructType::GetChildTypes(type);
	auto &shredded_fields = StructVector::GetEntries(result);
	D_ASSERT(shredded_types.size() == shredded_fields.size());
	const auto field_count = shredded_types.size();

	//! One pass over the children of every object, collecting the children whose key is a shredded field
	vector<idx_t> field_offsets(field_count + 1, 0);
	vector<idx_t> last_input_per_field(field_count, DConstants::INVALID_INDEX);
	vector<idx_t> match_fields;
	vector<idx_t> match_inputs;
	vector<uint32_t> match_values_indexes;
	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		//! When we're shredding an object, the top-level struct of it should always be valid
		D_ASSERT(validity.RowIsValid(result_sel[i]));
		auto value_index = value_index_sel[i];
		D_ASSERT(variant.GetTypeId(row, value_index) == VariantLogicalType::OBJECT);
		auto nested_data = VariantUtils::DecodeNestedData(variant, row, value_index);
		for (idx_t child_idx = 0; child_idx < nested_data.child_count; child_idx++) {
			auto children_index = nested_data.children_idx + child_idx;
			auto &key = variant.GetKey(row, variant.GetKeysIndex(row, children_index));
			auto field_idx = shredding_state.ShreddedFieldIndex(key);
			if (!field_idx.IsValid()) {
				continue;
			}
			auto field = field_idx.GetIndex();
			if (last_input_per_field[field] == i) {
				//! Duplicate key, the first occurrence wins
				continue;
			}
			last_input_per_field[field] = i;
			field_offsets[field + 1]++;
			match_fields.push_back(field);
			match_inputs.push_back(i);
			match_values_indexes.push_back(variant.GetValuesIndex(row, children_index));
		}
	}
	for (idx_t field = 0; field < field_count; field++) {
		field_offsets[field + 1] += field_offsets[field];
	}

	//! Group the matches by field, keeping input order within each field
	const auto match_count = field_offsets[field_count];
	SelectionVector child_row_sel(match_count);
	SelectionVector child_values_indexes(match_count);
	SelectionVector child_result_sel(match_count);
	vector<idx_t> child_inputs(match_count);
	auto write_offsets = field_offsets;
	for (idx_t match = 0; match < match_count; match++) {
		auto input = match_inputs[match];
		auto pos = write_offsets[match_fields[match]]++;
		child_row_sel[pos] = sel[input];
		child_values_indexes[pos] = match_values_indexes[match];
		child_result_sel[pos] = result_sel[input];
		child_inputs[pos] = input;
	}

	bool result_rows_are_prefix = true;
	for (idx_t i = 0; i < count && result_rows_are_prefix; i++) {
		result_rows_are_prefix = result_sel[i] == i;
	}

	for (idx_t field = 0; field < field_count; field++) {
		auto &child_vec = shredded_fields[field];
		D_ASSERT(child_vec.GetType() == shredded_types[field].second);
		auto field_start = field_offsets[field];
		auto found_count = field_offsets[field + 1] - field_start;

		if (found_count < count) {
			optional_ptr<Vector> typed_value_vector;
			optional_ptr<Vector> untyped_value_vector;
			if (child_vec.GetType().id() == LogicalTypeId::STRUCT) {
				// this is a STRUCT(typed_value .., [untyped_value UINT])
				auto &child_variant_vectors = StructVector::GetEntries(child_vec);
				if (typed_value_index < child_variant_vectors.size()) {
					typed_value_vector = child_variant_vectors[typed_value_index];
				}
				if (untyped_value_index < child_variant_vectors.size()) {
					untyped_value_vector = child_variant_vectors[untyped_value_index];
				}
			} else {
				// this is a primitive type
				typed_value_vector = child_vec;
			}

			if (!untyped_value_vector) {
				throw InternalException("Field is missing but untyped_value_index is not set");
			}
			auto typed_internal_type =
			    typed_value_vector ? typed_value_vector->GetType().InternalType() : PhysicalType::INVALID;
			//! SetNull on a STRUCT or ARRAY also has to reach its children, so those take the per-row path
			const bool typed_is_nested =
			    typed_internal_type == PhysicalType::STRUCT || typed_internal_type == PhysicalType::ARRAY;
			if (result_rows_are_prefix && !typed_is_nested) {
				//! Mark every row missing, then the found rows present again
				if (typed_value_vector) {
					SetRowsInvalid(*typed_value_vector, count);
				}
				WriteMissingFields(*untyped_value_vector, count);
				auto &untyped_validity = FlatVector::ValidityMutable(*untyped_value_vector);
				for (idx_t found_idx = 0; found_idx < found_count; found_idx++) {
					auto result_row = child_result_sel[field_start + found_idx];
					if (typed_value_vector) {
						FlatVector::ValidityMutable(*typed_value_vector).SetValid(result_row);
					}
					untyped_validity.SetValid(result_row);
				}
			} else {
				idx_t found_idx = 0;
				for (idx_t i = 0; i < count; i++) {
					if (found_idx < found_count && child_inputs[field_start + found_idx] == i) {
						found_idx++;
						continue;
					}
					if (typed_value_vector) {
						FlatVector::SetNull(*typed_value_vector, result_sel[i], true);
					}
					WriteMissingField(*untyped_value_vector, result_sel[i]);
				}
			}
		}

		if (found_count) {
			SelectionVector field_row_sel(child_row_sel.data() + field_start, found_count);
			SelectionVector field_values_indexes(child_values_indexes.data() + field_start, found_count);
			SelectionVector field_result_sel(child_result_sel.data() + field_start, found_count);
			WriteVariantValues(variant, child_vec, field_row_sel, field_values_indexes, field_result_sel, found_count);
		}
	}
}

void VariantShredding::WriteTypedArrayValues(UnifiedVariantVectorData &variant, Vector &result,
                                             const SelectionVector &sel, const SelectionVector &value_index_sel,
                                             const SelectionVector &result_sel, idx_t count) {
	auto nested_data = make_unsafe_uniq_array_uninitialized<VariantNestedData>(count);

	auto list_data = FlatVector::ScatterWriter<list_entry_t>(result);
	idx_t total_offset = 0;
	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		auto value_index = value_index_sel[i];
		auto result_row = result_sel[i];

		D_ASSERT(variant.GetTypeId(row, value_index) == VariantLogicalType::ARRAY);
		nested_data[i] = VariantUtils::DecodeNestedData(variant, row, value_index);

		list_entry_t list_entry;
		list_entry.length = nested_data[i].child_count;
		list_entry.offset = total_offset;
		list_data[result_row] = list_entry;

		total_offset += nested_data[i].child_count;
	}
	ListVector::Reserve(result, total_offset);
	ListVector::SetListSize(result, total_offset);

	SelectionVector child_sel;
	child_sel.Initialize(total_offset);

	SelectionVector child_value_index_sel;
	child_value_index_sel.Initialize(total_offset);

	SelectionVector child_result_sel;
	child_result_sel.Initialize(total_offset);

	for (idx_t i = 0; i < count; i++) {
		auto row = sel[i];
		auto result_row = result_sel[i];

		auto &array_data = nested_data[i];
		auto &entry = list_data[result_row];
		for (idx_t j = 0; j < entry.length; j++) {
			auto offset = entry.offset + j;
			child_sel[offset] = row;
			child_value_index_sel[offset] = variant.GetValuesIndex(row, array_data.children_idx + j);
			child_result_sel[offset] = NumericCast<uint32_t>(offset);
		}
	}

	auto &child_vector = ListVector::GetChildMutable(result);
	WriteVariantValues(variant, child_vector, child_sel, child_value_index_sel, child_result_sel, total_offset);
}

void VariantShredding::WriteTypedValues(UnifiedVariantVectorData &variant, Vector &result,
                                        const VariantShreddingState &shredding_state) {
	auto &type = result.GetType();
	D_ASSERT(type == shredding_state.type);
	auto &sel = shredding_state.shredded_sel;
	auto &value_index_sel = shredding_state.values_index_sel;
	auto &result_sel = shredding_state.result_sel;
	auto count = shredding_state.count;

	if (type.id() == LogicalTypeId::STRUCT) {
		//! Shredded OBJECT
		WriteTypedObjectValues(variant, result, shredding_state);
	} else if (type.id() == LogicalTypeId::LIST) {
		//! Shredded ARRAY
		WriteTypedArrayValues(variant, result, sel, value_index_sel, result_sel, count);
	} else {
		//! Primitive types
		WriteTypedPrimitiveValues(variant, result, sel, value_index_sel, result_sel, count);
	}
}

VariantShreddingState::VariantShreddingState(const LogicalType &type, idx_t total_count)
    : type(type), shredded_sel(total_count), values_index_sel(total_count), result_sel(total_count) {
	if (type.id() != LogicalTypeId::STRUCT) {
		return;
	}
	auto &child_types = StructType::GetChildTypes(type);
	for (idx_t i = 0; i < child_types.size(); i++) {
		auto &name = child_types[i].first.GetIdentifierName();
		shredded_field_indices.emplace(string_t(name.c_str(), NumericCast<uint32_t>(name.size())), i);
	}
}

bool VariantShreddingState::ValueIsShredded(UnifiedVariantVectorData &variant, idx_t row, uint32_t values_index) {
	auto type_id = variant.GetTypeId(row, values_index);
	if (!GetVariantTypes().count(type_id)) {
		return false;
	}
	if (type.IsIntegral() && type.InternalType() != PhysicalType::INT128 && type.InternalType() != PhysicalType::UINT128) {
		// an integer of another width is shredded if its value fits the shredded type
		hugeint_t value;
		if (!TryDecodeInteger(variant, row, values_index, type_id, value)) {
			return true;
		}
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			return value >= NumericLimits<int8_t>::Minimum() && value <= NumericLimits<int8_t>::Maximum();
		case LogicalTypeId::SMALLINT:
			return value >= NumericLimits<int16_t>::Minimum() && value <= NumericLimits<int16_t>::Maximum();
		case LogicalTypeId::INTEGER:
			return value >= NumericLimits<int32_t>::Minimum() && value <= NumericLimits<int32_t>::Maximum();
		case LogicalTypeId::BIGINT:
			return value >= NumericLimits<int64_t>::Minimum() && value <= NumericLimits<int64_t>::Maximum();
		default:
			// the unsigned types only accept their own variant type
			return true;
		}
	}
	if (type_id == VariantLogicalType::DECIMAL) {
		// the shredded column stores the unscaled value, so it only holds decimals of its scale that fit its width
		auto decimal_data = VariantUtils::DecodeDecimalData(variant, row, values_index);
		return type.InternalType() == decimal_data.GetPhysicalType() &&
		       decimal_data.scale == DecimalType::GetScale(type) && decimal_data.width <= DecimalType::GetWidth(type);
	}
	return true;
}

void VariantShreddingState::SetShredded(uint32_t row, uint32_t values_index, uint32_t result_idx) {
	shredded_sel[count] = row;
	values_index_sel[count] = values_index;
	result_sel[count] = result_idx;
	count++;
}

optional_idx VariantShreddingState::ShreddedFieldIndex(const string_t &key) const {
	auto entry = shredded_field_indices.find(key);
	if (entry == shredded_field_indices.end()) {
		return optional_idx();
	}
	return entry->second;
}

} // namespace duckdb
