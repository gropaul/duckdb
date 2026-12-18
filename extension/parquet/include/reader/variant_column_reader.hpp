//===----------------------------------------------------------------------===//
//                         DuckDB
//
// reader/variant_column_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "column_reader.hpp"
#include "reader/templated_column_reader.hpp"
#include "duckdb/common/types/data_chunk.hpp"

namespace duckdb {

class VariantColumnReader : public ColumnReader {
public:
	static constexpr const PhysicalType TYPE = PhysicalType::STRUCT;

public:
	VariantColumnReader(ClientContext &context, const ParquetReader &reader, const ParquetColumnSchema &schema,
	                    vector<unique_ptr<ColumnReader>> child_readers_p);
	VariantColumnReader(ClientContext &context, const ParquetReader &reader, const ParquetColumnSchema &schema,
	                    vector<unique_ptr<ColumnReader>> child_readers_p, const struct ColumnIndex &index);

	ClientContext &context;
	//! Optional: ColumnIndex used when pushing down extract to the scan
	const struct ColumnIndex index;
	//! Optional: Extract path distilled from 'index' (if set)
	const vector<VariantPathComponent> extract_path;
	vector<unique_ptr<ColumnReader>> child_readers;
	//! Optional: the schema pruned to the extracted path, which this reader reads
	unique_ptr<ParquetColumnSchema> owned_schema;
	//! The number of levels along the extract path whose 'typed_value' holds the extracted key: their 'value' is
	//! an object residual that cannot contain it whenever the 'typed_value' is set
	idx_t residual_levels = 0;

public:
	ColumnReader &GetChildReader(idx_t child_idx);

	void InitializeRead(idx_t row_group_idx_p, idx_t row_group_num_rows, const vector<ColumnChunk> &columns,
	                    TProtocol &protocol_p) override;

	idx_t Read(ColumnReaderInput &input, Vector &result) override;

	unique_ptr<BaseStatistics> Stats(idx_t row_group_idx_p, const vector<ColumnChunk> &columns) override;

	void Skip(idx_t num_values) override;
	idx_t GroupRowsAvailable() override;
	void Convert(Vector &metadata, Vector &group, Vector &result, idx_t count);
	static void DropResiduals(Vector &group, idx_t levels, idx_t count);
	void PrepareChunk(DataChunk &chunk, idx_t &capacity, const vector<LogicalType> &types, idx_t count);
	void GatherColumnChunks(unordered_set<idx_t> &column_chunks) override;
	void RegisterPrefetch(ThriftFileTransport &transport, bool allow_merge) override;
	void InitializePageIndex(const ParquetRowGroupPageIndex &page_index) override;
	static bool TypedValueLayoutToType(const LogicalType &typed_value, LogicalType &logical_type);

protected:
	idx_t metadata_reader_idx;
	idx_t value_reader_idx;

	DataChunk intermediate_chunk;
	idx_t intermediate_capacity = 0;

	DataChunk shredded_chunk;
	idx_t shredded_capacity = 0;
};

} // namespace duckdb
