mod wire_guard;

use parquet::basic::LogicalType;
use parquet::file::metadata::{
    ParquetMetaData, ParquetMetaDataOptions, ParquetMetaDataReader, ParquetMetaDataWriter,
};
use rustler::types::binary::{Binary, OwnedBinary};
use rustler::{Env, NifMap, ResourceArc};
use std::io::{self, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use wire_guard::{MAX_FOOTER_BYTES, Preflight, validate_footer};

struct MetadataResource {
    metadata: ParquetMetaData,
    original_footer: Vec<u8>,
    summary: MetadataSummary,
}

#[rustler::resource_impl]
impl rustler::Resource for MetadataResource {}

#[derive(Clone, NifMap)]
struct MetadataSummary {
    version: i32,
    num_rows: i64,
    schema_elements: usize,
    leaf_columns: usize,
    row_groups: usize,
    column_chunks: usize,
    key_value_entries: usize,
    has_created_by: bool,
    has_column_orders: bool,
    variant_logical_types: usize,
    geometry_logical_types: usize,
    geography_logical_types: usize,
    geo_statistics_columns: usize,
    size_statistics_columns: usize,
    bloom_filter_length_columns: usize,
    encoding_statistics_columns: usize,
    input_bytes: usize,
    estimated_metadata_bytes: usize,
    wire_collection_items: usize,
    wire_max_depth: usize,
    schema_depth: usize,
}

#[rustler::nif(schedule = "DirtyCpu")]
fn decode_metadata_unchecked_dirty(
    input: Binary<'_>,
) -> Result<ResourceArc<MetadataResource>, String> {
    decode_resource(input.as_slice()).map(ResourceArc::new)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn metadata_summary_dirty(resource: ResourceArc<MetadataResource>) -> MetadataSummary {
    resource.summary.clone()
}

#[rustler::nif(schedule = "DirtyCpu")]
fn copy_original_dirty<'a>(
    env: Env<'a>,
    resource: ResourceArc<MetadataResource>,
) -> Result<Binary<'a>, String> {
    copy_to_binary(env, &resource.original_footer)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn encode_canonical_dirty<'a>(
    env: Env<'a>,
    resource: ResourceArc<MetadataResource>,
) -> Result<Binary<'a>, String> {
    let output = encode_arrow(&resource.metadata)?;
    copy_to_binary(env, &output)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn decode_and_copy_original_unchecked_dirty<'a>(
    env: Env<'a>,
    input: Binary<'a>,
) -> Result<Binary<'a>, String> {
    let (_metadata, _preflight) = decode_metadata(input.as_slice())?;
    copy_to_binary(env, input.as_slice())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn decode_and_encode_canonical_unchecked_dirty<'a>(
    env: Env<'a>,
    input: Binary<'a>,
) -> Result<Binary<'a>, String> {
    let (metadata, _preflight) = decode_metadata(input.as_slice())?;
    let output = encode_arrow(&metadata)?;
    copy_to_binary(env, &output)
}

fn decode_resource(input: &[u8]) -> Result<MetadataResource, String> {
    let (metadata, preflight) = decode_metadata(input)?;
    let summary = summarize(&metadata, input.len(), preflight);
    let mut original_footer = Vec::new();
    original_footer
        .try_reserve_exact(input.len())
        .map_err(|_| "could not reserve original footer buffer".to_owned())?;
    original_footer.extend_from_slice(input);

    Ok(MetadataResource {
        metadata,
        original_footer,
        summary,
    })
}

fn decode_metadata(input: &[u8]) -> Result<(ParquetMetaData, Preflight), String> {
    let preflight = validate_footer(input)?;
    let metadata = decode_arrow(input)?;
    Ok((metadata, preflight))
}

fn decode_arrow(input: &[u8]) -> Result<ParquetMetaData, String> {
    // Arrow's default entry point condenses PageEncodingStats to a bitmask,
    // which its public writer intentionally cannot serialize. This sibling API
    // uses the same decoder while retaining that current wire field.
    let options = ParquetMetaDataOptions::new().with_encoding_stats_as_mask(false);
    catch_panic(|| {
        ParquetMetaDataReader::decode_metadata_with_options(input, Some(&options))
            .map_err(|error| error.to_string())
    })?
}

fn encode_arrow(metadata: &ParquetMetaData) -> Result<Vec<u8>, String> {
    let mut framed = CappedWriter::new(MAX_FOOTER_BYTES + 8)?;
    catch_panic(AssertUnwindSafe(|| {
        ParquetMetaDataWriter::new(&mut framed, metadata)
            .finish()
            .map_err(|error| error.to_string())
    }))??;

    let mut framed = framed.into_inner();
    if framed.len() < 8 || &framed[framed.len() - 4..] != b"PAR1" {
        return Err("Arrow metadata writer returned an invalid footer frame".to_owned());
    }
    let length_offset = framed.len() - 8;
    let metadata_len = u32::from_le_bytes(
        framed[length_offset..length_offset + 4]
            .try_into()
            .map_err(|_| "Arrow metadata length trailer is invalid".to_owned())?,
    ) as usize;
    let metadata_start = length_offset
        .checked_sub(metadata_len)
        .ok_or_else(|| "Arrow metadata length exceeds encoded frame".to_owned())?;
    if metadata_start != 0 {
        return Err("Arrow emitted out-of-band index data for a footer-only resource".to_owned());
    }
    framed.truncate(metadata_len);
    Ok(framed)
}

fn summarize(
    metadata: &ParquetMetaData,
    input_bytes: usize,
    preflight: Preflight,
) -> MetadataSummary {
    let file = metadata.file_metadata();
    let mut schema_elements = 0usize;
    let mut variant_logical_types = 0usize;
    let mut geometry_logical_types = 0usize;
    let mut geography_logical_types = 0usize;
    let mut stack = vec![file.schema()];
    while let Some(node) = stack.pop() {
        schema_elements += 1;
        match node.get_basic_info().logical_type_ref() {
            Some(LogicalType::Variant(_)) => variant_logical_types += 1,
            Some(LogicalType::Geometry(_)) => geometry_logical_types += 1,
            Some(LogicalType::Geography(_)) => geography_logical_types += 1,
            _ => {}
        }
        if node.is_group() {
            stack.extend(node.get_fields().iter().map(|child| child.as_ref()));
        }
    }

    let mut column_chunks = 0usize;
    let mut geo_statistics_columns = 0usize;
    let mut size_statistics_columns = 0usize;
    let mut bloom_filter_length_columns = 0usize;
    let mut encoding_statistics_columns = 0usize;
    for row_group in metadata.row_groups() {
        for column in row_group.columns() {
            column_chunks += 1;
            geo_statistics_columns += usize::from(column.geo_statistics().is_some());
            size_statistics_columns += usize::from(
                column.unencoded_byte_array_data_bytes().is_some()
                    || column.repetition_level_histogram().is_some()
                    || column.definition_level_histogram().is_some(),
            );
            bloom_filter_length_columns += usize::from(column.bloom_filter_length().is_some());
            encoding_statistics_columns += usize::from(column.page_encoding_stats().is_some());
        }
    }

    debug_assert_eq!(schema_elements, preflight.schema_elements);
    MetadataSummary {
        version: file.version(),
        num_rows: file.num_rows(),
        schema_elements,
        leaf_columns: file.schema_descr().num_columns(),
        row_groups: metadata.num_row_groups(),
        column_chunks,
        key_value_entries: file.key_value_metadata().map_or(0, Vec::len),
        has_created_by: file.created_by().is_some(),
        has_column_orders: file.column_orders().is_some(),
        variant_logical_types,
        geometry_logical_types,
        geography_logical_types,
        geo_statistics_columns,
        size_statistics_columns,
        bloom_filter_length_columns,
        encoding_statistics_columns,
        input_bytes,
        estimated_metadata_bytes: metadata.memory_size(),
        wire_collection_items: preflight.collection_items,
        wire_max_depth: preflight.max_wire_depth,
        schema_depth: preflight.schema_depth,
    }
}

fn copy_to_binary<'a>(env: Env<'a>, bytes: &[u8]) -> Result<Binary<'a>, String> {
    let mut binary = OwnedBinary::new(bytes.len())
        .ok_or_else(|| format!("could not allocate {}-byte BEAM binary", bytes.len()))?;
    binary.as_mut_slice().copy_from_slice(bytes);
    Ok(binary.release(env))
}

fn catch_panic<F, T>(function: F) -> Result<T, String>
where
    F: FnOnce() -> T,
{
    catch_unwind(AssertUnwindSafe(function)).map_err(|payload| {
        if let Some(message) = payload.downcast_ref::<&str>() {
            format!("Arrow panicked: {message}")
        } else if let Some(message) = payload.downcast_ref::<String>() {
            format!("Arrow panicked: {message}")
        } else {
            "Arrow panicked with a non-string payload".to_owned()
        }
    })
}

struct CappedWriter {
    bytes: Vec<u8>,
    maximum: usize,
}

impl CappedWriter {
    fn new(maximum: usize) -> Result<Self, String> {
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(4_096.min(maximum))
            .map_err(|_| "could not reserve Arrow output buffer".to_owned())?;
        Ok(Self { bytes, maximum })
    }

    fn into_inner(self) -> Vec<u8> {
        self.bytes
    }
}

impl Write for CappedWriter {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        let new_len = self
            .bytes
            .len()
            .checked_add(input.len())
            .ok_or_else(|| io::Error::other("encoded footer length overflow"))?;
        if new_len > self.maximum {
            return Err(io::Error::other(
                "encoded footer exceeds configured maximum",
            ));
        }
        self.bytes
            .try_reserve(input.len())
            .map_err(|_| io::Error::other("could not reserve encoded footer buffer"))?;
        self.bytes.extend_from_slice(input);
        Ok(input.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

rustler::init!("Elixir.Parxuet.Native.Nif");

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::{Encoding, LogicalType, PageType, Repetition, Type as PhysicalType};
    use parquet::file::metadata::{
        ColumnChunkMetaData, FileMetaData, KeyValue, PageEncodingStats, RowGroupMetaData,
    };
    use parquet::geospatial::bounding_box::BoundingBox;
    use parquet::geospatial::statistics::GeospatialStatistics;
    use parquet::schema::types::{SchemaDescriptor, Type};
    use std::sync::Arc;

    #[test]
    fn current_plaintext_fields_survive_arrow_canonical_round_trip() {
        let variant_metadata = Arc::new(
            Type::primitive_type_builder("metadata", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let variant_value = Arc::new(
            Type::primitive_type_builder("value", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let variant = Arc::new(
            Type::group_type_builder("variant")
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::variant(Some(1))))
                .with_fields(vec![variant_metadata, variant_value])
                .build()
                .unwrap(),
        );
        let geometry = Arc::new(
            Type::primitive_type_builder("geometry", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::geometry(Some("OGC:CRS84".to_owned()))))
                .build()
                .unwrap(),
        );
        let geography = Arc::new(
            Type::primitive_type_builder("geography", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::geography(None, Some(Default::default()))))
                .build()
                .unwrap(),
        );
        let root = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![variant, geometry, geography])
                .build()
                .unwrap(),
        );
        let schema = Arc::new(SchemaDescriptor::new(root));

        let columns = schema
            .columns()
            .iter()
            .enumerate()
            .map(|(index, descriptor)| {
                let mut builder = ColumnChunkMetaData::builder(descriptor.clone())
                    .set_encodings(vec![Encoding::PLAIN, Encoding::RLE])
                    .set_num_values(1)
                    .set_total_compressed_size(10)
                    .set_total_uncompressed_size(10)
                    .set_data_page_offset(100 + index as i64)
                    .set_index_page_offset(Some(50 + index as i64))
                    .set_page_encoding_stats(vec![PageEncodingStats {
                        page_type: PageType::DATA_PAGE,
                        encoding: Encoding::PLAIN,
                        count: 1,
                    }]);
                if index == 2 {
                    builder = builder
                        .set_geo_statistics(Box::new(GeospatialStatistics::new(
                            Some(BoundingBox::new(1.0, 2.0, 3.0, 4.0)),
                            Some(vec![1, 3]),
                        )))
                        .set_unencoded_byte_array_data_bytes(Some(123))
                        .set_bloom_filter_offset(Some(80))
                        .set_bloom_filter_length(Some(64));
                }
                builder.build().unwrap()
            })
            .collect();
        let row_group = RowGroupMetaData::builder(schema.clone())
            .set_column_metadata(columns)
            .set_num_rows(1)
            .set_total_byte_size(40)
            .set_ordinal(0)
            .build()
            .unwrap();
        let file = FileMetaData::new(
            2,
            1,
            Some("parxuet parity test".to_owned()),
            Some(vec![KeyValue::new("current".to_owned(), "yes".to_owned())]),
            schema,
            None,
        );
        let metadata = ParquetMetaData::new(file, vec![row_group]);

        let first = encode_arrow(&metadata).unwrap();
        let preflight = validate_footer(&first).unwrap();
        let decoded = decode_arrow(&first).unwrap();
        let summary = summarize(&decoded, first.len(), preflight);
        assert_eq!(summary.variant_logical_types, 1);
        assert_eq!(summary.geometry_logical_types, 1);
        assert_eq!(summary.geography_logical_types, 1);
        assert_eq!(summary.geo_statistics_columns, 1);
        assert_eq!(summary.size_statistics_columns, 1);
        assert_eq!(summary.bloom_filter_length_columns, 1);
        assert_eq!(summary.encoding_statistics_columns, 4);
        assert_eq!(summary.key_value_entries, 1);

        let second = encode_arrow(&decoded).unwrap();
        let decoded_again = decode_arrow(&second).unwrap();
        assert_eq!(decoded, decoded_again);
        assert_eq!(
            decoded_again.row_groups()[0].columns()[0].index_page_offset(),
            Some(50)
        );
    }
}
