defmodule Parxuet.Parquet.Thrift.Schema do
  @moduledoc false

  # Mirrors the metadata structs, unions, and enums in:
  # https://github.com/apache/parquet-format/blob/apache-parquet-format-2.13.0/src/main/thrift/parquet.thrift

  alias Parxuet.Thrift.Schema, as: T

  @spec file_metadata() :: T.Record.t()
  def file_metadata do
    T.record(:file_metadata, [
      T.field(1, :version, :i32, required: true),
      T.field(2, :schema, {:list, ref(:schema_element)}, required: true),
      T.field(3, :num_rows, :i64, required: true),
      T.field(4, :row_groups, {:list, ref(:row_group)}, required: true),
      T.field(5, :key_value_metadata, {:list, ref(:key_value)}),
      T.field(6, :created_by, :string),
      T.field(7, :column_orders, {:list, ref(:column_order)}),
      T.field(8, :encryption_algorithm, ref(:encryption_algorithm)),
      T.field(9, :footer_signing_key_metadata, :binary)
    ])
  end

  @spec file_crypto_metadata() :: T.Record.t()
  def file_crypto_metadata do
    T.record(:file_crypto_metadata, [
      T.field(1, :encryption_algorithm, ref(:encryption_algorithm), required: true),
      T.field(2, :key_metadata, :binary)
    ])
  end

  @spec schema_element() :: T.Record.t()
  def schema_element do
    T.record(:schema_element, [
      T.field(1, :type, ref(:physical_type)),
      T.field(2, :type_length, :i32),
      T.field(3, :repetition_type, ref(:field_repetition_type)),
      T.field(4, :name, :string, required: true),
      T.field(5, :num_children, :i32),
      T.field(6, :converted_type, ref(:converted_type)),
      T.field(7, :scale, :i32),
      T.field(8, :precision, :i32),
      T.field(9, :field_id, :i32),
      T.field(10, :logical_type, ref(:logical_type))
    ])
  end

  @spec page_header() :: T.Record.t()
  def page_header do
    T.record(:page_header, [
      T.field(1, :type, ref(:page_type), required: true),
      T.field(2, :uncompressed_page_size, :i32, required: true),
      T.field(3, :compressed_page_size, :i32, required: true),
      T.field(4, :crc, :i32),
      T.field(5, :data_page_header, ref(:data_page_header)),
      T.field(6, :index_page_header, ref(:index_page_header)),
      T.field(7, :dictionary_page_header, ref(:dictionary_page_header)),
      T.field(8, :data_page_header_v2, ref(:data_page_header_v2))
    ])
  end

  @spec bloom_filter_header() :: T.Record.t()
  def bloom_filter_header do
    T.record(:bloom_filter_header, [
      T.field(1, :num_bytes, :i32, required: true),
      T.field(2, :algorithm, ref(:bloom_filter_algorithm), required: true),
      T.field(3, :hash, ref(:bloom_filter_hash), required: true),
      T.field(4, :compression, ref(:bloom_filter_compression), required: true)
    ])
  end

  @spec offset_index() :: T.Record.t()
  def offset_index do
    T.record(:offset_index, [
      T.field(1, :page_locations, {:list, ref(:page_location)}, required: true),
      T.field(2, :unencoded_byte_array_data_bytes, {:list, :i64})
    ])
  end

  @spec column_index() :: T.Record.t()
  def column_index do
    T.record(:column_index, [
      T.field(1, :null_pages, {:list, :bool}, required: true),
      T.field(2, :min_values, {:list, :binary}, required: true),
      T.field(3, :max_values, {:list, :binary}, required: true),
      T.field(4, :boundary_order, ref(:boundary_order), required: true),
      T.field(5, :null_counts, {:list, :i64}),
      T.field(6, :repetition_level_histograms, {:list, :i64}),
      T.field(7, :definition_level_histograms, {:list, :i64}),
      T.field(8, :nan_counts, {:list, :i64})
    ])
  end

  def logical_type do
    T.union(:logical_type, [
      T.field(1, :string, ref(:string_type)),
      T.field(2, :map, ref(:map_type)),
      T.field(3, :list, ref(:list_type)),
      T.field(4, :enum, ref(:enum_type)),
      T.field(5, :decimal, ref(:decimal_type)),
      T.field(6, :date, ref(:date_type)),
      T.field(7, :time, ref(:time_type)),
      T.field(8, :timestamp, ref(:timestamp_type)),
      T.field(10, :integer, ref(:int_type)),
      T.field(11, :unknown, ref(:null_type)),
      T.field(12, :json, ref(:json_type)),
      T.field(13, :bson, ref(:bson_type)),
      T.field(14, :uuid, ref(:uuid_type)),
      T.field(15, :float16, ref(:float16_type)),
      T.field(16, :variant, ref(:variant_type)),
      T.field(17, :geometry, ref(:geometry_type)),
      T.field(18, :geography, ref(:geography_type))
    ])
  end

  def time_unit do
    T.union(:time_unit, [
      T.field(1, :millis, ref(:milli_seconds)),
      T.field(2, :micros, ref(:micro_seconds)),
      T.field(3, :nanos, ref(:nano_seconds))
    ])
  end

  def decimal_type do
    T.record(:decimal_type, [
      T.field(1, :scale, :i32, required: true),
      T.field(2, :precision, :i32, required: true)
    ])
  end

  def timestamp_type do
    T.record(:timestamp_type, [
      T.field(1, :is_adjusted_to_utc, :bool, required: true),
      T.field(2, :unit, ref(:time_unit), required: true)
    ])
  end

  def time_type do
    T.record(:time_type, [
      T.field(1, :is_adjusted_to_utc, :bool, required: true),
      T.field(2, :unit, ref(:time_unit), required: true)
    ])
  end

  def int_type do
    T.record(:int_type, [
      T.field(1, :bit_width, :i8, required: true),
      T.field(2, :is_signed, :bool, required: true)
    ])
  end

  def variant_type do
    T.record(:variant_type, [T.field(1, :specification_version, :i8)])
  end

  def geometry_type do
    T.record(:geometry_type, [T.field(1, :crs, :string)])
  end

  def geography_type do
    T.record(:geography_type, [
      T.field(1, :crs, :string),
      T.field(2, :algorithm, ref(:edge_interpolation_algorithm))
    ])
  end

  def size_statistics do
    T.record(:size_statistics, [
      T.field(1, :unencoded_byte_array_data_bytes, :i64),
      T.field(2, :repetition_level_histogram, {:list, :i64}),
      T.field(3, :definition_level_histogram, {:list, :i64})
    ])
  end

  def bounding_box do
    T.record(:bounding_box, [
      T.field(1, :xmin, :double, required: true),
      T.field(2, :xmax, :double, required: true),
      T.field(3, :ymin, :double, required: true),
      T.field(4, :ymax, :double, required: true),
      T.field(5, :zmin, :double),
      T.field(6, :zmax, :double),
      T.field(7, :mmin, :double),
      T.field(8, :mmax, :double)
    ])
  end

  def geospatial_statistics do
    T.record(:geospatial_statistics, [
      T.field(1, :bbox, ref(:bounding_box)),
      T.field(2, :geospatial_types, {:list, :i32})
    ])
  end

  def statistics do
    T.record(:statistics, [
      T.field(1, :max, :binary),
      T.field(2, :min, :binary),
      T.field(3, :null_count, :i64),
      T.field(4, :distinct_count, :i64),
      T.field(5, :max_value, :binary),
      T.field(6, :min_value, :binary),
      T.field(7, :is_max_value_exact, :bool),
      T.field(8, :is_min_value_exact, :bool),
      T.field(9, :nan_count, :i64)
    ])
  end

  def data_page_header do
    T.record(:data_page_header, [
      T.field(1, :num_values, :i32, required: true),
      T.field(2, :encoding, ref(:encoding), required: true),
      T.field(3, :definition_level_encoding, ref(:encoding), required: true),
      T.field(4, :repetition_level_encoding, ref(:encoding), required: true),
      T.field(5, :statistics, ref(:statistics))
    ])
  end

  def index_page_header, do: empty_record(:index_page_header)

  def dictionary_page_header do
    T.record(:dictionary_page_header, [
      T.field(1, :num_values, :i32, required: true),
      T.field(2, :encoding, ref(:encoding), required: true),
      T.field(3, :is_sorted, :bool)
    ])
  end

  def data_page_header_v2 do
    T.record(:data_page_header_v2, [
      T.field(1, :num_values, :i32, required: true),
      T.field(2, :num_nulls, :i32, required: true),
      T.field(3, :num_rows, :i32, required: true),
      T.field(4, :encoding, ref(:encoding), required: true),
      T.field(5, :definition_levels_byte_length, :i32, required: true),
      T.field(6, :repetition_levels_byte_length, :i32, required: true),
      T.field(7, :is_compressed, :bool, default: true),
      T.field(8, :statistics, ref(:statistics))
    ])
  end

  def split_block_algorithm, do: empty_record(:split_block_algorithm)

  def bloom_filter_algorithm do
    T.union(:bloom_filter_algorithm, [
      T.field(1, :block, ref(:split_block_algorithm))
    ])
  end

  def xx_hash, do: empty_record(:xx_hash)

  def bloom_filter_hash do
    T.union(:bloom_filter_hash, [
      T.field(1, :xxhash, ref(:xx_hash))
    ])
  end

  def uncompressed, do: empty_record(:uncompressed)

  def bloom_filter_compression do
    T.union(:bloom_filter_compression, [
      T.field(1, :uncompressed, ref(:uncompressed))
    ])
  end

  def key_value do
    T.record(:key_value, [
      T.field(1, :key, :string, required: true),
      T.field(2, :value, :string)
    ])
  end

  def sorting_column do
    T.record(:sorting_column, [
      T.field(1, :column_idx, :i32, required: true),
      T.field(2, :descending, :bool, required: true),
      T.field(3, :nulls_first, :bool, required: true)
    ])
  end

  def page_encoding_stats do
    T.record(:page_encoding_stats, [
      T.field(1, :page_type, ref(:page_type), required: true),
      T.field(2, :encoding, ref(:encoding), required: true),
      T.field(3, :count, :i32, required: true)
    ])
  end

  def column_metadata do
    T.record(:column_metadata, [
      T.field(1, :type, ref(:physical_type), required: true),
      T.field(2, :encodings, {:list, ref(:encoding)}, required: true),
      T.field(3, :path_in_schema, {:list, :string}, required: true),
      T.field(4, :codec, ref(:compression_codec), required: true),
      T.field(5, :num_values, :i64, required: true),
      T.field(6, :total_uncompressed_size, :i64, required: true),
      T.field(7, :total_compressed_size, :i64, required: true),
      T.field(8, :key_value_metadata, {:list, ref(:key_value)}),
      T.field(9, :data_page_offset, :i64, required: true),
      T.field(10, :index_page_offset, :i64),
      T.field(11, :dictionary_page_offset, :i64),
      T.field(12, :statistics, ref(:statistics)),
      T.field(13, :encoding_stats, {:list, ref(:page_encoding_stats)}),
      T.field(14, :bloom_filter_offset, :i64),
      T.field(15, :bloom_filter_length, :i32),
      T.field(16, :size_statistics, ref(:size_statistics)),
      T.field(17, :geospatial_statistics, ref(:geospatial_statistics))
    ])
  end

  def encryption_with_footer_key, do: empty_record(:encryption_with_footer_key)

  def encryption_with_column_key do
    T.record(:encryption_with_column_key, [
      T.field(1, :path_in_schema, {:list, :string}, required: true),
      T.field(2, :key_metadata, :binary)
    ])
  end

  def column_crypto_metadata do
    T.union(:column_crypto_metadata, [
      T.field(1, :encryption_with_footer_key, ref(:encryption_with_footer_key)),
      T.field(2, :encryption_with_column_key, ref(:encryption_with_column_key))
    ])
  end

  def column_chunk do
    T.record(:column_chunk, [
      T.field(1, :file_path, :string),
      T.field(2, :file_offset, :i64, required: true, default: 0),
      T.field(3, :meta_data, ref(:column_metadata)),
      T.field(4, :offset_index_offset, :i64),
      T.field(5, :offset_index_length, :i32),
      T.field(6, :column_index_offset, :i64),
      T.field(7, :column_index_length, :i32),
      T.field(8, :crypto_metadata, ref(:column_crypto_metadata)),
      T.field(9, :encrypted_column_metadata, :binary)
    ])
  end

  def row_group do
    T.record(:row_group, [
      T.field(1, :columns, {:list, ref(:column_chunk)}, required: true),
      T.field(2, :total_byte_size, :i64, required: true),
      T.field(3, :num_rows, :i64, required: true),
      T.field(4, :sorting_columns, {:list, ref(:sorting_column)}),
      T.field(5, :file_offset, :i64),
      T.field(6, :total_compressed_size, :i64),
      T.field(7, :ordinal, :i16)
    ])
  end

  def type_defined_order, do: empty_record(:type_defined_order)
  def ieee754_total_order, do: empty_record(:ieee754_total_order)

  def column_order do
    T.union(:column_order, [
      T.field(1, :type_order, ref(:type_defined_order)),
      T.field(2, :ieee_754_total_order, ref(:ieee754_total_order))
    ])
  end

  def page_location do
    T.record(:page_location, [
      T.field(1, :offset, :i64, required: true),
      T.field(2, :compressed_page_size, :i32, required: true),
      T.field(3, :first_row_index, :i64, required: true)
    ])
  end

  def aes_gcm_v1 do
    T.record(:aes_gcm_v1, [
      T.field(1, :aad_prefix, :binary),
      T.field(2, :aad_file_unique, :binary),
      T.field(3, :supply_aad_prefix, :bool)
    ])
  end

  def aes_gcm_ctr_v1 do
    T.record(:aes_gcm_ctr_v1, [
      T.field(1, :aad_prefix, :binary),
      T.field(2, :aad_file_unique, :binary),
      T.field(3, :supply_aad_prefix, :bool)
    ])
  end

  def encryption_algorithm do
    T.union(:encryption_algorithm, [
      T.field(1, :aes_gcm_v1, ref(:aes_gcm_v1)),
      T.field(2, :aes_gcm_ctr_v1, ref(:aes_gcm_ctr_v1))
    ])
  end

  def physical_type do
    T.enumeration(:physical_type,
      boolean: 0,
      int32: 1,
      int64: 2,
      int96: 3,
      float: 4,
      double: 5,
      byte_array: 6,
      fixed_len_byte_array: 7
    )
  end

  def converted_type do
    T.enumeration(:converted_type,
      utf8: 0,
      map: 1,
      map_key_value: 2,
      list: 3,
      enum: 4,
      decimal: 5,
      date: 6,
      time_millis: 7,
      time_micros: 8,
      timestamp_millis: 9,
      timestamp_micros: 10,
      uint_8: 11,
      uint_16: 12,
      uint_32: 13,
      uint_64: 14,
      int_8: 15,
      int_16: 16,
      int_32: 17,
      int_64: 18,
      json: 19,
      bson: 20,
      interval: 21
    )
  end

  def field_repetition_type do
    T.enumeration(:field_repetition_type, required: 0, optional: 1, repeated: 2)
  end

  def edge_interpolation_algorithm do
    T.enumeration(:edge_interpolation_algorithm,
      spherical: 0,
      vincenty: 1,
      thomas: 2,
      andoyer: 3,
      karney: 4
    )
  end

  def encoding do
    T.enumeration(:encoding,
      plain: 0,
      plain_dictionary: 2,
      rle: 3,
      bit_packed: 4,
      delta_binary_packed: 5,
      delta_length_byte_array: 6,
      delta_byte_array: 7,
      rle_dictionary: 8,
      byte_stream_split: 9
    )
  end

  def compression_codec do
    T.enumeration(:compression_codec,
      uncompressed: 0,
      snappy: 1,
      gzip: 2,
      lzo: 3,
      brotli: 4,
      lz4: 5,
      zstd: 6,
      lz4_raw: 7
    )
  end

  def page_type do
    T.enumeration(:page_type,
      data_page: 0,
      index_page: 1,
      dictionary_page: 2,
      data_page_v2: 3
    )
  end

  def boundary_order do
    T.enumeration(:boundary_order, unordered: 0, ascending: 1, descending: 2)
  end

  def string_type, do: empty_record(:string_type)
  def uuid_type, do: empty_record(:uuid_type)
  def map_type, do: empty_record(:map_type)
  def list_type, do: empty_record(:list_type)
  def enum_type, do: empty_record(:enum_type)
  def date_type, do: empty_record(:date_type)
  def float16_type, do: empty_record(:float16_type)
  def null_type, do: empty_record(:null_type)
  def milli_seconds, do: empty_record(:milli_seconds)
  def micro_seconds, do: empty_record(:micro_seconds)
  def nano_seconds, do: empty_record(:nano_seconds)
  def json_type, do: empty_record(:json_type)
  def bson_type, do: empty_record(:bson_type)

  defp ref(function), do: T.ref(__MODULE__, function)
  defp empty_record(name), do: T.record(name, [])
end
