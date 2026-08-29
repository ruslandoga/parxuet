defmodule Parxuet.Parquet.ThriftTest do
  use ExUnit.Case, async: true

  alias Parxuet.Parquet.Thrift
  alias Parxuet.Parquet.Thrift.Plan
  alias Parxuet.Parquet.Thrift.Schema
  alias Parxuet.Thrift.Compact
  alias Parxuet.Thrift.Compiled.Field, as: CompiledField
  alias Parxuet.Thrift.Compiled.Reference, as: CompiledReference
  alias Parxuet.Thrift.Compiled.Record, as: CompiledRecord
  alias Parxuet.Thrift.Error
  alias Parxuet.Thrift.Schema.Enumeration
  alias Parxuet.Thrift.Schema.Record

  test "the three roots resolve their complete descriptor closure" do
    descriptors =
      [
        Schema.file_metadata(),
        Schema.file_crypto_metadata(),
        Schema.page_header(),
        Schema.bloom_filter_header(),
        Schema.offset_index(),
        Schema.column_index()
      ]
      |> Enum.reduce(%{}, &collect_descriptors/2)

    assert Map.has_key?(descriptors, :file_metadata)
    assert Map.has_key?(descriptors, :schema_element)
    assert Map.has_key?(descriptors, :logical_type)
    assert Map.has_key?(descriptors, :column_metadata)
    assert Map.has_key?(descriptors, :encryption_algorithm)
    assert Map.has_key?(descriptors, :page_header)
    assert Map.has_key?(descriptors, :bloom_filter_header)
    assert Map.has_key?(descriptors, :offset_index)
    assert Map.has_key?(descriptors, :column_index)
    assert Map.has_key?(descriptors, :physical_type)
    assert Map.has_key?(descriptors, :encoding)
  end

  test "decodes and reproduces a minimal FileMetaData golden vector" do
    encoded = hex("15 02 19 1C 48 06 73 63 68 65 6D 61 15 00 00 16 00 19 0C 00")

    metadata = %{
      version: 1,
      schema: [%{name: "schema", num_children: 0}],
      num_rows: 0,
      row_groups: []
    }

    assert {:ok, ^metadata, ""} = Thrift.decode_file_metadata(encoded)
    assert {:ok, ^encoded} = Thrift.encode_file_metadata(metadata)
  end

  test "caches a fully resolved FileMetaData plan and keeps malformed errors exact" do
    assert :ok = Plan.warmup()
    assert %CompiledRecord{} = plan = Plan.file_metadata()
    assert Plan.file_metadata() === plan
    refute contains_symbolic_reference?(plan)

    encoded = hex("15 02 19 1C 48 06 73 63 68 65 6D 61 15 00 00 16 00 19 0C 00")

    assert Compact.decode(encoded, plan) == Compact.decode(encoded, Schema.file_metadata())

    for size <- 0..(byte_size(encoded) - 1) do
      prefix = binary_part(encoded, 0, size)

      assert Thrift.decode_file_metadata(prefix) ==
               Compact.decode(prefix, Schema.file_metadata())
    end
  end

  test "decodes and byte-for-byte reproduces a DuckDB 1.5.5 footer" do
    # Produced independently with:
    # COPY (SELECT 42::BIGINT AS id WHERE false) TO 'empty.parquet'
    #   (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)
    encoded =
      hex("""
      15 02 19 2C 35 00 18 0D 64 75 63 6B 64 62 5F 73 63 68 65 6D 61
      15 02 00 15 04 25 02 18 02 69 64 25 24 00 16 00 19 0C 28 28 44
      75 63 6B 44 42 20 76 65 72 73 69 6F 6E 20 76 31 2E 35 2E 35 20
      28 62 75 69 6C 64 20 64 38 63 64 61 61 33 33 66 64 29 19 1C
      1C 00 00 00
      """)

    assert {:ok, metadata, ""} = Thrift.decode_file_metadata(encoded)
    assert metadata.version == 1
    assert metadata.num_rows == 0
    assert metadata.row_groups == []

    assert metadata.schema == [
             %{name: "duckdb_schema", repetition_type: :required, num_children: 1},
             %{
               name: "id",
               type: :int64,
               converted_type: :int_64,
               repetition_type: :optional
             }
           ]

    assert metadata.column_orders == [{:type_order, %{}}]
    assert {:ok, ^encoded} = Thrift.encode_file_metadata(metadata)
  end

  test "round-trips schema logical types without atomizing wire data" do
    element = %{
      type: :byte_array,
      repetition_type: :optional,
      name: "message",
      converted_type: :utf8,
      field_id: 42,
      logical_type: {:string, %{}}
    }

    assert {:ok, encoded} = Thrift.encode_schema_element(element)
    assert {:ok, ^element, "tail"} = Thrift.decode_schema_element(encoded <> "tail")
  end

  test "round-trips a V1 data page header and leaves the page payload unread" do
    header = %{
      type: :data_page,
      uncompressed_page_size: 128,
      compressed_page_size: 64,
      crc: -1,
      data_page_header: %{
        num_values: 100,
        encoding: :plain,
        definition_level_encoding: :rle,
        repetition_level_encoding: :rle,
        statistics: %{null_count: 3, min_value: <<1>>, max_value: <<9>>}
      }
    }

    assert {:ok, encoded} = Thrift.encode_page_header(header)
    assert {:ok, ^header, <<1, 2, 3>>} = Thrift.decode_page_header(encoded <> <<1, 2, 3>>)
  end

  test "preserves unknown Parquet enum values" do
    element = %{type: {:unknown, 41}, name: "future"}

    assert {:ok, encoded} = Thrift.encode_schema_element(element)
    assert {:ok, ^element, ""} = Thrift.decode_schema_element(encoded)
  end

  test "does not apply optional IDL defaults inside the wire codec" do
    page = %{
      type: :data_page_v2,
      uncompressed_page_size: 0,
      compressed_page_size: 0,
      data_page_header_v2: %{
        num_values: 0,
        num_nulls: 0,
        num_rows: 0,
        encoding: :plain,
        definition_levels_byte_length: 0,
        repetition_levels_byte_length: 0
      }
    }

    assert {:ok, encoded} = Thrift.encode_page_header(page)
    assert {:ok, decoded, ""} = Thrift.decode_page_header(encoded)
    refute Map.has_key?(decoded.data_page_header_v2, :is_compressed)
  end

  test "exposes the encrypted-footer metadata root" do
    metadata = {:aes_gcm_v1, %{aad_prefix: <<1, 2>>, supply_aad_prefix: false}}
    value = %{encryption_algorithm: metadata, key_metadata: <<3, 4>>}

    assert {:ok, encoded} = Thrift.encode_file_crypto_metadata(value)
    assert {:ok, ^value, ""} = Thrift.decode_file_crypto_metadata(encoded)
  end

  test "round-trips Bloom filter and page index metadata roots" do
    bloom = %{
      num_bytes: 256,
      algorithm: {:block, %{}},
      hash: {:xxhash, %{}},
      compression: {:uncompressed, %{}}
    }

    assert {:ok, encoded} = Thrift.encode_bloom_filter_header(bloom)
    assert {:ok, ^bloom, ""} = Thrift.decode_bloom_filter_header(encoded)

    offset_index = %{
      page_locations: [
        %{offset: 4, compressed_page_size: 128, first_row_index: 0},
        %{offset: 132, compressed_page_size: 64, first_row_index: 100}
      ],
      unencoded_byte_array_data_bytes: [1_024, 512]
    }

    assert {:ok, encoded} = Thrift.encode_offset_index(offset_index)
    assert {:ok, ^offset_index, ""} = Thrift.decode_offset_index(encoded)

    column_index = %{
      null_pages: [false, true],
      min_values: [<<1>>, <<>>],
      max_values: [<<9>>, <<>>],
      boundary_order: :ascending,
      null_counts: [0, 100],
      repetition_level_histograms: [100, 0],
      definition_level_histograms: [100, 100],
      nan_counts: [0, 0]
    }

    assert {:ok, encoded} = Thrift.encode_column_index(column_index)
    assert {:ok, ^column_index, ""} = Thrift.decode_column_index(encoded)
  end

  test "reports a missing required nested Parquet field with its path" do
    page = %{
      type: :data_page,
      uncompressed_page_size: 10,
      compressed_page_size: 10,
      data_page_header: %{num_values: 1}
    }

    assert {:error,
            %Error{
              reason: :missing_required_fields,
              path: [:data_page_header],
              details: [:encoding, :definition_level_encoding, :repetition_level_encoding]
            }} = Thrift.encode_page_header(page)
  end

  test "formats structured errors with offsets and paths" do
    error = %Error{
      reason: :type_mismatch,
      offset: 12,
      path: [:row_groups, 0, {:field, 99}],
      details: %{expected: :i64, actual: :binary}
    }

    assert Exception.message(error) =~ "Thrift type_mismatch at byte 12"
    assert Exception.message(error) =~ "row_groups.0.field(99)"

    assert Exception.message(%Error{reason: :truncated}) == "Thrift truncated"
  end

  test "schema constructors reject ambiguous descriptors" do
    alias Parxuet.Thrift.Schema, as: T

    assert_raise ArgumentError, fn ->
      T.record(:duplicate_id, [T.field(1, :one, :i32), T.field(1, :two, :i64)])
    end

    assert_raise ArgumentError, fn ->
      T.record(:duplicate_name, [T.field(1, :value, :i32), T.field(2, :value, :i64)])
    end

    assert_raise ArgumentError, fn -> T.enumeration(:duplicate_value, one: 1, two: 1) end

    field = T.field(1, :enabled, :bool, default: false)
    assert field.default?
    refute field.required?
    refute T.field(2, :count, :i32).default?
  end

  defp collect_descriptors({:ref, module, function}, descriptors) do
    collect_descriptors(apply(module, function, []), descriptors)
  end

  defp collect_descriptors({:list, schema}, descriptors) do
    collect_descriptors(schema, descriptors)
  end

  defp collect_descriptors(%Record{name: name, fields: fields} = record, descriptors) do
    if Map.has_key?(descriptors, name) do
      descriptors
    else
      Enum.reduce(fields, Map.put(descriptors, name, record), fn field, acc ->
        collect_descriptors(field.type, acc)
      end)
    end
  end

  defp collect_descriptors(%Enumeration{name: name} = enumeration, descriptors) do
    Map.put(descriptors, name, enumeration)
  end

  defp collect_descriptors(_primitive, descriptors), do: descriptors

  defp hex(value) do
    value
    |> String.replace(~r/\s+/, "")
    |> Base.decode16!(case: :mixed)
  end

  defp contains_symbolic_reference?(%CompiledReference{}), do: true

  defp contains_symbolic_reference?(%CompiledRecord{fields: fields}),
    do: Enum.any?(fields, &contains_symbolic_reference?/1)

  defp contains_symbolic_reference?(%CompiledField{type: type}),
    do: contains_symbolic_reference?(type)

  defp contains_symbolic_reference?({:list, element}),
    do: contains_symbolic_reference?(element)

  defp contains_symbolic_reference?(_other), do: false
end
