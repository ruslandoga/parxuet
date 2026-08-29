defmodule Parxuet.NativeTest do
  use ExUnit.Case, async: false

  import Bitwise

  alias Parxuet.Native
  alias Parxuet.Parquet.Thrift
  alias Parxuet.Thrift.Error

  test "retains safely validated metadata in an opaque resource" do
    metadata = minimal_metadata()

    assert {:ok, footer} = Thrift.encode_file_metadata(metadata)
    assert {:ok, resource} = Native.decode_footer(footer)

    assert %{
             version: 1,
             num_rows: 0,
             schema_elements: 1,
             leaf_columns: 0,
             row_groups: 0,
             column_chunks: 0,
             input_bytes: input_bytes,
             wire_collection_items: collection_items,
             schema_depth: 1
           } = Native.summary(resource)

    assert input_bytes == byte_size(footer)
    assert collection_items >= 1
    assert {:ok, ^footer} = Native.copy_original_footer(resource)
    assert {:ok, ^footer} = Native.decode_and_copy_original(footer)

    assert {:ok, canonical} = Native.encode_canonical_footer(resource)
    assert {:ok, ^canonical} = Native.decode_and_encode_canonical(footer)
    assert {:ok, canonical_resource} = Native.decode_footer(canonical)
    assert Native.summary(canonical_resource).num_rows == 0
  end

  test "unsafe entry points are explicit and still require one exact footer" do
    assert {:ok, footer} = Thrift.encode_file_metadata(minimal_metadata())
    assert {:ok, resource} = Native.unsafe_decode_footer(footer)
    assert {:ok, ^footer} = Native.copy_original_footer(resource)
    assert {:ok, ^footer} = Native.unsafe_decode_and_copy_original(footer)
    assert {:ok, _canonical} = Native.unsafe_decode_and_encode_canonical(footer)

    assert {:error, message} = Native.unsafe_decode_footer(footer <> "tail")
    assert message =~ "trailing bytes"
  end

  test "safe boundary rejects trailing bytes before Arrow" do
    assert {:ok, footer} = Thrift.encode_file_metadata(minimal_metadata())

    assert {:error, {:invalid_parquet_metadata, {:trailing_bytes, 4}}} =
             Native.decode_footer(footer <> "tail")
  end

  test "safe boundary checks expected Compact Protocol field types" do
    assert {:ok, <<version_header, version, schema_header, rest::binary>>} =
             Thrift.encode_file_metadata(minimal_metadata())

    assert (schema_header &&& 0x0F) == 0x09
    wrong_type = <<version_header, version, (schema_header &&& 0xF0) ||| 0x08, rest::binary>>

    assert {:error, %Error{reason: :type_mismatch}} = Native.decode_footer(wrong_type)
  end

  test "safe boundary iteratively bounds logical schema depth" do
    schema =
      for index <- 0..64 do
        %{name: "group_#{index}", num_children: 1}
      end ++ [%{name: "leaf", type: :int64}]

    metadata = %{minimal_metadata() | schema: schema}
    assert {:ok, footer} = Thrift.encode_file_metadata(metadata)

    assert {:error, {:invalid_parquet_metadata, {:limit, :schema_depth, 64}}} =
             Native.decode_footer(footer)
  end

  test "safe boundary requires exactly one flattened preorder schema tree" do
    metadata = %{minimal_metadata() | schema: [%{name: "root", num_children: 1}]}
    assert {:ok, footer} = Thrift.encode_file_metadata(metadata)

    assert {:error, {:invalid_parquet_metadata, :incomplete_schema_tree}} =
             Native.decode_footer(footer)

    metadata = %{
      minimal_metadata()
      | schema: [%{name: "root", num_children: 0}, %{name: "extra", type: :int64}]
    }

    assert {:ok, footer} = Thrift.encode_file_metadata(metadata)

    assert {:error, {:invalid_parquet_metadata, :multiple_schema_roots}} =
             Native.decode_footer(footer)
  end

  test "safe boundary requires one column chunk per leaf in each row group" do
    metadata = %{
      minimal_metadata()
      | schema: [
          %{name: "root", num_children: 1},
          %{name: "value", type: :int64, repetition_type: :optional}
        ],
        row_groups: [%{columns: [], total_byte_size: 0, num_rows: 0}]
    }

    assert {:ok, footer} = Thrift.encode_file_metadata(metadata)

    assert {:error, {:invalid_parquet_metadata, {:mismatch, :row_group_column_count, 0, 1}}} =
             Native.decode_footer(footer)
  end

  test "primitive num_children zero remains a leaf for parquet-cpp compatibility" do
    metadata = %{
      minimal_metadata()
      | schema: [
          %{name: "root", num_children: 1},
          %{
            name: "value",
            type: :int64,
            repetition_type: :optional,
            num_children: 0
          }
        ],
        row_groups: [
          %{
            columns: [
              %{
                file_offset: 0,
                meta_data: %{
                  type: :int64,
                  encodings: [:plain],
                  path_in_schema: ["value"],
                  codec: :uncompressed,
                  num_values: 0,
                  total_uncompressed_size: 0,
                  total_compressed_size: 0,
                  data_page_offset: 0
                }
              }
            ],
            total_byte_size: 0,
            num_rows: 0
          }
        ]
    }

    assert {:ok, footer} = Thrift.encode_file_metadata(metadata)
    assert {:ok, resource} = Native.decode_footer(footer)
    assert Native.summary(resource).leaf_columns == 1
  end

  test "rejects allocation and nesting bombs without entering Arrow" do
    huge_schema = <<0x29, 0xFC, 0xFF, 0xFF, 0xFF, 0xFF, 0x07>>

    assert {:error, %Error{reason: :collection_size_limit}} =
             Native.decode_footer(huge_schema)

    assert {:ok, valid_footer} = Thrift.encode_file_metadata(minimal_metadata())
    prefix = binary_part(valid_footer, 0, byte_size(valid_footer) - 1)

    # Add field 5 as an unknown struct, then nest unknown field 1 structs. The
    # final byte is still the FileMetaData STOP after each nested struct STOP.
    deep_unknown =
      prefix <> <<0xBC>> <> :binary.copy(<<0x1C>>, 69) <> :binary.copy(<<0x00>>, 71)

    assert {:error, %Error{reason: :depth_limit}} = Native.decode_footer(deep_unknown)
  end

  test "semantically re-encodes external DuckDB analytics fixtures when configured" do
    case System.get_env("PARXUET_FIXTURE_DIR") do
      nil ->
        :ok

      directory ->
        for path <- Path.wildcard(Path.join(directory, "*.parquet")) do
          footer = extract_footer!(path)
          assert {:ok, resource} = Native.decode_footer(footer), path
          assert {:ok, ^footer} = Native.copy_original_footer(resource), path
          assert {:ok, canonical} = Native.encode_canonical_footer(resource), path
          refute canonical == <<>>
          assert {:ok, canonical_resource} = Native.decode_footer(canonical), path

          # Canonical Arrow encoding is a semantic contract, not a byte
          # identity contract. Compare decoded metadata summaries instead.
          assert comparable_summary(Native.summary(resource)) ==
                   comparable_summary(Native.summary(canonical_resource)),
                 path
        end
    end
  end

  defp minimal_metadata do
    %{
      version: 1,
      schema: [%{name: "schema", num_children: 0}],
      num_rows: 0,
      row_groups: []
    }
  end

  defp comparable_summary(summary) do
    Map.drop(summary, [
      :input_bytes,
      :estimated_metadata_bytes,
      :wire_collection_items,
      :wire_max_depth,
      :has_column_orders
    ])
  end

  defp extract_footer!(path) do
    file = File.read!(path)
    size = byte_size(file)
    <<footer_length::little-32, "PAR1">> = binary_part(file, size - 8, 8)
    binary_part(file, size - 8 - footer_length, footer_length)
  end
end
