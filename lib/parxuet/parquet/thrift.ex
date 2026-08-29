defmodule Parxuet.Parquet.Thrift do
  @moduledoc false

  alias Parxuet.Parquet.Thrift.Plan
  alias Parxuet.Parquet.Thrift.Schema
  alias Parxuet.Thrift.Compact
  alias Parxuet.Thrift.Error

  @type decode_result :: {:ok, map() | tuple() | nil, binary()} | {:error, Error.t()}

  @spec decode_file_metadata(binary(), keyword()) :: decode_result()
  def decode_file_metadata(binary, options \\ []) do
    decode(binary, Plan.file_metadata(), :file_metadata, options)
  end

  @spec encode_file_metadata(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_file_metadata(metadata, options \\ []) do
    encode(metadata, Plan.file_metadata(), :file_metadata, options)
  end

  @spec decode_page_header(binary(), keyword()) :: decode_result()
  def decode_page_header(binary, options \\ []) do
    decode(binary, Plan.page_header(), :page_header, options)
  end

  @spec encode_page_header(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_page_header(header, options \\ []) do
    encode(header, Plan.page_header(), :page_header, options)
  end

  @spec decode_schema_element(binary(), keyword()) :: decode_result()
  def decode_schema_element(binary, options \\ []) do
    decode(binary, Plan.schema_element(), :schema_element, options)
  end

  @spec encode_schema_element(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_schema_element(element, options \\ []) do
    encode(element, Plan.schema_element(), :schema_element, options)
  end

  @spec decode_file_crypto_metadata(binary(), keyword()) :: decode_result()
  def decode_file_crypto_metadata(binary, options \\ []) do
    decode(binary, Plan.file_crypto_metadata(), :file_crypto_metadata, options)
  end

  @spec encode_file_crypto_metadata(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_file_crypto_metadata(metadata, options \\ []) do
    encode(metadata, Plan.file_crypto_metadata(), :file_crypto_metadata, options)
  end

  @spec decode_bloom_filter_header(binary(), keyword()) :: decode_result()
  def decode_bloom_filter_header(binary, options \\ []) do
    decode(binary, Plan.bloom_filter_header(), :bloom_filter_header, options)
  end

  @spec encode_bloom_filter_header(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_bloom_filter_header(header, options \\ []) do
    encode(header, Plan.bloom_filter_header(), :bloom_filter_header, options)
  end

  @spec decode_offset_index(binary(), keyword()) :: decode_result()
  def decode_offset_index(binary, options \\ []) do
    decode(binary, Plan.offset_index(), :offset_index, options)
  end

  @spec encode_offset_index(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_offset_index(index, options \\ []) do
    encode(index, Plan.offset_index(), :offset_index, options)
  end

  @spec decode_column_index(binary(), keyword()) :: decode_result()
  def decode_column_index(binary, options \\ []) do
    decode(binary, Plan.column_index(), :column_index, options)
  end

  @spec encode_column_index(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_column_index(index, options \\ []) do
    encode(index, Plan.column_index(), :column_index, options)
  end

  defp decode(binary, plan, schema_root, options) do
    case Compact.decode(binary, plan, options) do
      {:ok, _value, _rest} = ok -> ok
      {:error, _compiled_error} -> Compact.decode(binary, apply(Schema, schema_root, []), options)
    end
  end

  defp encode(value, plan, schema_root, options) do
    case Compact.encode(value, plan, options) do
      {:ok, _binary} = ok -> ok
      {:error, _compiled_error} -> Compact.encode(value, apply(Schema, schema_root, []), options)
    end
  end
end
