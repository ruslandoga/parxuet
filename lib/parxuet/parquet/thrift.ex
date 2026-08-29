defmodule Parxuet.Parquet.Thrift do
  @moduledoc false

  alias Parxuet.Parquet.Thrift.Schema
  alias Parxuet.Thrift.Compact
  alias Parxuet.Thrift.Error

  @type decode_result :: {:ok, map() | tuple() | nil, binary()} | {:error, Error.t()}

  @spec decode_file_metadata(binary(), keyword()) :: decode_result()
  def decode_file_metadata(binary, options \\ []) do
    Compact.decode(binary, Schema.file_metadata(), options)
  end

  @spec encode_file_metadata(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_file_metadata(metadata, options \\ []) do
    Compact.encode(metadata, Schema.file_metadata(), options)
  end

  @spec decode_page_header(binary(), keyword()) :: decode_result()
  def decode_page_header(binary, options \\ []) do
    Compact.decode(binary, Schema.page_header(), options)
  end

  @spec encode_page_header(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_page_header(header, options \\ []) do
    Compact.encode(header, Schema.page_header(), options)
  end

  @spec decode_schema_element(binary(), keyword()) :: decode_result()
  def decode_schema_element(binary, options \\ []) do
    Compact.decode(binary, Schema.schema_element(), options)
  end

  @spec encode_schema_element(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_schema_element(element, options \\ []) do
    Compact.encode(element, Schema.schema_element(), options)
  end

  @spec decode_file_crypto_metadata(binary(), keyword()) :: decode_result()
  def decode_file_crypto_metadata(binary, options \\ []) do
    Compact.decode(binary, Schema.file_crypto_metadata(), options)
  end

  @spec encode_file_crypto_metadata(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_file_crypto_metadata(metadata, options \\ []) do
    Compact.encode(metadata, Schema.file_crypto_metadata(), options)
  end

  @spec decode_bloom_filter_header(binary(), keyword()) :: decode_result()
  def decode_bloom_filter_header(binary, options \\ []) do
    Compact.decode(binary, Schema.bloom_filter_header(), options)
  end

  @spec encode_bloom_filter_header(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_bloom_filter_header(header, options \\ []) do
    Compact.encode(header, Schema.bloom_filter_header(), options)
  end

  @spec decode_offset_index(binary(), keyword()) :: decode_result()
  def decode_offset_index(binary, options \\ []) do
    Compact.decode(binary, Schema.offset_index(), options)
  end

  @spec encode_offset_index(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_offset_index(index, options \\ []) do
    Compact.encode(index, Schema.offset_index(), options)
  end

  @spec decode_column_index(binary(), keyword()) :: decode_result()
  def decode_column_index(binary, options \\ []) do
    Compact.decode(binary, Schema.column_index(), options)
  end

  @spec encode_column_index(map(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def encode_column_index(index, options \\ []) do
    Compact.encode(index, Schema.column_index(), options)
  end
end
