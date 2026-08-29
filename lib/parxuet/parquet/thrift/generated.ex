defmodule Parxuet.Parquet.Thrift.Generated do
  @moduledoc false

  use Parxuet.Thrift.CodecGenerator,
    schema_module: Parxuet.Parquet.Thrift.Schema,
    roots: [
      :file_metadata,
      :page_header,
      :schema_element,
      :file_crypto_metadata,
      :bloom_filter_header,
      :offset_index,
      :column_index
    ]
end
