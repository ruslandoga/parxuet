defmodule Parxuet.Native do
  @moduledoc """
  Experimental Arrow Rust-backed Parquet footer codec.

  The safe entry points first decode with Parxuet's bounded, schema-aware
  Compact Protocol decoder and validate Parquet's flattened schema and row
  group shape. Only that validated, exact footer prefix is passed to Arrow.

  Decoding returns an opaque native resource. `copy_original_footer/1` and
  `decode_and_copy_original/1` preserve the validated original payload
  byte-for-byte, including fields Arrow does not expose semantically. Use
  `encode_canonical_footer/1` to exercise Arrow's public metadata writer; that
  operation is semantic and can normalize or omit fields documented by Arrow.

  All native functions run on dirty CPU schedulers.

  Resource destruction is performed by the BEAM's ordinary resource finalizer,
  not a dirty NIF. Keep large-resource concurrency conservative until the
  prototype gains lifecycle-aware background cleanup.
  """

  alias Parxuet.Native.Nif
  alias Parxuet.Parquet.Thrift

  @max_footer_bytes 64 * 1024 * 1024
  @max_schema_elements 8_192
  @max_leaf_columns 8_192
  @max_row_groups 100_000
  @max_column_chunks 131_072
  @max_schema_depth 64
  @max_expanded_path_bytes 64 * 1024 * 1024

  # Keep the generic decoder's allocation ceiling at or below the largest
  # Parquet collection accepted by the semantic checks below.
  @thrift_options [
    max_bytes: @max_footer_bytes,
    max_binary_size: @max_footer_bytes,
    max_collection_size: @max_column_chunks,
    max_depth: 64,
    max_nodes: 1_000_000
  ]

  @opaque metadata_resource :: reference()
  @type decode_error :: Parxuet.Thrift.Error.t() | {:invalid_parquet_metadata, term()} | atom()

  @doc """
  Safely decodes exactly one Thrift Compact Protocol `FileMetaData` payload.

  The pure decoder checks field wire types and generic limits. A second,
  iterative pass bounds the flattened Parquet schema and verifies that it is
  exactly one preorder tree whose leaf count matches every row group.
  """
  @spec decode_footer(binary()) ::
          {:ok, metadata_resource()} | {:error, decode_error() | String.t()}
  def decode_footer(binary) when is_binary(binary) do
    with :ok <- validate_size(binary),
         {:ok, validated_prefix} <- prevalidate_footer(binary) do
      Nif.decode_metadata_unchecked_dirty(validated_prefix)
    end
  end

  @doc """
  Decodes through Arrow without Parxuet's schema-aware prevalidation.

  This is only for controlled benchmarks and already-trusted footer bytes. A
  bug in the native dependency, malformed type header, allocator failure, or
  unexpectedly expensive input can terminate the whole BEAM VM. Prefer
  `decode_footer/1` for application data.
  """
  @spec unsafe_decode_footer(binary()) ::
          {:ok, metadata_resource()} | {:error, :footer_too_large | String.t()}
  def unsafe_decode_footer(binary) when is_binary(binary) do
    with :ok <- validate_size(binary) do
      Nif.decode_metadata_unchecked_dirty(binary)
    end
  end

  @spec summary(metadata_resource()) :: map()
  def summary(resource), do: Nif.metadata_summary_dirty(resource)

  @doc "Returns the validated original footer payload byte-for-byte."
  @spec copy_original_footer(metadata_resource()) :: {:ok, binary()} | {:error, String.t()}
  def copy_original_footer(resource), do: Nif.copy_original_dirty(resource)

  @doc "Encodes the semantic Arrow metadata through `ParquetMetaDataWriter`."
  @spec encode_canonical_footer(metadata_resource()) ::
          {:ok, binary()} | {:error, String.t()}
  def encode_canonical_footer(resource), do: Nif.encode_canonical_dirty(resource)

  @doc "Safely validates and reproduces an exact footer payload."
  @spec decode_and_copy_original(binary()) ::
          {:ok, binary()} | {:error, decode_error() | String.t()}
  def decode_and_copy_original(binary) when is_binary(binary) do
    with :ok <- validate_size(binary),
         {:ok, validated_prefix} <- prevalidate_footer(binary) do
      Nif.decode_and_copy_original_unchecked_dirty(validated_prefix)
    end
  end

  @doc """
  Reproduces a footer without Parxuet's schema-aware prevalidation.

  This has the same VM-termination caveat as `unsafe_decode_footer/1` and is
  intended only for controlled benchmark inputs.
  """
  @spec unsafe_decode_and_copy_original(binary()) ::
          {:ok, binary()} | {:error, :footer_too_large | String.t()}
  def unsafe_decode_and_copy_original(binary) when is_binary(binary) do
    with :ok <- validate_size(binary) do
      Nif.decode_and_copy_original_unchecked_dirty(binary)
    end
  end

  @doc "Safely validates and re-encodes a footer through Arrow's metadata writer."
  @spec decode_and_encode_canonical(binary()) ::
          {:ok, binary()} | {:error, decode_error() | String.t()}
  def decode_and_encode_canonical(binary) when is_binary(binary) do
    with :ok <- validate_size(binary),
         {:ok, validated_prefix} <- prevalidate_footer(binary) do
      Nif.decode_and_encode_canonical_unchecked_dirty(validated_prefix)
    end
  end

  @doc """
  Canonically re-encodes without Parxuet's schema-aware prevalidation.

  This has the same VM-termination caveat as `unsafe_decode_footer/1` and is
  intended only for controlled benchmark inputs.
  """
  @spec unsafe_decode_and_encode_canonical(binary()) ::
          {:ok, binary()} | {:error, :footer_too_large | String.t()}
  def unsafe_decode_and_encode_canonical(binary) when is_binary(binary) do
    with :ok <- validate_size(binary) do
      Nif.decode_and_encode_canonical_unchecked_dirty(binary)
    end
  end

  defp prevalidate_footer(binary) do
    case Thrift.decode_file_metadata(binary, @thrift_options) do
      {:ok, metadata, remainder} ->
        consumed = byte_size(binary) - byte_size(remainder)
        validated_prefix = binary_part(binary, 0, consumed)

        with :ok <- require_no_remainder(remainder),
             :ok <- validate_parquet_shape(metadata) do
          {:ok, validated_prefix}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  defp require_no_remainder(<<>>), do: :ok

  defp require_no_remainder(remainder) do
    invalid({:trailing_bytes, byte_size(remainder)})
  end

  defp validate_parquet_shape(%{schema: schema, row_groups: row_groups})
       when is_list(schema) and is_list(row_groups) do
    with {:ok, schema_count} <- bounded_length(schema, @max_schema_elements, :schema_elements),
         :ok <- require_nonempty_schema(schema_count),
         {:ok, leaf_count} <- validate_flattened_schema(schema),
         :ok <- require_limit(leaf_count, @max_leaf_columns, :leaf_columns),
         {:ok, _row_group_count} <- bounded_length(row_groups, @max_row_groups, :row_groups),
         :ok <- validate_row_groups(row_groups, leaf_count, 0) do
      :ok
    end
  end

  defp validate_parquet_shape(_metadata), do: invalid(:missing_schema_or_row_groups)

  defp require_nonempty_schema(0), do: invalid(:empty_schema)
  defp require_nonempty_schema(_count), do: :ok

  # Parquet stores the schema as one flattened preorder tree. Frames contain
  # the number of unvisited children, the expanded name-byte count for the
  # parent path, and its logical depth. This walk is tail recursive and does
  # not build any path lists or recurse according to attacker-controlled depth.
  defp validate_flattened_schema([root | rest]) do
    with {:ok, children, name_bytes} <- schema_element(root, true),
         :ok <- require_limit(1, @max_schema_depth, :schema_depth) do
      stack =
        if is_integer(children) and children > 0,
          do: [{children, name_bytes, 1}],
          else: []

      leaves = if children == :leaf, do: 1, else: 0
      path_bytes = if children == :leaf, do: name_bytes, else: 0
      walk_flattened_schema(rest, stack, leaves, path_bytes)
    end
  end

  defp walk_flattened_schema([], [], leaves, _path_bytes), do: {:ok, leaves}

  defp walk_flattened_schema([], _unfinished, _leaves, _path_bytes) do
    invalid(:incomplete_schema_tree)
  end

  defp walk_flattened_schema([_element | _rest], [], _leaves, _path_bytes) do
    invalid(:multiple_schema_roots)
  end

  defp walk_flattened_schema(
         [element | rest],
         [{remaining, parent_path_bytes, parent_depth} | ancestors],
         leaves,
         path_bytes
       )
       when remaining > 0 do
    with {:ok, children, name_bytes} <- schema_element(element, false),
         {:ok, expanded_name_bytes} <- checked_add(parent_path_bytes, name_bytes, :path_bytes),
         {:ok, depth} <- checked_add(parent_depth, 1, :schema_depth),
         :ok <- require_limit(depth, @max_schema_depth, :schema_depth),
         {:ok, leaves} <- maybe_add_leaf(leaves, children),
         {:ok, path_bytes} <- maybe_add_path(path_bytes, children, expanded_name_bytes) do
      parent = {remaining - 1, parent_path_bytes, parent_depth}

      stack =
        if is_integer(children) and children > 0 do
          [{children, expanded_name_bytes, depth}, parent | ancestors]
        else
          [parent | ancestors]
        end
        |> drop_finished_frames()

      walk_flattened_schema(rest, stack, leaves, path_bytes)
    end
  end

  defp schema_element(%{name: name} = element, root?) when is_binary(name) do
    type? = Map.has_key?(element, :type)

    case {root?, type?, Map.get(element, :num_children, :absent)} do
      {true, false, children} when is_integer(children) and children >= 0 ->
        {:ok, children, byte_size(name)}

      {true, _, _children} ->
        invalid(:invalid_schema_root)

      {false, true, children} when children in [:absent, nil, 0] ->
        # parquet-cpp historically writes num_children = 0 on primitives, and
        # Arrow intentionally accepts it for compatibility.
        {:ok, :leaf, byte_size(name)}

      {false, true, children} ->
        invalid({:primitive_with_children, children})

      {false, false, children} when is_integer(children) and children >= 0 ->
        {:ok, children, byte_size(name)}

      {false, false, children} ->
        invalid({:invalid_num_children, children})
    end
  end

  defp schema_element(_element, _root?), do: invalid(:invalid_schema_element)

  defp maybe_add_leaf(leaves, :leaf) do
    with {:ok, leaves} <- checked_add(leaves, 1, :leaf_columns),
         :ok <- require_limit(leaves, @max_leaf_columns, :leaf_columns) do
      {:ok, leaves}
    end
  end

  defp maybe_add_leaf(leaves, _children), do: {:ok, leaves}

  defp maybe_add_path(total, :leaf, expanded_name_bytes) do
    with {:ok, total} <- checked_add(total, expanded_name_bytes, :expanded_path_bytes),
         :ok <- require_limit(total, @max_expanded_path_bytes, :expanded_path_bytes) do
      {:ok, total}
    end
  end

  defp maybe_add_path(total, _children, _expanded_name_bytes), do: {:ok, total}

  defp drop_finished_frames([{0, _path_bytes, _depth} | rest]),
    do: drop_finished_frames(rest)

  defp drop_finished_frames(stack), do: stack

  defp validate_row_groups([], _leaf_count, _total_chunks), do: :ok

  defp validate_row_groups([%{columns: columns} | rest], leaf_count, total_chunks)
       when is_list(columns) do
    with {:ok, column_count} <- bounded_length(columns, leaf_count, :columns_in_row_group),
         :ok <- require_equal(column_count, leaf_count, :row_group_column_count),
         {:ok, total_chunks} <- checked_add(total_chunks, column_count, :column_chunks),
         :ok <- require_limit(total_chunks, @max_column_chunks, :column_chunks) do
      validate_row_groups(rest, leaf_count, total_chunks)
    end
  end

  defp validate_row_groups([_row_group | _rest], _leaf_count, _total_chunks) do
    invalid(:invalid_row_group)
  end

  defp bounded_length(list, limit, label), do: bounded_length(list, limit, label, 0)
  defp bounded_length([], _limit, _label, count), do: {:ok, count}

  defp bounded_length([_ | rest], limit, label, count) when count < limit,
    do: bounded_length(rest, limit, label, count + 1)

  defp bounded_length([_ | _], limit, label, _count), do: invalid({:limit, label, limit})

  defp require_equal(value, value, _label), do: :ok
  defp require_equal(actual, expected, label), do: invalid({:mismatch, label, actual, expected})

  defp checked_add(left, right, _label)
       when is_integer(left) and is_integer(right) and left >= 0 and right >= 0,
       do: {:ok, left + right}

  defp checked_add(_left, _right, label), do: invalid({:invalid_count, label})

  defp require_limit(value, limit, _label) when value <= limit, do: :ok
  defp require_limit(_value, limit, label), do: invalid({:limit, label, limit})

  defp invalid(reason), do: {:error, {:invalid_parquet_metadata, reason}}

  defp validate_size(binary) when byte_size(binary) <= @max_footer_bytes, do: :ok
  defp validate_size(_binary), do: {:error, :footer_too_large}
end
