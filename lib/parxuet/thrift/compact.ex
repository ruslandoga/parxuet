defmodule Parxuet.Thrift.Compact do
  @moduledoc false

  import Bitwise

  alias Parxuet.Thrift.Error
  alias Parxuet.Thrift.Schema.Enumeration
  alias Parxuet.Thrift.Schema.Field
  alias Parxuet.Thrift.Schema.Record

  defmodule State do
    @moduledoc false
    @enforce_keys [:rest, :limits]
    defstruct [:rest, :limits, offset: 0, nodes: 0]
  end

  @stop 0x00
  @boolean_true 0x01
  @boolean_false 0x02
  @i8 0x03
  @i16 0x04
  @i32 0x05
  @i64 0x06
  @double 0x07
  @binary 0x08
  @list 0x09
  @set 0x0A
  @map 0x0B
  @struct 0x0C
  @uuid 0x0D

  @default_limits [
    max_bytes: 64 * 1024 * 1024,
    max_binary_size: 64 * 1024 * 1024,
    max_collection_size: 1_000_000,
    max_depth: 64,
    max_nodes: 1_000_000
  ]

  @encode_default_limits Keyword.delete(@default_limits, :max_nodes)

  @type common_option ::
          {:max_bytes, pos_integer()}
          | {:max_binary_size, non_neg_integer()}
          | {:max_collection_size, non_neg_integer()}
          | {:max_depth, non_neg_integer()}

  @type decode_option :: common_option() | {:max_nodes, pos_integer()}

  @spec decode(binary(), term(), [decode_option()]) ::
          {:ok, term(), binary()} | {:error, Error.t()}
  def decode(binary, schema, options \\ []) when is_binary(binary) do
    limits = limits!(options)
    state = %State{rest: binary, limits: limits}

    case decode_value(state, schema, 0, []) do
      {:ok, value, %State{rest: rest}} -> {:ok, value, rest}
      {:error, %Error{} = error} -> {:error, error}
    end
  end

  @spec encode(term(), term(), [common_option()]) :: {:ok, binary()} | {:error, Error.t()}
  def encode(value, schema, options \\ []) do
    limits = limits!(options, @encode_default_limits)

    with {:ok, encoded} <- encode_value(value, schema, limits, 0, []),
         size = IO.iodata_length(encoded),
         :ok <- enforce_output_size(size, limits) do
      {:ok, IO.iodata_to_binary(encoded)}
    end
  end

  defp limits!(options), do: limits!(options, @default_limits)

  defp limits!(options, defaults) do
    options
    |> Keyword.validate!(defaults)
    |> Map.new()
    |> tap(fn limits ->
      Enum.each(limits, fn
        {_key, value} when is_integer(value) and value >= 0 ->
          :ok

        {key, value} ->
          raise ArgumentError, "#{key} must be a non-negative integer, got: #{inspect(value)}"
      end)
    end)
  end

  defp decode_value(%State{} = state, schema, depth, path) do
    with {:ok, state} <- bump_node(state, path),
         :ok <- enforce_depth(state, depth, path) do
      case resolve(schema) do
        :bool -> decode_boolean_element(state, path)
        :i8 -> decode_i8(state, path)
        :i16 -> decode_signed_integer(state, 16, path)
        :i32 -> decode_signed_integer(state, 32, path)
        :i64 -> decode_signed_integer(state, 64, path)
        :double -> decode_double(state, path)
        :binary -> decode_binary(state, false, path)
        :string -> decode_binary(state, true, path)
        {:list, element_schema} -> decode_list(state, element_schema, depth, path)
        %Enumeration{} = enumeration -> decode_enumeration(state, enumeration, path)
        %Record{} = record -> decode_record(state, record, depth, path)
      end
    end
  end

  defp decode_record(state, %Record{} = record, depth, path) do
    decode_record_fields(state, record, depth, path, 0, %{}, MapSet.new(), nil)
  end

  defp decode_record_fields(state, record, depth, path, last_id, values, seen, union_value) do
    with {:ok, <<header>>, state} <- take(state, 1, path) do
      if header == @stop do
        finish_record(state, record, path, values, seen, union_value)
      else
        delta = header >>> 4
        wire_type = header &&& 0x0F

        with :ok <- validate_wire_type(wire_type, :field, state, path),
             {:ok, field_id, state} <- decode_field_id(state, delta, last_id, path),
             {:ok, state, values, seen, union_value} <-
               decode_record_field(
                 state,
                 record,
                 field_id,
                 wire_type,
                 depth,
                 path,
                 values,
                 seen,
                 union_value
               ) do
          decode_record_fields(
            state,
            record,
            depth,
            path,
            field_id,
            values,
            seen,
            union_value
          )
        end
      end
    end
  end

  defp decode_field_id(state, 0, _last_id, path) do
    decode_signed_integer(state, 16, path)
  end

  defp decode_field_id(state, delta, last_id, path) do
    field_id = last_id + delta

    if in_signed_range?(field_id, 16) do
      {:ok, field_id, state}
    else
      error(state, :field_id_out_of_range, path, field_id)
    end
  end

  defp decode_record_field(
         state,
         %Record{} = record,
         field_id,
         wire_type,
         depth,
         path,
         values,
         seen,
         union_value
       ) do
    case record.fields_by_id do
      %{^field_id => %Field{} = field} ->
        field_path = path ++ [field.name]

        cond do
          MapSet.member?(seen, field_id) ->
            error(state, :duplicate_field, field_path, field_id)

          not wire_type_matches?(field.type, wire_type) ->
            error(state, :type_mismatch, field_path, %{
              expected: wire_type_name(wire_type_for(field.type)),
              actual: wire_type_name(wire_type)
            })

          record.union? and not is_nil(union_value) ->
            error(state, :multiple_union_fields, path, [union_tag(union_value), field.name])

          true ->
            with {:ok, value, state} <-
                   decode_field_value(state, field.type, wire_type, depth + 1, field_path) do
              seen = MapSet.put(seen, field_id)

              if record.union? do
                {:ok, state, values, seen, {field.name, value}}
              else
                {:ok, state, Map.put(values, field.name, value), seen, union_value}
              end
            end
        end

      %{} ->
        cond do
          record.union? and not is_nil(union_value) ->
            error(state, :multiple_union_fields, path, [
              union_tag(union_value),
              {:field, field_id}
            ])

          true ->
            with {:ok, state} <-
                   skip_wire_value(
                     state,
                     wire_type,
                     :field,
                     depth + 1,
                     path ++ [{:field, field_id}]
                   ) do
              union_value =
                if record.union?,
                  do: {:unknown, field_id, wire_type_name(wire_type)},
                  else: union_value

              {:ok, state, values, seen, union_value}
            end
        end
    end
  end

  defp decode_field_value(state, schema, wire_type, depth, path) do
    if resolve(schema) == :bool do
      with {:ok, state} <- bump_node(state, path),
           :ok <- enforce_depth(state, depth, path) do
        {:ok, wire_type == @boolean_true, state}
      end
    else
      decode_value(state, schema, depth, path)
    end
  end

  defp finish_record(state, %Record{union?: true}, _path, _values, _seen, union_value) do
    {:ok, union_value, state}
  end

  defp finish_record(state, %Record{} = record, path, values, seen, _union_value) do
    missing =
      for %Field{required?: true} = field <- record.fields,
          not MapSet.member?(seen, field.id),
          do: field.name

    case missing do
      [] -> {:ok, values, state}
      fields -> error(state, :missing_required_fields, path, fields)
    end
  end

  defp decode_list(state, element_schema, depth, path) do
    with {:ok, size, element_wire_type, state} <- decode_collection_header(state, path),
         :ok <- enforce_collection_size(state, size, path),
         :ok <- ensure_wire_type_matches(state, element_schema, element_wire_type, path) do
      decode_list_elements(state, element_schema, size, depth + 1, path, 0, [])
    end
  end

  defp decode_list_elements(state, _schema, 0, _depth, _path, _index, values) do
    {:ok, Enum.reverse(values), state}
  end

  defp decode_list_elements(state, schema, remaining, depth, path, index, values) do
    with {:ok, value, state} <- decode_value(state, schema, depth, path ++ [index]) do
      decode_list_elements(state, schema, remaining - 1, depth, path, index + 1, [value | values])
    end
  end

  defp decode_collection_header(state, path) do
    with {:ok, <<header>>, state} <- take(state, 1, path) do
      compact_size = header >>> 4
      element_wire_type = header &&& 0x0F

      with :ok <- validate_wire_type(element_wire_type, :element, state, path) do
        if compact_size == 15 do
          with {:ok, size, state} <- read_unsigned_varint(state, 5, 0x7FFF_FFFF, path) do
            {:ok, size, element_wire_type, state}
          end
        else
          {:ok, compact_size, element_wire_type, state}
        end
      end
    end
  end

  defp decode_boolean_element(state, path) do
    with {:ok, <<value>>, state} <- take(state, 1, path) do
      case value do
        @boolean_true -> {:ok, true, state}
        @boolean_false -> {:ok, false, state}
        other -> error(state, :invalid_boolean, path, other)
      end
    end
  end

  defp decode_i8(state, path) do
    with {:ok, <<value::signed-integer-size(8)>>, state} <- take(state, 1, path) do
      {:ok, value, state}
    end
  end

  defp decode_signed_integer(state, bits, path) do
    {max_bytes, max_unsigned} = integer_wire_bounds(bits)

    with {:ok, unsigned, state} <-
           read_unsigned_varint(state, max_bytes, max_unsigned, path) do
      value = bxor(unsigned >>> 1, -(unsigned &&& 1))

      if in_signed_range?(value, bits) do
        {:ok, value, state}
      else
        error(state, :integer_out_of_range, path, %{bits: bits, value: value})
      end
    end
  end

  defp decode_enumeration(state, %Enumeration{} = enumeration, path) do
    with {:ok, value, state} <- decode_signed_integer(state, 32, path) do
      {:ok, Map.get(enumeration.by_value, value, {:unknown, value}), state}
    end
  end

  defp decode_double(state, path) do
    with {:ok, <<bits::unsigned-little-integer-size(64)>> = encoded, state} <-
           take(state, 8, path) do
      exponent = bits >>> 52 &&& 0x7FF
      fraction = bits &&& 0x000F_FFFF_FFFF_FFFF

      value =
        cond do
          exponent != 0x7FF ->
            <<number::float-little-size(64)>> = encoded
            number

          fraction != 0 ->
            {:nan, bits}

          bits >>> 63 == 0 ->
            :positive_infinity

          true ->
            :negative_infinity
        end

      {:ok, value, state}
    end
  end

  defp decode_binary(state, string?, path) do
    with {:ok, size, state} <- read_unsigned_varint(state, 5, 0x7FFF_FFFF, path),
         :ok <- enforce_binary_size(state, size, path),
         {:ok, value, state} <- take(state, size, path),
         :ok <- maybe_validate_utf8(state, value, string?, path) do
      {:ok, value, state}
    end
  end

  defp read_unsigned_varint(state, max_bytes, max_value, path) do
    read_unsigned_varint(state, max_bytes, max_value, path, 0, 0, 0)
  end

  defp read_unsigned_varint(state, max_bytes, max_value, path, count, shift, result) do
    if count >= max_bytes do
      error(state, :varint_overflow, path, %{max_bytes: max_bytes})
    else
      with {:ok, <<byte>>, state} <- take(state, 1, path) do
        value = result ||| (byte &&& 0x7F) <<< shift

        cond do
          value > max_value ->
            error(state, :varint_overflow, path, %{max_value: max_value})

          (byte &&& 0x80) == 0 ->
            {:ok, value, state}

          true ->
            read_unsigned_varint(state, max_bytes, max_value, path, count + 1, shift + 7, value)
        end
      end
    end
  end

  defp skip_wire_value(state, wire_type, context, depth, path) do
    with {:ok, state} <- bump_node(state, path),
         :ok <- enforce_depth(state, depth, path) do
      case wire_type do
        type when type in [@boolean_true, @boolean_false] -> skip_boolean(state, context, path)
        @i8 -> skip_bytes(state, 1, path)
        @i16 -> skip_varint(state, 3, 0xFFFF, path)
        @i32 -> skip_varint(state, 5, 0xFFFF_FFFF, path)
        @i64 -> skip_varint(state, 10, 0xFFFF_FFFF_FFFF_FFFF, path)
        @double -> skip_bytes(state, 8, path)
        @binary -> skip_binary(state, path)
        type when type in [@list, @set] -> skip_collection(state, depth, path)
        @map -> skip_map(state, depth, path)
        @struct -> skip_struct(state, depth, path)
        @uuid -> skip_bytes(state, 16, path)
      end
    end
  end

  defp skip_boolean(state, :field, _path), do: {:ok, state}

  defp skip_boolean(state, :element, path) do
    with {:ok, <<value>>, state} <- take(state, 1, path) do
      if value in [@boolean_true, @boolean_false] do
        {:ok, state}
      else
        error(state, :invalid_boolean, path, value)
      end
    end
  end

  defp skip_bytes(state, size, path) do
    with {:ok, _bytes, state} <- take(state, size, path), do: {:ok, state}
  end

  defp skip_varint(state, max_bytes, max_value, path) do
    with {:ok, _value, state} <- read_unsigned_varint(state, max_bytes, max_value, path),
         do: {:ok, state}
  end

  defp skip_binary(state, path) do
    with {:ok, size, state} <- read_unsigned_varint(state, 5, 0x7FFF_FFFF, path),
         :ok <- enforce_binary_size(state, size, path),
         {:ok, _value, state} <- take(state, size, path) do
      {:ok, state}
    end
  end

  defp skip_collection(state, depth, path) do
    with {:ok, size, wire_type, state} <- decode_collection_header(state, path),
         :ok <- enforce_collection_size(state, size, path) do
      skip_collection_elements(state, size, wire_type, depth + 1, path, 0)
    end
  end

  defp skip_collection_elements(state, 0, _wire_type, _depth, _path, _index), do: {:ok, state}

  defp skip_collection_elements(state, remaining, wire_type, depth, path, index) do
    with {:ok, state} <-
           skip_wire_value(state, wire_type, :element, depth, path ++ [index]) do
      skip_collection_elements(state, remaining - 1, wire_type, depth, path, index + 1)
    end
  end

  defp skip_map(state, depth, path) do
    with {:ok, size, state} <- read_unsigned_varint(state, 5, 0x7FFF_FFFF, path),
         :ok <- enforce_collection_size(state, size, path) do
      if size == 0 do
        {:ok, state}
      else
        with {:ok, <<types>>, state} <- take(state, 1, path),
             key_type = types >>> 4,
             value_type = types &&& 0x0F,
             :ok <- validate_wire_type(key_type, :element, state, path),
             :ok <- validate_wire_type(value_type, :element, state, path) do
          skip_map_entries(state, size, key_type, value_type, depth + 1, path, 0)
        end
      end
    end
  end

  defp skip_map_entries(state, 0, _key_type, _value_type, _depth, _path, _index),
    do: {:ok, state}

  defp skip_map_entries(state, remaining, key_type, value_type, depth, path, index) do
    with {:ok, state} <-
           skip_wire_value(state, key_type, :element, depth, path ++ [index, :key]),
         {:ok, state} <-
           skip_wire_value(state, value_type, :element, depth, path ++ [index, :value]) do
      skip_map_entries(state, remaining - 1, key_type, value_type, depth, path, index + 1)
    end
  end

  defp skip_struct(state, depth, path) do
    skip_struct_fields(state, depth, path, 0)
  end

  defp skip_struct_fields(state, depth, path, last_id) do
    with {:ok, <<header>>, state} <- take(state, 1, path) do
      if header == @stop do
        {:ok, state}
      else
        delta = header >>> 4
        wire_type = header &&& 0x0F

        with :ok <- validate_wire_type(wire_type, :field, state, path),
             {:ok, field_id, state} <- decode_field_id(state, delta, last_id, path),
             {:ok, state} <-
               skip_wire_value(state, wire_type, :field, depth + 1, path ++ [{:field, field_id}]) do
          skip_struct_fields(state, depth, path, field_id)
        end
      end
    end
  end

  defp encode_value(value, schema, limits, depth, path) do
    with :ok <- enforce_encode_depth(depth, limits, path) do
      case resolve(schema) do
        :bool -> encode_boolean_element(value, path)
        :i8 -> encode_i8(value, path)
        :i16 -> encode_signed_integer(value, 16, path)
        :i32 -> encode_signed_integer(value, 32, path)
        :i64 -> encode_signed_integer(value, 64, path)
        :double -> encode_double(value, path)
        :binary -> encode_binary(value, false, limits, path)
        :string -> encode_binary(value, true, limits, path)
        {:list, element_schema} -> encode_list(value, element_schema, limits, depth, path)
        %Enumeration{} = enumeration -> encode_enumeration(value, enumeration, path)
        %Record{union?: true} = union -> encode_union(value, union, limits, depth, path)
        %Record{} = record -> encode_record(value, record, limits, depth, path)
      end
    end
  end

  defp encode_record(value, %Record{} = record, limits, depth, path) when is_map(value) do
    known_names = MapSet.new(record.fields, & &1.name)
    unknown = Enum.reject(Map.keys(value), &MapSet.member?(known_names, &1))

    missing =
      for %Field{required?: true, name: name} <- record.fields,
          not Map.has_key?(value, name),
          do: name

    cond do
      unknown != [] ->
        encode_error(:unknown_fields, path, unknown)

      missing != [] ->
        encode_error(:missing_required_fields, path, missing)

      true ->
        present_fields =
          for %Field{name: name} = field <- record.fields,
              Map.has_key?(value, name),
              do: {field, Map.fetch!(value, name)}

        encode_fields(present_fields, limits, depth, path, 0, [])
    end
  end

  defp encode_record(value, %Record{}, _limits, _depth, path) do
    encode_error(:invalid_value, path, %{expected: :map, actual: value})
  end

  defp encode_union(nil, %Record{}, _limits, _depth, _path), do: {:ok, <<@stop>>}

  defp encode_union({tag, value}, %Record{} = union, limits, depth, path) when is_atom(tag) do
    case Enum.find(union.fields, &(&1.name == tag)) do
      nil -> encode_error(:unknown_union_field, path, tag)
      field -> encode_fields([{field, value}], limits, depth, path, 0, [])
    end
  end

  defp encode_union(value, %Record{}, _limits, _depth, path) do
    encode_error(:invalid_value, path, %{expected: :tagged_union, actual: value})
  end

  defp encode_fields([], _limits, _depth, _path, _last_id, encoded) do
    {:ok, [Enum.reverse(encoded), <<@stop>>]}
  end

  defp encode_fields([{%Field{} = field, value} | fields], limits, depth, path, last_id, encoded) do
    field_path = path ++ [field.name]

    if is_nil(value) do
      encode_error(:invalid_value, field_path, :nil_is_not_a_thrift_value)
    else
      with {:ok, wire_type, encoded_value} <-
             encode_field_value(value, field.type, limits, depth + 1, field_path),
           {:ok, header} <- encode_field_header(field.id, last_id, wire_type, field_path) do
        encode_fields(fields, limits, depth, path, field.id, [encoded_value, header | encoded])
      end
    end
  end

  defp encode_field_value(value, schema, limits, depth, path) do
    if resolve(schema) == :bool do
      with :ok <- enforce_encode_depth(depth, limits, path) do
        if is_boolean(value) do
          {:ok, if(value, do: @boolean_true, else: @boolean_false), []}
        else
          encode_error(:invalid_value, path, %{expected: :boolean, actual: value})
        end
      end
    else
      with {:ok, encoded} <- encode_value(value, schema, limits, depth, path) do
        {:ok, wire_type_for(schema), encoded}
      end
    end
  end

  defp encode_field_header(field_id, last_id, wire_type, path) do
    if in_signed_range?(field_id, 16) do
      delta = field_id - last_id

      if delta in 1..15 do
        {:ok, <<delta <<< 4 ||| wire_type>>}
      else
        with {:ok, encoded_id} <- encode_signed_integer(field_id, 16, path) do
          {:ok, [<<wire_type>>, encoded_id]}
        end
      end
    else
      encode_error(:integer_out_of_range, path, %{bits: 16, value: field_id})
    end
  end

  defp encode_list(values, element_schema, limits, depth, path) when is_list(values) do
    size = length(values)

    with :ok <- enforce_encode_collection_size(size, limits, path),
         element_wire_type = wire_type_for(element_schema),
         {:ok, header} <- encode_collection_header(size, element_wire_type),
         {:ok, elements} <-
           encode_list_elements(values, element_schema, limits, depth + 1, path, 0, []) do
      {:ok, [header, Enum.reverse(elements)]}
    end
  end

  defp encode_list(value, _schema, _limits, _depth, path) do
    encode_error(:invalid_value, path, %{expected: :list, actual: value})
  end

  defp encode_list_elements([], _schema, _limits, _depth, _path, _index, encoded),
    do: {:ok, encoded}

  defp encode_list_elements([value | values], schema, limits, depth, path, index, encoded) do
    with {:ok, value} <- encode_value(value, schema, limits, depth, path ++ [index]) do
      encode_list_elements(values, schema, limits, depth, path, index + 1, [value | encoded])
    end
  end

  defp encode_collection_header(size, wire_type) when size <= 14 do
    {:ok, <<size <<< 4 ||| canonical_collection_wire_type(wire_type)>>}
  end

  defp encode_collection_header(size, wire_type) do
    {:ok, [<<0xF0 ||| canonical_collection_wire_type(wire_type)>>, encode_unsigned_varint(size)]}
  end

  defp encode_boolean_element(true, _path), do: {:ok, <<@boolean_true>>}
  defp encode_boolean_element(false, _path), do: {:ok, <<@boolean_false>>}

  defp encode_boolean_element(value, path) do
    encode_error(:invalid_value, path, %{expected: :boolean, actual: value})
  end

  defp encode_i8(value, _path) when is_integer(value) and value >= -128 and value <= 127 do
    {:ok, <<value::signed-integer-size(8)>>}
  end

  defp encode_i8(value, path) do
    encode_error(:integer_out_of_range, path, %{bits: 8, value: value})
  end

  defp encode_signed_integer(value, bits, path) when is_integer(value) do
    if in_signed_range?(value, bits) do
      unsigned = if value < 0, do: -2 * value - 1, else: 2 * value
      {:ok, encode_unsigned_varint(unsigned)}
    else
      encode_error(:integer_out_of_range, path, %{bits: bits, value: value})
    end
  end

  defp encode_signed_integer(value, bits, path) do
    encode_error(:invalid_value, path, %{expected: {:integer, bits}, actual: value})
  end

  defp encode_enumeration(value, %Enumeration{} = enumeration, path) do
    integer =
      cond do
        is_atom(value) -> Map.get(enumeration.by_name, value, :unknown)
        is_integer(value) -> value
        match?({:unknown, integer} when is_integer(integer), value) -> elem(value, 1)
        true -> :invalid
      end

    case integer do
      :unknown -> encode_error(:unknown_enum_name, path, value)
      :invalid -> encode_error(:invalid_value, path, %{expected: enumeration.name, actual: value})
      integer -> encode_signed_integer(integer, 32, path)
    end
  end

  defp encode_double(value, _path) when is_float(value),
    do: {:ok, <<value::float-little-size(64)>>}

  defp encode_double(:positive_infinity, _path), do: {:ok, <<0x7FF0_0000_0000_0000::little-64>>}
  defp encode_double(:negative_infinity, _path), do: {:ok, <<0xFFF0_0000_0000_0000::little-64>>}

  defp encode_double({:nan, bits}, path)
       when is_integer(bits) and bits >= 0 and bits < 1 <<< 64 do
    exponent = bits >>> 52 &&& 0x7FF
    fraction = bits &&& 0x000F_FFFF_FFFF_FFFF

    if exponent == 0x7FF and fraction != 0 do
      {:ok, <<bits::unsigned-little-integer-size(64)>>}
    else
      encode_error(:invalid_nan_bits, path, bits)
    end
  end

  defp encode_double(value, path) do
    encode_error(:invalid_value, path, %{expected: :double, actual: value})
  end

  defp encode_binary(value, string?, limits, path) when is_binary(value) do
    with :ok <- enforce_encode_binary_size(byte_size(value), limits, path),
         :ok <- maybe_validate_utf8_for_encode(value, string?, path) do
      {:ok, [encode_unsigned_varint(byte_size(value)), value]}
    end
  end

  defp encode_binary(value, _string?, _limits, path) do
    encode_error(:invalid_value, path, %{expected: :binary, actual: value})
  end

  defp encode_unsigned_varint(value) when value < 0x80, do: <<value>>

  defp encode_unsigned_varint(value) do
    [<<(value &&& 0x7F) ||| 0x80>>, encode_unsigned_varint(value >>> 7)]
  end

  defp resolve({:ref, module, function}), do: resolve(apply(module, function, []))
  defp resolve(schema), do: schema

  defp wire_type_for(schema) do
    case resolve(schema) do
      :bool -> @boolean_true
      :i8 -> @i8
      :i16 -> @i16
      :i32 -> @i32
      :i64 -> @i64
      :double -> @double
      :binary -> @binary
      :string -> @binary
      {:list, _schema} -> @list
      %Enumeration{} -> @i32
      %Record{} -> @struct
    end
  end

  defp wire_type_matches?(schema, wire_type) do
    case wire_type_for(schema) do
      @boolean_true -> wire_type in [@boolean_true, @boolean_false]
      expected -> expected == wire_type
    end
  end

  defp ensure_wire_type_matches(state, schema, wire_type, path) do
    if wire_type_matches?(schema, wire_type) do
      :ok
    else
      error(state, :type_mismatch, path, %{
        expected: wire_type_name(wire_type_for(schema)),
        actual: wire_type_name(wire_type)
      })
    end
  end

  defp canonical_collection_wire_type(type) when type in [@boolean_true, @boolean_false],
    do: @boolean_true

  defp canonical_collection_wire_type(type), do: type

  defp validate_wire_type(type, context, state, path) do
    valid =
      case context do
        :field -> type in @boolean_true..@uuid
        :element -> type in @boolean_true..@uuid
      end

    if valid, do: :ok, else: error(state, :invalid_wire_type, path, type)
  end

  defp wire_type_name(@stop), do: :stop
  defp wire_type_name(@boolean_true), do: :boolean_true
  defp wire_type_name(@boolean_false), do: :boolean_false
  defp wire_type_name(@i8), do: :i8
  defp wire_type_name(@i16), do: :i16
  defp wire_type_name(@i32), do: :i32
  defp wire_type_name(@i64), do: :i64
  defp wire_type_name(@double), do: :double
  defp wire_type_name(@binary), do: :binary
  defp wire_type_name(@list), do: :list
  defp wire_type_name(@set), do: :set
  defp wire_type_name(@map), do: :map
  defp wire_type_name(@struct), do: :struct
  defp wire_type_name(@uuid), do: :uuid
  defp wire_type_name(other), do: {:unknown, other}

  defp union_tag({tag, _value}), do: tag
  defp union_tag({:unknown, id, _type}), do: {:field, id}

  defp integer_wire_bounds(16), do: {3, 0xFFFF}
  defp integer_wire_bounds(32), do: {5, 0xFFFF_FFFF}
  defp integer_wire_bounds(64), do: {10, 0xFFFF_FFFF_FFFF_FFFF}

  defp in_signed_range?(value, bits) when is_integer(value) do
    minimum = -(1 <<< (bits - 1))
    maximum = (1 <<< (bits - 1)) - 1
    value >= minimum and value <= maximum
  end

  defp maybe_validate_utf8(_state, _value, false, _path), do: :ok

  defp maybe_validate_utf8(state, value, true, path) do
    if String.valid?(value), do: :ok, else: error(state, :invalid_utf8, path, nil)
  end

  defp maybe_validate_utf8_for_encode(_value, false, _path), do: :ok

  defp maybe_validate_utf8_for_encode(value, true, path) do
    if String.valid?(value), do: :ok, else: encode_error(:invalid_utf8, path, nil)
  end

  defp enforce_depth(state, depth, path) do
    if depth <= state.limits.max_depth do
      :ok
    else
      error(state, :depth_limit, path, %{limit: state.limits.max_depth})
    end
  end

  defp enforce_encode_depth(depth, limits, path) do
    if depth <= limits.max_depth do
      :ok
    else
      encode_error(:depth_limit, path, %{limit: limits.max_depth})
    end
  end

  defp enforce_binary_size(state, size, path) do
    if size <= state.limits.max_binary_size do
      :ok
    else
      error(state, :binary_size_limit, path, %{size: size, limit: state.limits.max_binary_size})
    end
  end

  defp enforce_encode_binary_size(size, limits, path) do
    if size <= limits.max_binary_size do
      :ok
    else
      encode_error(:binary_size_limit, path, %{size: size, limit: limits.max_binary_size})
    end
  end

  defp enforce_collection_size(state, size, path) do
    if size <= state.limits.max_collection_size do
      :ok
    else
      error(state, :collection_size_limit, path, %{
        size: size,
        limit: state.limits.max_collection_size
      })
    end
  end

  defp enforce_encode_collection_size(size, limits, path) do
    if size <= limits.max_collection_size do
      :ok
    else
      encode_error(:collection_size_limit, path, %{size: size, limit: limits.max_collection_size})
    end
  end

  defp enforce_output_size(size, limits) do
    if size <= limits.max_bytes do
      :ok
    else
      encode_error(:byte_limit, [], %{size: size, limit: limits.max_bytes})
    end
  end

  defp bump_node(%State{} = state, path) do
    nodes = state.nodes + 1

    if nodes <= state.limits.max_nodes do
      {:ok, %{state | nodes: nodes}}
    else
      error(state, :node_limit, path, %{limit: state.limits.max_nodes})
    end
  end

  defp take(%State{} = state, size, path) when is_integer(size) and size >= 0 do
    cond do
      state.offset + size > state.limits.max_bytes ->
        error(state, :byte_limit, path, %{limit: state.limits.max_bytes})

      byte_size(state.rest) < size ->
        error(state, :truncated, path, %{needed: size, available: byte_size(state.rest)})

      true ->
        <<value::binary-size(^size), rest::binary>> = state.rest
        {:ok, value, %{state | rest: rest, offset: state.offset + size}}
    end
  end

  defp error(%State{} = state, reason, path, details) do
    {:error, %Error{reason: reason, offset: state.offset, path: path, details: details}}
  end

  defp encode_error(reason, path, details) do
    {:error, %Error{reason: reason, offset: nil, path: path, details: details}}
  end
end
