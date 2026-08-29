defmodule Parxuet.Thrift.Compact do
  @moduledoc false

  import Bitwise

  alias Parxuet.Thrift.Error
  alias Parxuet.Thrift.Compiled
  alias Parxuet.Thrift.Compiled.Enumeration, as: CompiledEnumeration
  alias Parxuet.Thrift.Compiled.Field, as: CompiledField
  alias Parxuet.Thrift.Compiled.Reference, as: CompiledReference
  alias Parxuet.Thrift.Compiled.Record, as: CompiledRecord
  alias Parxuet.Thrift.Schema.Enumeration
  alias Parxuet.Thrift.Schema.Field
  alias Parxuet.Thrift.Schema.Record

  defmodule State do
    @moduledoc false
    @enforce_keys [:limits]
    defstruct [:limits, offset: 0, nodes: 0]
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
  # The cursor stays in argument one throughout the decoder. Keeping it out of State and
  # continuation frames lets the BEAM reuse one binary match context until the final remainder.
  def decode(buffer, schema, options \\ []) when is_binary(buffer) do
    limits = limits!(options)
    decode_value(buffer, %State{limits: limits}, schema, 0, [], [])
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

  defp decode_value(<<buffer::bits>>, %State{} = state, schema, depth, path, continuations) do
    with {:ok, state} <- bump_node(state, path),
         :ok <- enforce_depth(state, depth, path) do
      decode_resolved_value(buffer, state, resolve(schema), depth, path, continuations)
    end
  end

  defp decode_resolved_value(<<buffer::bits>>, state, schema, depth, path, continuations) do
    case schema do
      :bool ->
        decode_boolean_element(buffer, state, path, continuations)

      :i8 ->
        decode_i8(buffer, state, path, continuations)

      :i16 ->
        decode_signed_integer(buffer, state, 16, path, continuations)

      :i32 ->
        decode_signed_integer(buffer, state, 32, path, continuations)

      :i64 ->
        decode_signed_integer(buffer, state, 64, path, continuations)

      :double ->
        decode_double(buffer, state, path, continuations)

      :binary ->
        decode_binary(buffer, state, false, path, continuations)

      :string ->
        decode_binary(buffer, state, true, path, continuations)

      {:list, element_schema} ->
        decode_collection_header(
          buffer,
          state,
          path,
          {:decode_list, element_schema, depth, path},
          continuations
        )

      %Enumeration{} = enumeration ->
        decode_enumeration(buffer, state, enumeration, path, continuations)

      %CompiledEnumeration{} = enumeration ->
        decode_enumeration(buffer, state, enumeration, path, continuations)

      %Record{} = record ->
        decode_record_fields(
          buffer,
          state,
          record,
          depth,
          path,
          0,
          %{},
          MapSet.new(),
          nil,
          continuations
        )

      %CompiledRecord{} = record ->
        decode_record_fields(
          buffer,
          state,
          record,
          depth,
          path,
          0,
          [],
          0,
          nil,
          continuations
        )
    end
  end

  defp decode_record_fields(
         <<header, rest::bits>>,
         state,
         record,
         depth,
         path,
         last_id,
         values,
         seen,
         union_value,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, path) do
      if header == @stop do
        finish_record(rest, state, record, path, values, seen, union_value, continuations)
      else
        delta = header >>> 4
        wire_type = header &&& 0x0F

        with :ok <- validate_wire_type(wire_type, :field, state, path) do
          continue_record_field_id(
            rest,
            state,
            delta,
            last_id,
            record,
            wire_type,
            depth,
            path,
            values,
            seen,
            union_value,
            continuations
          )
        end
      end
    end
  end

  defp decode_record_fields(
         <<buffer::bits>>,
         state,
         _record,
         _depth,
         path,
         _last_id,
         _values,
         _seen,
         _union_value,
         _continuations
       ) do
    read_error(state, 1, byte_size(buffer), path)
  end

  defp continue_record_field_id(
         <<buffer::bits>>,
         state,
         0,
         _last_id,
         record,
         wire_type,
         depth,
         path,
         values,
         seen,
         union_value,
         continuations
       ) do
    read_unsigned_varint(
      buffer,
      state,
      3,
      0xFFFF,
      path,
      {:record_field_id, record, wire_type, depth, path, values, seen, union_value},
      continuations
    )
  end

  defp continue_record_field_id(
         <<buffer::bits>>,
         state,
         delta,
         last_id,
         record,
         wire_type,
         depth,
         path,
         values,
         seen,
         union_value,
         continuations
       ) do
    field_id = last_id + delta

    if in_signed_range?(field_id, 16) do
      decode_record_field(
        buffer,
        state,
        record,
        field_id,
        wire_type,
        depth,
        path,
        values,
        seen,
        union_value,
        continuations
      )
    else
      error(state, :field_id_out_of_range, path, field_id)
    end
  end

  defp decode_record_field(
         <<buffer::bits>>,
         state,
         record,
         field_id,
         wire_type,
         depth,
         path,
         values,
         seen,
         union_value,
         continuations
       ) do
    case record_field(record, field_id) do
      %{} = field ->
        field_path = path ++ [field.name]
        field_schema = resolve(field.type)

        cond do
          seen_field?(seen, field) ->
            error(state, :duplicate_field, field_path, field_id)

          not wire_type_matches?(field_schema, wire_type) ->
            error(state, :type_mismatch, field_path, %{
              expected: wire_type_name(wire_type_for(field_schema)),
              actual: wire_type_name(wire_type)
            })

          record.union? and not is_nil(union_value) ->
            error(state, :multiple_union_fields, path, [union_tag(union_value), field.name])

          field_schema == :bool ->
            with {:ok, state} <- bump_node(state, field_path),
                 :ok <- enforce_depth(state, depth + 1, field_path) do
              continue_decoding(
                buffer,
                wire_type == @boolean_true,
                state,
                [
                  {:record_field, record, field_id, field, depth, path, values, seen, union_value}
                  | continuations
                ]
              )
            end

          true ->
            decode_value(
              buffer,
              state,
              field_schema,
              depth + 1,
              field_path,
              [
                {:record_field, record, field_id, field, depth, path, values, seen, union_value}
                | continuations
              ]
            )
        end

      nil ->
        if record.union? and not is_nil(union_value) do
          error(state, :multiple_union_fields, path, [
            union_tag(union_value),
            {:field, field_id}
          ])
        else
          skip_wire_value(
            buffer,
            state,
            wire_type,
            :field,
            depth + 1,
            path ++ [{:field, field_id}],
            [
              {:unknown_record_field, record, field_id, wire_type, depth, path, values, seen,
               union_value}
              | continuations
            ]
          )
        end
    end
  end

  defp finish_record(
         <<buffer::bits>>,
         state,
         %Record{union?: true},
         _path,
         _values,
         _seen,
         union_value,
         continuations
       ) do
    continue_decoding(buffer, union_value, state, continuations)
  end

  defp finish_record(
         <<buffer::bits>>,
         state,
         %CompiledRecord{union?: true},
         _path,
         _values,
         _seen,
         union_value,
         continuations
       ) do
    continue_decoding(buffer, union_value, state, continuations)
  end

  defp finish_record(
         <<buffer::bits>>,
         state,
         %Record{} = record,
         path,
         values,
         seen,
         _union_value,
         continuations
       ) do
    missing =
      for %Field{required?: true} = field <- record.fields,
          not MapSet.member?(seen, field.id),
          do: field.name

    case missing do
      [] -> continue_decoding(buffer, values, state, continuations)
      fields -> error(state, :missing_required_fields, path, fields)
    end
  end

  defp finish_record(
         <<buffer::bits>>,
         state,
         %CompiledRecord{} = record,
         path,
         values,
         seen,
         _union_value,
         continuations
       ) do
    if (seen &&& record.required_mask) == record.required_mask do
      continue_decoding(buffer, Map.new(values), state, continuations)
    else
      missing =
        for %CompiledField{required?: true} = field <- record.fields,
            (seen &&& field.bit) == 0,
            do: field.name

      error(state, :missing_required_fields, path, missing)
    end
  end

  defp decode_collection_header(
         <<header, rest::bits>>,
         state,
         path,
         next,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, path) do
      compact_size = header >>> 4
      element_wire_type = header &&& 0x0F

      with :ok <- validate_wire_type(element_wire_type, :element, state, path) do
        if compact_size == 15 do
          read_unsigned_varint(
            rest,
            state,
            5,
            0x7FFF_FFFF,
            path,
            {:collection_size, element_wire_type, next},
            continuations
          )
        else
          resume_collection_header(
            rest,
            state,
            compact_size,
            element_wire_type,
            next,
            continuations
          )
        end
      end
    end
  end

  defp decode_collection_header(
         <<buffer::bits>>,
         state,
         path,
         _next,
         _continuations
       ) do
    read_error(state, 1, byte_size(buffer), path)
  end

  defp resume_collection_header(
         <<buffer::bits>>,
         state,
         size,
         element_wire_type,
         {:decode_list, element_schema, depth, path},
         continuations
       ) do
    element_schema = resolve(element_schema)

    with :ok <- enforce_collection_size(state, size, path),
         :ok <- ensure_wire_type_matches(state, element_schema, element_wire_type, path) do
      decode_list_elements(
        buffer,
        state,
        element_schema,
        size,
        depth + 1,
        path,
        0,
        [],
        continuations
      )
    end
  end

  defp resume_collection_header(
         <<buffer::bits>>,
         state,
         size,
         element_wire_type,
         {:skip_collection, depth, path},
         continuations
       ) do
    with :ok <- enforce_collection_size(state, size, path) do
      skip_collection_elements(
        buffer,
        state,
        size,
        element_wire_type,
        depth + 1,
        path,
        0,
        continuations
      )
    end
  end

  defp decode_list_elements(
         <<buffer::bits>>,
         state,
         _schema,
         0,
         _depth,
         _path,
         _index,
         values,
         continuations
       ) do
    continue_decoding(buffer, Enum.reverse(values), state, continuations)
  end

  defp decode_list_elements(
         <<buffer::bits>>,
         state,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         continuations
       ) do
    element_path = path ++ [index]

    with {:ok, state} <- bump_node(state, element_path),
         :ok <- enforce_depth(state, depth, element_path) do
      case resolve(schema) do
        :bool ->
          decode_list_boolean_element(
            buffer,
            state,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        :i8 ->
          decode_list_i8_element(
            buffer,
            state,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        :i16 ->
          decode_list_integer_element(
            buffer,
            state,
            16,
            nil,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        :i32 ->
          decode_list_integer_element(
            buffer,
            state,
            32,
            nil,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        :i64 ->
          decode_list_integer_element(
            buffer,
            state,
            64,
            nil,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        :double ->
          decode_list_double_element(
            buffer,
            state,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        :binary ->
          decode_list_binary_element(
            buffer,
            state,
            false,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        :string ->
          decode_list_binary_element(
            buffer,
            state,
            true,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        %Enumeration{} = enumeration ->
          decode_list_integer_element(
            buffer,
            state,
            32,
            enumeration,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        %CompiledEnumeration{} = enumeration ->
          decode_list_integer_element(
            buffer,
            state,
            32,
            enumeration,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )

        nested_schema ->
          decode_resolved_value(
            buffer,
            state,
            nested_schema,
            depth,
            element_path,
            [
              {:list_element, schema, remaining - 1, depth, path, index + 1, values}
              | continuations
            ]
          )
      end
    end
  end

  defp decode_list_boolean_element(
         <<value, rest::bits>>,
         state,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         element_path,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, element_path) do
      case value do
        @boolean_true ->
          continue_list_element(
            rest,
            state,
            true,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            continuations
          )

        @boolean_false ->
          continue_list_element(
            rest,
            state,
            false,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            continuations
          )

        other ->
          error(state, :invalid_boolean, element_path, other)
      end
    end
  end

  defp decode_list_boolean_element(
         <<buffer::bits>>,
         state,
         _schema,
         _remaining,
         _depth,
         _path,
         _index,
         _values,
         element_path,
         _continuations
       ) do
    read_error(state, 1, byte_size(buffer), element_path)
  end

  # Generate identical scalar/list clauses without moving the cursor into a runtime helper.
  fixed_scalar_decoder_specs = [
    {:decode_list_i8_element, :decode_i8, 1,
     [
       {quote(do: <<var!(value)::signed-integer-size(8), var!(rest)::bits>>),
        quote(do: var!(value))}
     ]},
    {:decode_list_double_element, :decode_double, 8,
     [
       {quote(do: <<var!(value)::float-little-size(64), var!(rest)::bits>>),
        quote(do: var!(value))},
       {quote(do: <<var!(bits)::unsigned-little-integer-size(64), var!(rest)::bits>>),
        quote do
          fraction = var!(bits) &&& 0x000F_FFFF_FFFF_FFFF

          cond do
            fraction != 0 -> {:nan, var!(bits)}
            var!(bits) >>> 63 == 0 -> :positive_infinity
            true -> :negative_infinity
          end
        end}
     ]}
  ]

  for {list_decoder, _value_decoder, size, variants} <- fixed_scalar_decoder_specs do
    for {buffer_pattern, value_expression} <- variants do
      defp unquote(list_decoder)(
             unquote(buffer_pattern),
             state,
             schema,
             remaining,
             depth,
             path,
             index,
             values,
             element_path,
             continuations
           ) do
        with {:ok, state} <- consume(state, unquote(size), element_path) do
          value = unquote(value_expression)

          continue_list_element(
            var!(rest),
            state,
            value,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            continuations
          )
        end
      end
    end

    defp unquote(list_decoder)(
           <<buffer::bits>>,
           state,
           _schema,
           _remaining,
           _depth,
           _path,
           _index,
           _values,
           element_path,
           _continuations
         ) do
      read_error(state, unquote(size), byte_size(buffer), element_path)
    end
  end

  for {_list_decoder, value_decoder, size, variants} <- fixed_scalar_decoder_specs do
    for {buffer_pattern, value_expression} <- variants do
      defp unquote(value_decoder)(
             unquote(buffer_pattern),
             state,
             path,
             continuations
           ) do
        with {:ok, state} <- consume(state, unquote(size), path) do
          value = unquote(value_expression)
          continue_decoding(var!(rest), value, state, continuations)
        end
      end
    end

    defp unquote(value_decoder)(<<buffer::bits>>, state, path, _continuations) do
      read_error(state, unquote(size), byte_size(buffer), path)
    end
  end

  defp decode_list_integer_element(
         <<buffer::bits>>,
         state,
         bits,
         enumeration,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         element_path,
         continuations
       ) do
    {max_bytes, max_value} = integer_wire_bounds(bits)

    read_list_integer_varint(
      buffer,
      state,
      max_bytes,
      max_value,
      0,
      0,
      0,
      bits,
      enumeration,
      schema,
      remaining,
      depth,
      path,
      index,
      values,
      element_path,
      continuations
    )
  end

  defp read_list_integer_varint(
         <<_buffer::bits>>,
         state,
         max_bytes,
         _max_value,
         count,
         _shift,
         _result,
         _bits,
         _enumeration,
         _schema,
         _remaining,
         _depth,
         _path,
         _index,
         _values,
         element_path,
         _continuations
       )
       when count >= max_bytes do
    error(state, :varint_overflow, element_path, %{max_bytes: max_bytes})
  end

  defp read_list_integer_varint(
         <<byte, rest::bits>>,
         state,
         max_bytes,
         max_value,
         count,
         shift,
         result,
         bits,
         enumeration,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         element_path,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, element_path) do
      value = result ||| (byte &&& 0x7F) <<< shift

      cond do
        value > max_value ->
          error(state, :varint_overflow, element_path, %{max_value: max_value})

        (byte &&& 0x80) == 0 ->
          decoded = bxor(value >>> 1, -(value &&& 1))

          if in_signed_range?(decoded, bits) do
            decoded =
              if is_nil(enumeration),
                do: decoded,
                else: Map.get(enumeration.by_value, decoded, {:unknown, decoded})

            continue_list_element(
              rest,
              state,
              decoded,
              schema,
              remaining,
              depth,
              path,
              index,
              values,
              continuations
            )
          else
            error(state, :integer_out_of_range, element_path, %{bits: bits, value: decoded})
          end

        true ->
          read_list_integer_varint(
            rest,
            state,
            max_bytes,
            max_value,
            count + 1,
            shift + 7,
            value,
            bits,
            enumeration,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )
      end
    end
  end

  defp read_list_integer_varint(
         <<>>,
         state,
         _max_bytes,
         _max_value,
         _count,
         _shift,
         _result,
         _bits,
         _enumeration,
         _schema,
         _remaining,
         _depth,
         _path,
         _index,
         _values,
         element_path,
         _continuations
       ) do
    read_error(state, 1, 0, element_path)
  end

  defp decode_list_binary_element(
         <<buffer::bits>>,
         state,
         string?,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         element_path,
         continuations
       ) do
    read_list_binary_size(
      buffer,
      state,
      0,
      0,
      0,
      string?,
      schema,
      remaining,
      depth,
      path,
      index,
      values,
      element_path,
      continuations
    )
  end

  defp read_list_binary_size(
         <<_buffer::bits>>,
         state,
         count,
         _shift,
         _result,
         _string?,
         _schema,
         _remaining,
         _depth,
         _path,
         _index,
         _values,
         element_path,
         _continuations
       )
       when count >= 5 do
    error(state, :varint_overflow, element_path, %{max_bytes: 5})
  end

  defp read_list_binary_size(
         <<byte, rest::bits>>,
         state,
         count,
         shift,
         result,
         string?,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         element_path,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, element_path) do
      size = result ||| (byte &&& 0x7F) <<< shift

      cond do
        size > 0x7FFF_FFFF ->
          error(state, :varint_overflow, element_path, %{max_value: 0x7FFF_FFFF})

        (byte &&& 0x80) == 0 ->
          with :ok <- enforce_binary_size(state, size, element_path) do
            decode_list_binary_content(
              rest,
              state,
              size,
              string?,
              schema,
              remaining,
              depth,
              path,
              index,
              values,
              element_path,
              continuations
            )
          end

        true ->
          read_list_binary_size(
            rest,
            state,
            count + 1,
            shift + 7,
            size,
            string?,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            element_path,
            continuations
          )
      end
    end
  end

  defp read_list_binary_size(
         <<>>,
         state,
         _count,
         _shift,
         _result,
         _string?,
         _schema,
         _remaining,
         _depth,
         _path,
         _index,
         _values,
         element_path,
         _continuations
       ) do
    read_error(state, 1, 0, element_path)
  end

  defp decode_list_binary_content(
         <<buffer::bits>>,
         state,
         size,
         string?,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         element_path,
         continuations
       ) do
    cond do
      state.offset + size > state.limits.max_bytes ->
        error(state, :byte_limit, element_path, %{limit: state.limits.max_bytes})

      byte_size(buffer) < size ->
        error(state, :truncated, element_path, %{needed: size, available: byte_size(buffer)})

      true ->
        <<value::binary-size(^size), rest::bits>> = buffer
        state = %{state | offset: state.offset + size}

        with :ok <- maybe_validate_utf8(state, value, string?, element_path) do
          continue_list_element(
            rest,
            state,
            value,
            schema,
            remaining,
            depth,
            path,
            index,
            values,
            continuations
          )
        end
    end
  end

  defp continue_list_element(
         <<buffer::bits>>,
         state,
         value,
         schema,
         remaining,
         depth,
         path,
         index,
         values,
         continuations
       ) do
    decode_list_elements(
      buffer,
      state,
      schema,
      remaining - 1,
      depth,
      path,
      index + 1,
      [value | values],
      continuations
    )
  end

  defp decode_boolean_element(<<value, rest::bits>>, state, path, continuations) do
    with {:ok, state} <- consume(state, 1, path) do
      case value do
        @boolean_true -> continue_decoding(rest, true, state, continuations)
        @boolean_false -> continue_decoding(rest, false, state, continuations)
        other -> error(state, :invalid_boolean, path, other)
      end
    end
  end

  defp decode_boolean_element(<<buffer::bits>>, state, path, _continuations) do
    read_error(state, 1, byte_size(buffer), path)
  end

  defp decode_signed_integer(<<buffer::bits>>, state, bits, path, continuations) do
    {max_bytes, max_unsigned} = integer_wire_bounds(bits)

    read_unsigned_varint(
      buffer,
      state,
      max_bytes,
      max_unsigned,
      path,
      {:signed_integer, bits},
      continuations
    )
  end

  defp decode_enumeration(
         <<buffer::bits>>,
         state,
         enumeration,
         path,
         continuations
       ) do
    read_unsigned_varint(
      buffer,
      state,
      5,
      0xFFFF_FFFF,
      path,
      {:enumeration, enumeration},
      continuations
    )
  end

  defp decode_binary(<<buffer::bits>>, state, string?, path, continuations) do
    read_unsigned_varint(
      buffer,
      state,
      5,
      0x7FFF_FFFF,
      path,
      {:binary_size, string?, path},
      continuations
    )
  end

  defp decode_binary_content(
         <<buffer::bits>>,
         state,
         size,
         string?,
         path,
         continuations
       ) do
    cond do
      state.offset + size > state.limits.max_bytes ->
        error(state, :byte_limit, path, %{limit: state.limits.max_bytes})

      byte_size(buffer) < size ->
        error(state, :truncated, path, %{needed: size, available: byte_size(buffer)})

      true ->
        <<value::binary-size(^size), rest::bits>> = buffer
        state = %{state | offset: state.offset + size}

        with :ok <- maybe_validate_utf8(state, value, string?, path) do
          continue_decoding(rest, value, state, continuations)
        end
    end
  end

  defp read_unsigned_varint(
         <<buffer::bits>>,
         state,
         max_bytes,
         max_value,
         path,
         next,
         continuations
       ) do
    read_unsigned_varint(
      buffer,
      state,
      max_bytes,
      max_value,
      path,
      0,
      0,
      0,
      next,
      continuations
    )
  end

  defp read_unsigned_varint(
         <<_buffer::bits>>,
         state,
         max_bytes,
         _max_value,
         path,
         count,
         _shift,
         _result,
         _next,
         _continuations
       )
       when count >= max_bytes do
    error(state, :varint_overflow, path, %{max_bytes: max_bytes})
  end

  defp read_unsigned_varint(
         <<byte, rest::bits>>,
         state,
         max_bytes,
         max_value,
         path,
         count,
         shift,
         result,
         next,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, path) do
      value = result ||| (byte &&& 0x7F) <<< shift

      cond do
        value > max_value ->
          error(state, :varint_overflow, path, %{max_value: max_value})

        (byte &&& 0x80) == 0 ->
          resume_varint(rest, value, state, next, continuations)

        true ->
          read_unsigned_varint(
            rest,
            state,
            max_bytes,
            max_value,
            path,
            count + 1,
            shift + 7,
            value,
            next,
            continuations
          )
      end
    end
  end

  defp read_unsigned_varint(
         <<>>,
         state,
         _max_bytes,
         _max_value,
         path,
         _count,
         _shift,
         _result,
         _next,
         _continuations
       ) do
    read_error(state, 1, 0, path)
  end

  defp resume_varint(
         <<buffer::bits>>,
         unsigned,
         state,
         {:signed_integer, bits},
         continuations
       ) do
    with {:ok, value} <- decode_zigzag(unsigned, bits, state, []) do
      continue_decoding(buffer, value, state, continuations)
    end
  end

  defp resume_varint(
         <<buffer::bits>>,
         unsigned,
         state,
         {:enumeration, enumeration},
         continuations
       ) do
    with {:ok, value} <- decode_zigzag(unsigned, 32, state, []) do
      continue_decoding(
        buffer,
        Map.get(enumeration.by_value, value, {:unknown, value}),
        state,
        continuations
      )
    end
  end

  defp resume_varint(
         <<buffer::bits>>,
         unsigned,
         state,
         {:record_field_id, record, wire_type, depth, path, values, seen, union_value},
         continuations
       ) do
    with {:ok, field_id} <- decode_zigzag(unsigned, 16, state, path) do
      decode_record_field(
        buffer,
        state,
        record,
        field_id,
        wire_type,
        depth,
        path,
        values,
        seen,
        union_value,
        continuations
      )
    end
  end

  defp resume_varint(
         <<buffer::bits>>,
         size,
         state,
         {:collection_size, element_wire_type, next},
         continuations
       ) do
    resume_collection_header(buffer, state, size, element_wire_type, next, continuations)
  end

  defp resume_varint(
         <<buffer::bits>>,
         size,
         state,
         {:binary_size, string?, path},
         continuations
       ) do
    with :ok <- enforce_binary_size(state, size, path) do
      decode_binary_content(buffer, state, size, string?, path, continuations)
    end
  end

  defp resume_varint(<<buffer::bits>>, _value, state, :skip_value, continuations) do
    continue_decoding(buffer, :skipped, state, continuations)
  end

  defp resume_varint(
         <<buffer::bits>>,
         size,
         state,
         {:skip_binary, path},
         continuations
       ) do
    with :ok <- enforce_binary_size(state, size, path) do
      skip_bytes(buffer, state, size, path, continuations)
    end
  end

  defp resume_varint(
         <<buffer::bits>>,
         size,
         state,
         {:skip_map, depth, path},
         continuations
       ) do
    with :ok <- enforce_collection_size(state, size, path) do
      if size == 0 do
        continue_decoding(buffer, :skipped, state, continuations)
      else
        skip_map_types(buffer, state, size, depth, path, continuations)
      end
    end
  end

  defp resume_varint(
         <<buffer::bits>>,
         unsigned,
         state,
         {:skip_struct_field_id, wire_type, depth, path},
         continuations
       ) do
    with {:ok, field_id} <- decode_zigzag(unsigned, 16, state, path) do
      skip_struct_field(
        buffer,
        state,
        field_id,
        wire_type,
        depth,
        path,
        continuations
      )
    end
  end

  defp decode_zigzag(unsigned, bits, state, path) do
    value = bxor(unsigned >>> 1, -(unsigned &&& 1))

    if in_signed_range?(value, bits) do
      {:ok, value}
    else
      error(state, :integer_out_of_range, path, %{bits: bits, value: value})
    end
  end

  defp skip_wire_value(
         <<buffer::bits>>,
         state,
         wire_type,
         context,
         depth,
         path,
         continuations
       ) do
    with {:ok, state} <- bump_node(state, path),
         :ok <- enforce_depth(state, depth, path) do
      case wire_type do
        type when type in [@boolean_true, @boolean_false] ->
          skip_boolean(buffer, state, context, path, continuations)

        @i8 ->
          skip_bytes(buffer, state, 1, path, continuations)

        @i16 ->
          read_unsigned_varint(buffer, state, 3, 0xFFFF, path, :skip_value, continuations)

        @i32 ->
          read_unsigned_varint(
            buffer,
            state,
            5,
            0xFFFF_FFFF,
            path,
            :skip_value,
            continuations
          )

        @i64 ->
          read_unsigned_varint(
            buffer,
            state,
            10,
            0xFFFF_FFFF_FFFF_FFFF,
            path,
            :skip_value,
            continuations
          )

        @double ->
          skip_bytes(buffer, state, 8, path, continuations)

        @binary ->
          read_unsigned_varint(
            buffer,
            state,
            5,
            0x7FFF_FFFF,
            path,
            {:skip_binary, path},
            continuations
          )

        type when type in [@list, @set] ->
          decode_collection_header(
            buffer,
            state,
            path,
            {:skip_collection, depth, path},
            continuations
          )

        @map ->
          read_unsigned_varint(
            buffer,
            state,
            5,
            0x7FFF_FFFF,
            path,
            {:skip_map, depth, path},
            continuations
          )

        @struct ->
          skip_struct_fields(buffer, state, depth, path, 0, continuations)

        @uuid ->
          skip_bytes(buffer, state, 16, path, continuations)
      end
    end
  end

  defp skip_boolean(<<buffer::bits>>, state, :field, _path, continuations) do
    continue_decoding(buffer, :skipped, state, continuations)
  end

  defp skip_boolean(<<value, rest::bits>>, state, :element, path, continuations) do
    with {:ok, state} <- consume(state, 1, path) do
      if value in [@boolean_true, @boolean_false] do
        continue_decoding(rest, :skipped, state, continuations)
      else
        error(state, :invalid_boolean, path, value)
      end
    end
  end

  defp skip_boolean(<<buffer::bits>>, state, :element, path, _continuations) do
    read_error(state, 1, byte_size(buffer), path)
  end

  defp skip_bytes(<<buffer::bits>>, state, size, path, continuations) do
    cond do
      state.offset + size > state.limits.max_bytes ->
        error(state, :byte_limit, path, %{limit: state.limits.max_bytes})

      byte_size(buffer) < size ->
        error(state, :truncated, path, %{needed: size, available: byte_size(buffer)})

      true ->
        <<_::binary-size(^size), rest::bits>> = buffer
        state = %{state | offset: state.offset + size}
        continue_decoding(rest, :skipped, state, continuations)
    end
  end

  defp skip_collection_elements(
         <<buffer::bits>>,
         state,
         0,
         _wire_type,
         _depth,
         _path,
         _index,
         continuations
       ) do
    continue_decoding(buffer, :skipped, state, continuations)
  end

  defp skip_collection_elements(
         <<buffer::bits>>,
         state,
         remaining,
         wire_type,
         depth,
         path,
         index,
         continuations
       ) do
    skip_wire_value(
      buffer,
      state,
      wire_type,
      :element,
      depth,
      path ++ [index],
      [
        {:skip_collection_element, remaining - 1, wire_type, depth, path, index + 1}
        | continuations
      ]
    )
  end

  defp skip_map_types(
         <<types, rest::bits>>,
         state,
         size,
         depth,
         path,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, path) do
      key_type = types >>> 4
      value_type = types &&& 0x0F

      with :ok <- validate_wire_type(key_type, :element, state, path),
           :ok <- validate_wire_type(value_type, :element, state, path) do
        skip_map_entries(
          rest,
          state,
          size,
          key_type,
          value_type,
          depth + 1,
          path,
          0,
          continuations
        )
      end
    end
  end

  defp skip_map_types(
         <<buffer::bits>>,
         state,
         _size,
         _depth,
         path,
         _continuations
       ) do
    read_error(state, 1, byte_size(buffer), path)
  end

  defp skip_map_entries(
         <<buffer::bits>>,
         state,
         0,
         _key_type,
         _value_type,
         _depth,
         _path,
         _index,
         continuations
       ) do
    continue_decoding(buffer, :skipped, state, continuations)
  end

  defp skip_map_entries(
         <<buffer::bits>>,
         state,
         remaining,
         key_type,
         value_type,
         depth,
         path,
         index,
         continuations
       ) do
    skip_wire_value(
      buffer,
      state,
      key_type,
      :element,
      depth,
      path ++ [index, :key],
      [
        {:skip_map_key, remaining, key_type, value_type, depth, path, index}
        | continuations
      ]
    )
  end

  defp skip_struct_fields(
         <<header, rest::bits>>,
         state,
         depth,
         path,
         last_id,
         continuations
       ) do
    with {:ok, state} <- consume(state, 1, path) do
      if header == @stop do
        continue_decoding(rest, :skipped, state, continuations)
      else
        delta = header >>> 4
        wire_type = header &&& 0x0F

        with :ok <- validate_wire_type(wire_type, :field, state, path) do
          continue_skip_struct_field_id(
            rest,
            state,
            delta,
            last_id,
            wire_type,
            depth,
            path,
            continuations
          )
        end
      end
    end
  end

  defp skip_struct_fields(
         <<buffer::bits>>,
         state,
         _depth,
         path,
         _last_id,
         _continuations
       ) do
    read_error(state, 1, byte_size(buffer), path)
  end

  defp continue_skip_struct_field_id(
         <<buffer::bits>>,
         state,
         0,
         _last_id,
         wire_type,
         depth,
         path,
         continuations
       ) do
    read_unsigned_varint(
      buffer,
      state,
      3,
      0xFFFF,
      path,
      {:skip_struct_field_id, wire_type, depth, path},
      continuations
    )
  end

  defp continue_skip_struct_field_id(
         <<buffer::bits>>,
         state,
         delta,
         last_id,
         wire_type,
         depth,
         path,
         continuations
       ) do
    field_id = last_id + delta

    if in_signed_range?(field_id, 16) do
      skip_struct_field(
        buffer,
        state,
        field_id,
        wire_type,
        depth,
        path,
        continuations
      )
    else
      error(state, :field_id_out_of_range, path, field_id)
    end
  end

  defp skip_struct_field(
         <<buffer::bits>>,
         state,
         field_id,
         wire_type,
         depth,
         path,
         continuations
       ) do
    skip_wire_value(
      buffer,
      state,
      wire_type,
      :field,
      depth + 1,
      path ++ [{:field, field_id}],
      [{:skip_struct_field, depth, path, field_id} | continuations]
    )
  end

  defp continue_decoding(<<rest::bits>>, value, _state, []) do
    {:ok, value, rest}
  end

  defp continue_decoding(
         <<buffer::bits>>,
         value,
         state,
         [
           {:record_field, record, field_id, field, depth, path, values, seen, union_value}
           | continuations
         ]
       ) do
    seen = put_seen_field(seen, field, field_id)

    {values, union_value} =
      if record.union? do
        {values, {field.name, value}}
      else
        {put_record_value(values, field.name, value), union_value}
      end

    decode_record_fields(
      buffer,
      state,
      record,
      depth,
      path,
      field_id,
      values,
      seen,
      union_value,
      continuations
    )
  end

  defp continue_decoding(
         <<buffer::bits>>,
         :skipped,
         state,
         [
           {:unknown_record_field, record, field_id, wire_type, depth, path, values, seen,
            union_value}
           | continuations
         ]
       ) do
    union_value =
      if record.union?,
        do: {:unknown, field_id, wire_type_name(wire_type)},
        else: union_value

    decode_record_fields(
      buffer,
      state,
      record,
      depth,
      path,
      field_id,
      values,
      seen,
      union_value,
      continuations
    )
  end

  defp continue_decoding(
         <<buffer::bits>>,
         value,
         state,
         [
           {:list_element, schema, remaining, depth, path, index, values}
           | continuations
         ]
       ) do
    decode_list_elements(
      buffer,
      state,
      schema,
      remaining,
      depth,
      path,
      index,
      [value | values],
      continuations
    )
  end

  defp continue_decoding(
         <<buffer::bits>>,
         :skipped,
         state,
         [
           {:skip_collection_element, remaining, wire_type, depth, path, index}
           | continuations
         ]
       ) do
    skip_collection_elements(
      buffer,
      state,
      remaining,
      wire_type,
      depth,
      path,
      index,
      continuations
    )
  end

  defp continue_decoding(
         <<buffer::bits>>,
         :skipped,
         state,
         [
           {:skip_map_key, remaining, key_type, value_type, depth, path, index}
           | continuations
         ]
       ) do
    skip_wire_value(
      buffer,
      state,
      value_type,
      :element,
      depth,
      path ++ [index, :value],
      [
        {:skip_map_value, remaining, key_type, value_type, depth, path, index}
        | continuations
      ]
    )
  end

  defp continue_decoding(
         <<buffer::bits>>,
         :skipped,
         state,
         [
           {:skip_map_value, remaining, key_type, value_type, depth, path, index}
           | continuations
         ]
       ) do
    skip_map_entries(
      buffer,
      state,
      remaining - 1,
      key_type,
      value_type,
      depth,
      path,
      index + 1,
      continuations
    )
  end

  defp continue_decoding(
         <<buffer::bits>>,
         :skipped,
         state,
         [{:skip_struct_field, depth, path, field_id} | continuations]
       ) do
    skip_struct_fields(buffer, state, depth, path, field_id, continuations)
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
        %CompiledEnumeration{} = enumeration -> encode_enumeration(value, enumeration, path)
        %Record{union?: true} = union -> encode_union(value, union, limits, depth, path)
        %Record{} = record -> encode_record(value, record, limits, depth, path)
        %CompiledRecord{union?: true} = union -> encode_union(value, union, limits, depth, path)
        %CompiledRecord{} = record -> encode_record(value, record, limits, depth, path)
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

  defp encode_record(value, %CompiledRecord{} = record, limits, depth, path)
       when is_map(value) do
    {seen, present_count, present_fields} = Compiled.present_fields(record, value)

    unknown =
      if map_size(value) == present_count do
        []
      else
        Enum.reject(Map.keys(value), &MapSet.member?(record.known_names, &1))
      end

    cond do
      unknown != [] ->
        encode_error(:unknown_fields, path, unknown)

      (seen &&& record.required_mask) != record.required_mask ->
        missing =
          for %CompiledField{required?: true} = field <- record.fields,
              (seen &&& field.bit) == 0,
              do: field.name

        encode_error(:missing_required_fields, path, missing)

      true ->
        encode_fields(present_fields, limits, depth, path, 0, [])
    end
  end

  defp encode_record(value, %CompiledRecord{}, _limits, _depth, path) do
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

  defp encode_union(nil, %CompiledRecord{}, _limits, _depth, _path), do: {:ok, <<@stop>>}

  defp encode_union({tag, value}, %CompiledRecord{} = union, limits, depth, path)
       when is_atom(tag) do
    case Compiled.union_field(union, tag) do
      nil -> encode_error(:unknown_union_field, path, tag)
      field -> encode_fields([{field, value}], limits, depth, path, 0, [])
    end
  end

  defp encode_union(value, %CompiledRecord{}, _limits, _depth, path) do
    encode_error(:invalid_value, path, %{expected: :tagged_union, actual: value})
  end

  defp encode_fields([], _limits, _depth, _path, _last_id, encoded) do
    {:ok, [Enum.reverse(encoded), <<@stop>>]}
  end

  defp encode_fields([{field, value} | fields], limits, depth, path, last_id, encoded) do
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
    schema = resolve(schema)

    if schema == :bool do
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
    element_schema = resolve(element_schema)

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

  defp encode_enumeration(value, enumeration, path) do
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

  defp record_field(%Record{fields_by_id: fields}, field_id), do: Map.get(fields, field_id)
  defp record_field(%CompiledRecord{} = record, field_id), do: Compiled.field(record, field_id)

  defp seen_field?(%MapSet{} = seen, %Field{id: field_id}),
    do: MapSet.member?(seen, field_id)

  defp seen_field?(seen, %CompiledField{bit: bit}) when is_integer(seen),
    do: (seen &&& bit) != 0

  defp put_seen_field(%MapSet{} = seen, %Field{}, field_id), do: MapSet.put(seen, field_id)
  defp put_seen_field(seen, %CompiledField{bit: bit}, _field_id), do: seen ||| bit

  defp put_record_value(%{} = values, name, value), do: Map.put(values, name, value)
  defp put_record_value(values, name, value) when is_list(values), do: [{name, value} | values]

  defp resolve({:ref, module, function}), do: resolve(apply(module, function, []))
  defp resolve(%CompiledReference{resolver: resolver, name: name}), do: resolver.record(name)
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
      %CompiledEnumeration{} -> @i32
      %Record{} -> @struct
      %CompiledRecord{} -> @struct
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

  defp consume(%State{} = state, size, path) when is_integer(size) and size >= 0 do
    if state.offset + size <= state.limits.max_bytes do
      {:ok, %{state | offset: state.offset + size}}
    else
      error(state, :byte_limit, path, %{limit: state.limits.max_bytes})
    end
  end

  defp read_error(%State{} = state, size, available, path) do
    if state.offset + size > state.limits.max_bytes do
      error(state, :byte_limit, path, %{limit: state.limits.max_bytes})
    else
      error(state, :truncated, path, %{needed: size, available: available})
    end
  end

  defp error(%State{} = state, reason, path, details) do
    {:error, %Error{reason: reason, offset: state.offset, path: path, details: details}}
  end

  defp encode_error(reason, path, details) do
    {:error, %Error{reason: reason, offset: nil, path: path, details: details}}
  end
end
