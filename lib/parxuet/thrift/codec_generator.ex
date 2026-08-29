defmodule Parxuet.Thrift.CodecGenerator do
  @moduledoc false

  import Bitwise

  alias Parxuet.Thrift.Schema.Enumeration, as: SchemaEnumeration
  alias Parxuet.Thrift.Schema.Record, as: SchemaRecord

  @generated_codec_version 1

  defmacro __using__(options) do
    schema_module = options |> Keyword.fetch!(:schema_module) |> Macro.expand(__CALLER__)
    roots = Keyword.fetch!(options, :roots)

    Code.ensure_compiled!(schema_module)

    schemas = Map.new(roots, &{&1, apply(schema_module, &1, [])})

    records =
      schemas
      |> Map.values()
      |> Enum.reduce(%{}, &collect_records/2)
      |> Enum.sort_by(fn {name, _record} -> name end)

    codec_version =
      {@generated_codec_version,
       records
       |> :erlang.term_to_binary([:deterministic])
       |> :erlang.md5()}

    codec_version_ast = Macro.escape(codec_version)

    field_index_clauses =
      for {name, record} <- records,
          field <- record.fields do
        minimum_field_id = record.fields |> hd() |> Map.fetch!(:id)
        index = field.id - minimum_field_id

        quote do
          def field_index(unquote(codec_version_ast), unquote(name), unquote(field.id)),
            do: unquote(index)
        end
      end

    encode_functions =
      for {name, record} <- records do
        encode_fields_definition(codec_version_ast, name, record)
      end

    union_index_clauses =
      for {name, %SchemaRecord{union?: true} = record} <- records,
          field <- record.fields do
        minimum_field_id = record.fields |> hd() |> Map.fetch!(:id)
        index = field.id - minimum_field_id

        quote do
          def union_field_index(
                unquote(codec_version_ast),
                unquote(name),
                unquote(field.name)
              ),
              do: unquote(index)
        end
      end

    quote do
      import Bitwise

      def version, do: unquote(codec_version_ast)

      unquote_splicing(field_index_clauses)
      def field_index(unquote(codec_version_ast), _record, _field_id), do: nil
      def field_index(_stale_version, _record, _field_id), do: :stale

      # A retained plan from the short-lived unversioned prototype cannot prove
      # that its table matches this module. Treat its fields as unknown instead
      # of risking an out-of-bounds lookup during that one-time transition.
      def field_index(_record, _field_id), do: nil

      unquote_splicing(encode_functions)
      def encode_fields(_stale_version, _record, _value, _field_table), do: :stale

      # Compatibility for an unversioned compiled encoder during an upgrade.
      # Iterate only the fields that actually exist in its retained table.
      def encode_fields(_record, value, field_table) do
        field_table
        |> Tuple.to_list()
        |> Enum.reduce({0, 0, []}, fn
          nil, accumulator ->
            accumulator

          field, {seen, count, fields} ->
            case Map.fetch(value, field.name) do
              {:ok, field_value} ->
                {seen ||| field.bit, count + 1, [{field, field_value} | fields]}

              :error ->
                {seen, count, fields}
            end
        end)
        |> then(fn {seen, count, fields} ->
          {seen, count, :lists.reverse(fields)}
        end)
      end

      unquote_splicing(union_index_clauses)
      def union_field_index(unquote(codec_version_ast), _record, _tag), do: nil
      def union_field_index(_stale_version, _record, _tag), do: :stale

      # See the unversioned field-index transition note above.
      def union_field_index(_record, _tag), do: nil
    end
  end

  defp collect_records({:ref, module, function}, records) do
    module
    |> apply(function, [])
    |> collect_records(records)
  end

  defp collect_records({:list, schema}, records), do: collect_records(schema, records)

  defp collect_records(%SchemaRecord{name: name} = record, records) do
    case records do
      %{^name => existing} ->
        if existing != record do
          raise ArgumentError, "conflicting generated Thrift record named #{inspect(name)}"
        end

        records

      %{} ->
        Enum.reduce(record.fields, Map.put(records, name, record), fn field, acc ->
          collect_records(field.type, acc)
        end)
    end
  end

  defp collect_records(%SchemaEnumeration{}, records), do: records
  defp collect_records(_primitive, records), do: records

  defp encode_fields_definition(codec_version_ast, name, %SchemaRecord{} = record) do
    context = __MODULE__
    value = Macro.var(:value, context)
    field_table = Macro.var(:field_table, context)
    initial_seen = Macro.var(:seen_0, context)
    initial_count = Macro.var(:count_0, context)
    initial_fields = Macro.var(:fields_0, context)

    initial =
      quote do
        unquote(initial_seen) = 0
        unquote(initial_count) = 0
        unquote(initial_fields) = []
      end

    minimum_field_id =
      case record.fields do
        [] -> 0
        [field | _fields] -> field.id
      end

    {steps, final_seen, final_count, final_fields} =
      record.fields
      |> Enum.with_index()
      |> Enum.reduce({[], initial_seen, initial_count, initial_fields}, fn {field, field_index},
                                                                           {steps, seen, count,
                                                                            fields} ->
        index = field_index + 1
        next_seen = Macro.var(:"seen_#{index}", context)
        next_count = Macro.var(:"count_#{index}", context)
        next_fields = Macro.var(:"fields_#{index}", context)
        field_value = Macro.var(:"field_value_#{index}", context)
        table_index = field.id - minimum_field_id
        bit = 1 <<< field_index

        step =
          quote do
            {unquote(next_seen), unquote(next_count), unquote(next_fields)} =
              case Map.fetch(unquote(value), unquote(field.name)) do
                {:ok, unquote(field_value)} ->
                  {
                    unquote(seen) ||| unquote(bit),
                    unquote(count) + 1,
                    [
                      {elem(unquote(field_table), unquote(table_index)), unquote(field_value)}
                      | unquote(fields)
                    ]
                  }

                :error ->
                  {unquote(seen), unquote(count), unquote(fields)}
              end
          end

        {[step | steps], next_seen, next_count, next_fields}
      end)

    quote do
      def encode_fields(
            unquote(codec_version_ast),
            unquote(name),
            unquote(value),
            unquote(field_table)
          ) do
        unquote(initial)
        unquote_splicing(Enum.reverse(steps))

        {
          unquote(final_seen),
          unquote(final_count),
          :lists.reverse(unquote(final_fields))
        }
      end
    end
  end
end
