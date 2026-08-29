defmodule Parxuet.Thrift.Compiled do
  @moduledoc false

  import Bitwise

  alias Parxuet.Thrift.Schema.Enumeration, as: SchemaEnumeration
  alias Parxuet.Thrift.Schema.Field, as: SchemaField
  alias Parxuet.Thrift.Schema.Record, as: SchemaRecord

  defmodule Field do
    @moduledoc false

    @enforce_keys [:id, :name, :type, :bit]
    defstruct [:id, :name, :type, :bit, :default, required?: false, default?: false]

    @type t :: %__MODULE__{
            id: integer(),
            name: atom(),
            type: term(),
            bit: non_neg_integer(),
            required?: boolean(),
            default?: boolean(),
            default: term()
          }
  end

  defmodule Record do
    @moduledoc false

    @enforce_keys [
      :name,
      :fields,
      :fields_by_name,
      :field_table,
      :minimum_field_id,
      :maximum_field_id,
      :required_mask,
      :known_names,
      :codec,
      :codec_version
    ]
    defstruct [
      :name,
      :fields,
      :fields_by_name,
      :field_table,
      :minimum_field_id,
      :maximum_field_id,
      :required_mask,
      :known_names,
      :codec,
      :codec_version,
      union?: false
    ]

    @type t :: %__MODULE__{
            name: atom(),
            fields: [Field.t()],
            fields_by_name: %{atom() => Field.t()},
            field_table: tuple(),
            minimum_field_id: integer(),
            maximum_field_id: integer(),
            required_mask: non_neg_integer(),
            known_names: MapSet.t(atom()),
            codec: module() | nil,
            codec_version: term(),
            union?: boolean()
          }
  end

  defmodule Enumeration do
    @moduledoc false

    @enforce_keys [:name, :by_name, :by_value]
    defstruct [:name, :by_name, :by_value]

    @type t :: %__MODULE__{
            name: atom(),
            by_name: %{atom() => integer()},
            by_value: %{integer() => atom()}
          }
  end

  defmodule Reference do
    @moduledoc false

    @enforce_keys [:resolver, :name]
    defstruct [:resolver, :name]

    @type t :: %__MODULE__{resolver: module(), name: atom()}
  end

  alias __MODULE__.Enumeration, as: CompiledEnumeration
  alias __MODULE__.Field, as: CompiledField
  alias __MODULE__.Reference, as: CompiledReference
  alias __MODULE__.Record, as: CompiledRecord

  @spec compile(term(), keyword()) :: term()
  def compile(schema, options \\ []) do
    options = Keyword.validate!(options, codec: nil, resolver: nil, references: :symbolic)
    references = options[:references]

    if references not in [:symbolic, :resolved] do
      raise ArgumentError,
            ":references must be either :symbolic or :resolved, got: #{inspect(references)}"
    end

    case options[:codec] do
      nil ->
        compile_schema(schema)

      codec ->
        compile_codec_schema(
          schema,
          codec,
          options[:resolver] || codec,
          :root,
          references
        )
    end
  end

  @spec compile_registry(%{atom() => term()}, keyword()) :: %{
          roots: %{atom() => atom()},
          records: %{atom() => CompiledRecord.t()}
        }
  def compile_registry(schemas, options) when is_map(schemas) do
    options = Keyword.validate!(options, [:codec, :resolver])
    codec = Keyword.fetch!(options, :codec)
    resolver = Keyword.fetch!(options, :resolver)

    schema_records = Enum.reduce(Map.values(schemas), %{}, &collect_schema_records/2)

    records =
      Map.new(schema_records, fn {name, record} ->
        {name, compile_codec_schema(record, codec, resolver, :root, :symbolic)}
      end)

    roots = Map.new(schemas, fn {root, schema} -> {root, schema_record_name(schema)} end)
    %{roots: roots, records: records}
  end

  @spec field(CompiledRecord.t(), integer()) :: CompiledField.t() | nil
  def field(%CompiledRecord{} = record, field_id) do
    case generated_field(record, field_id) do
      {:ok, field} -> field
      :fallback -> table_field(record, field_id)
    end
  end

  defp generated_field(
         %CompiledRecord{codec: codec, name: name, field_table: table} = record,
         field_id
       )
       when is_atom(codec) and not is_nil(codec) do
    version = Map.get(record, :codec_version)

    if not is_nil(version) do
      case codec.field_index(version, name, field_id) do
        nil ->
          {:ok, nil}

        index when is_integer(index) and index >= 0 and index < tuple_size(table) ->
          case elem(table, index) do
            %CompiledField{id: ^field_id} = field -> {:ok, field}
            _wrong_table_entry -> :fallback
          end

        _stale_or_invalid_index ->
          :fallback
      end
    else
      :fallback
    end
  end

  defp generated_field(%CompiledRecord{}, _field_id), do: :fallback

  defp table_field(
         %CompiledRecord{
           field_table: table,
           minimum_field_id: minimum,
           maximum_field_id: maximum
         },
         field_id
       )
       when field_id >= minimum and field_id <= maximum do
    index = field_id - minimum

    if index < tuple_size(table) do
      case elem(table, index) do
        %CompiledField{id: ^field_id} = field -> field
        _hole_or_wrong_entry -> nil
      end
    end
  end

  defp table_field(%CompiledRecord{}, _field_id), do: nil

  @spec present_fields(CompiledRecord.t(), map()) ::
          {non_neg_integer(), non_neg_integer(), [{CompiledField.t(), term()}]}
  def present_fields(
        %CompiledRecord{codec: codec, name: name, field_table: table} = record,
        value
      )
      when is_atom(codec) and not is_nil(codec) do
    version = Map.get(record, :codec_version)

    if not is_nil(version) do
      case codec.encode_fields(version, name, value, table) do
        {seen, count, fields} -> {seen, count, fields}
        :stale -> present_fields_fallback(record, value)
      end
    else
      present_fields_fallback(record, value)
    end
  end

  def present_fields(%CompiledRecord{} = record, value),
    do: present_fields_fallback(record, value)

  defp present_fields_fallback(%CompiledRecord{fields: fields}, value) do
    fields
    |> Enum.reduce({0, 0, []}, fn field, {seen, count, present} ->
      case Map.fetch(value, field.name) do
        {:ok, field_value} ->
          {seen ||| field.bit, count + 1, [{field, field_value} | present]}

        :error ->
          {seen, count, present}
      end
    end)
    |> then(fn {seen, count, present} -> {seen, count, :lists.reverse(present)} end)
  end

  @spec union_field(CompiledRecord.t(), atom()) :: CompiledField.t() | nil
  def union_field(%CompiledRecord{codec: codec, name: name, field_table: table} = record, tag)
      when is_atom(codec) and not is_nil(codec) do
    version = Map.get(record, :codec_version)

    if not is_nil(version) do
      case codec.union_field_index(version, name, tag) do
        nil ->
          nil

        index when is_integer(index) and index >= 0 and index < tuple_size(table) ->
          case elem(table, index) do
            %CompiledField{name: ^tag} = field -> field
            _wrong_table_entry -> Map.get(record.fields_by_name, tag)
          end

        _stale_or_invalid_index ->
          Map.get(record.fields_by_name, tag)
      end
    else
      Map.get(record.fields_by_name, tag)
    end
  end

  def union_field(%CompiledRecord{fields_by_name: fields}, tag), do: Map.get(fields, tag)

  defp compile_schema({:ref, module, function}) do
    module
    |> apply(function, [])
    |> compile_schema()
  end

  defp compile_schema({:list, schema}), do: {:list, compile_schema(schema)}

  defp compile_schema(%SchemaRecord{} = record) do
    compile_record(record, nil, &compile_schema/1)
  end

  defp compile_schema(%SchemaEnumeration{} = enumeration) do
    struct(CompiledEnumeration, Map.from_struct(enumeration))
  end

  defp compile_schema(schema), do: schema

  defp compile_codec_schema(
         {:ref, module, function},
         codec,
         resolver,
         position,
         references
       ) do
    module
    |> apply(function, [])
    |> compile_codec_schema(codec, resolver, position, references)
  end

  defp compile_codec_schema({:list, schema}, codec, resolver, _position, references) do
    {:list, compile_codec_schema(schema, codec, resolver, :field, references)}
  end

  defp compile_codec_schema(
         %SchemaRecord{name: name} = record,
         codec,
         resolver,
         position,
         references
       ) do
    case {position, references} do
      {:field, :symbolic} ->
        %CompiledReference{resolver: resolver, name: name}

      {_position, _references} ->
        compile_record(
          record,
          codec,
          &compile_codec_schema(&1, codec, resolver, :field, references)
        )
    end
  end

  defp compile_codec_schema(
         %SchemaEnumeration{} = enumeration,
         _codec,
         _resolver,
         _position,
         _references
       ) do
    struct(CompiledEnumeration, Map.from_struct(enumeration))
  end

  defp compile_codec_schema(schema, _codec, _resolver, _position, _references), do: schema

  defp collect_schema_records({:ref, module, function}, records) do
    module
    |> apply(function, [])
    |> collect_schema_records(records)
  end

  defp collect_schema_records({:list, schema}, records),
    do: collect_schema_records(schema, records)

  defp collect_schema_records(%SchemaRecord{name: name} = record, records) do
    case records do
      %{^name => existing} ->
        if existing != record do
          raise ArgumentError, "conflicting compiled Thrift record named #{inspect(name)}"
        end

        records

      %{} ->
        Enum.reduce(record.fields, Map.put(records, name, record), fn field, acc ->
          collect_schema_records(field.type, acc)
        end)
    end
  end

  defp collect_schema_records(%SchemaEnumeration{}, records), do: records
  defp collect_schema_records(_primitive, records), do: records

  defp schema_record_name({:ref, module, function}) do
    module
    |> apply(function, [])
    |> schema_record_name()
  end

  defp schema_record_name(%SchemaRecord{name: name}), do: name

  defp compile_record(%SchemaRecord{} = record, codec, compile_type) do
    fields =
      record.fields
      |> Enum.with_index()
      |> Enum.map(fn {%SchemaField{} = field, index} ->
        %CompiledField{
          id: field.id,
          name: field.name,
          type: compile_type.(field.type),
          bit: 1 <<< index,
          required?: field.required?,
          default?: field.default?,
          default: field.default
        }
      end)

    {minimum, maximum, table} = field_table(fields)

    %CompiledRecord{
      name: record.name,
      fields: fields,
      fields_by_name: Map.new(fields, &{&1.name, &1}),
      field_table: table,
      minimum_field_id: minimum,
      maximum_field_id: maximum,
      required_mask:
        Enum.reduce(fields, 0, fn field, mask ->
          if field.required?, do: mask ||| field.bit, else: mask
        end),
      known_names: MapSet.new(fields, & &1.name),
      codec: codec,
      codec_version: codec_version(codec),
      union?: record.union?
    }
  end

  defp codec_version(codec) when is_atom(codec) and not is_nil(codec) do
    if function_exported?(codec, :version, 0), do: codec.version()
  end

  defp codec_version(_codec), do: nil

  defp field_table([]), do: {0, -1, {}}

  defp field_table(fields) do
    minimum = fields |> hd() |> Map.fetch!(:id)
    maximum = fields |> List.last() |> Map.fetch!(:id)
    fields_by_id = Map.new(fields, &{&1.id, &1})

    table =
      minimum..maximum
      |> Enum.map(&Map.get(fields_by_id, &1))
      |> List.to_tuple()

    {minimum, maximum, table}
  end
end
