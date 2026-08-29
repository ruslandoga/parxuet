defmodule Parxuet.Thrift.Schema do
  @moduledoc false

  defmodule Field do
    @moduledoc false

    @enforce_keys [:id, :name, :type]
    defstruct [:id, :name, :type, :default, required?: false, default?: false]

    @type t :: %__MODULE__{
            id: integer(),
            name: atom(),
            type: term(),
            required?: boolean(),
            default?: boolean(),
            default: term()
          }
  end

  defmodule Record do
    @moduledoc false

    @enforce_keys [:name, :fields, :fields_by_id]
    defstruct [:name, :fields, :fields_by_id, union?: false]

    @type t :: %__MODULE__{
            name: atom(),
            fields: [Field.t()],
            fields_by_id: %{integer() => Field.t()},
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

  @type primitive :: :bool | :i8 | :i16 | :i32 | :i64 | :double | :binary | :string
  @type schema_ref :: {:ref, module(), atom()}
  @type type :: primitive() | {:list, type()} | schema_ref() | Record.t() | Enumeration.t()

  @spec field(integer(), atom(), type(), keyword()) :: Field.t()
  def field(id, name, type, options \\ [])
      when is_integer(id) and id >= -32_768 and id <= 32_767 and id != 0 and is_atom(name) do
    default? = Keyword.has_key?(options, :default)
    options = Keyword.validate!(options, required: false, default: nil)

    %Field{
      id: id,
      name: name,
      type: type,
      required?: options[:required],
      default?: default?,
      default: options[:default]
    }
  end

  @spec record(atom(), [Field.t()], keyword()) :: Record.t()
  def record(name, fields, options \\ []) when is_atom(name) and is_list(fields) do
    options = Keyword.validate!(options, union: false)
    fields = Enum.sort_by(fields, & &1.id)
    fields_by_id = Map.new(fields, &{&1.id, &1})
    fields_by_name = Map.new(fields, &{&1.name, &1})

    cond do
      map_size(fields_by_id) != length(fields) ->
        raise ArgumentError, "duplicate field id in #{name}"

      map_size(fields_by_name) != length(fields) ->
        raise ArgumentError, "duplicate field name in #{name}"

      true ->
        :ok
    end

    %Record{
      name: name,
      fields: fields,
      fields_by_id: fields_by_id,
      union?: options[:union]
    }
  end

  @spec union(atom(), [Field.t()]) :: Record.t()
  def union(name, fields), do: record(name, fields, union: true)

  @spec enumeration(atom(), keyword(integer())) :: Enumeration.t()
  def enumeration(name, values) when is_atom(name) and is_list(values) do
    by_name = Map.new(values)
    by_value = Map.new(values, fn {key, value} -> {value, key} end)

    if map_size(by_name) != length(values) or map_size(by_value) != length(values) do
      raise ArgumentError, "duplicate enum name or value in #{name}"
    end

    %Enumeration{name: name, by_name: by_name, by_value: by_value}
  end

  @spec ref(module(), atom()) :: schema_ref()
  def ref(module, function) when is_atom(module) and is_atom(function) do
    {:ref, module, function}
  end
end
