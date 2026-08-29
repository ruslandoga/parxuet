defmodule Parxuet.Thrift.CompiledTest do
  use ExUnit.Case, async: true

  alias Parxuet.Thrift.Compact
  alias Parxuet.Thrift.Compiled
  alias Parxuet.Thrift.Compiled.Enumeration
  alias Parxuet.Thrift.Compiled.Record
  alias Parxuet.Thrift.Error
  alias Parxuet.Thrift.Schema

  defmodule ReferencedSchemas do
    @moduledoc false

    def child do
      Schema.record(:child, [
        Schema.field(1, :label, :string, required: true),
        Schema.field(3, :enabled, :bool)
      ])
    end
  end

  defmodule MismatchedCodec do
    @moduledoc false

    def version, do: :current

    def field_index(:current, _record, _field_id), do: 10_000
    def field_index(_stale, _record, _field_id), do: :stale

    def encode_fields(_version, _record, _value, _field_table), do: :stale

    def union_field_index(:current, _record, _tag), do: 10_000
    def union_field_index(_stale, _record, _tag), do: :stale
  end

  test "pre-resolves a schema closure and builds dense field metadata" do
    schema = schema()
    assert %Record{} = compiled = Compiled.compile(schema)

    assert Enum.map(compiled.fields, & &1.name) == [:id, :mode, :child, :values]
    assert Enum.map(compiled.fields, & &1.bit) == [1, 2, 4, 8]
    assert compiled.required_mask == 5

    assert Compiled.field(compiled, 1).name == :id
    assert Compiled.field(compiled, 2).name == :mode
    assert Compiled.field(compiled, 3).name == :child
    assert Compiled.field(compiled, 4) == nil
    assert Compiled.field(compiled, 5).name == :values
    assert Compiled.field(compiled, -1) == nil
    assert Compiled.field(compiled, 32_767) == nil

    assert %Enumeration{} = Compiled.field(compiled, 2).type
    assert %Record{} = Compiled.field(compiled, 3).type
  end

  test "compiled schemas are byte-identical and decode the same values" do
    schema = schema()
    compiled = Compiled.compile(schema)

    value = %{
      id: 123_456,
      mode: {:unknown, 99},
      child: %{label: "parquet", enabled: false},
      values: [1, -2, 3]
    }

    assert {:ok, encoded} = Compact.encode(value, schema)
    assert Compact.encode(value, compiled) == {:ok, encoded}

    assert Compact.decode(encoded <> "tail", compiled) ==
             Compact.decode(encoded <> "tail", schema)

    assert {:ok, ^value, "tail"} = Compact.decode(encoded <> "tail", compiled)
  end

  test "compiled records preserve arbitrary order, unknown skips, and exact errors" do
    schema =
      Schema.record(:known_fields, [
        Schema.field(1, :first, :i32, required: true),
        Schema.field(3, :last, :i32, required: true)
      ])

    compiled = Compiled.compile(schema)

    # Known field 3 precedes field 1. Field 2 is an unknown list<struct<string>>.
    arbitrary_order = hex("35 10 05 02 0E 00")
    unknown_nested = hex("15 0E 19 1C 18 01 78 00 15 10 00")

    assert Compact.decode(arbitrary_order, compiled) ==
             {:ok, %{first: 7, last: 8}, ""}

    assert Compact.decode(unknown_nested, compiled) ==
             Compact.decode(unknown_nested, schema)

    invalid_inputs = [
      {hex("15 02 05 02 00"), []},
      {hex("16 02 00"), []},
      {<<0>>, []},
      {hex("15 0E 19 1C 18 01"), []},
      {unknown_nested, [max_nodes: 3]},
      {unknown_nested, [max_bytes: 4]},
      {unknown_nested, [max_depth: 1]}
    ]

    for {binary, options} <- invalid_inputs do
      assert {:error, %Error{}} = expected = Compact.decode(binary, schema, options)
      assert Compact.decode(binary, compiled, options) == expected
    end
  end

  test "compiled encoding preserves validation, paths, and limits" do
    schema = schema()
    compiled = Compiled.compile(schema)

    cases = [
      {%{}, []},
      {%{id: 1, child: %{label: "ok"}, typo: 2}, []},
      {%{id: 1, child: %{label: nil}}, []},
      {%{id: 1, child: %{label: "abcd"}}, [max_binary_size: 3]},
      {%{id: 1, child: %{label: "ok"}, values: [1, 2]}, [max_collection_size: 1]},
      {%{id: 1, child: %{label: "ok"}}, [max_depth: 0]},
      {%{id: 1, child: %{label: "ok"}}, [max_bytes: 2]}
    ]

    for {value, options} <- cases do
      assert {:error, %Error{}} = expected = Compact.encode(value, schema, options)
      assert Compact.encode(value, compiled, options) == expected
    end
  end

  test "codec version mismatches and invalid generated indexes use record-local fallbacks" do
    schema =
      Schema.record(:versioned, [
        Schema.field(1, :first, :i32, required: true),
        Schema.field(3, :last, :i32)
      ])

    compiled = Compiled.compile(schema, codec: MismatchedCodec, references: :resolved)
    stale = %{compiled | codec_version: :stale}
    value = %{first: 7, last: 8}

    assert compiled.codec_version == :current
    assert Compiled.field(compiled, 1).name == :first
    assert Compiled.field(stale, 3).name == :last

    assert {:ok, encoded} = Compact.encode(value, schema)
    assert Compact.encode(value, compiled) == {:ok, encoded}
    assert Compact.encode(value, stale) == {:ok, encoded}
    assert Compact.decode(encoded, compiled) == {:ok, value, ""}
    assert Compact.decode(encoded, stale) == {:ok, value, ""}

    union =
      Schema.union(:versioned_union, [
        Schema.field(1, :first, :i32),
        Schema.field(3, :last, :string)
      ])

    compiled_union = Compiled.compile(union, codec: MismatchedCodec, references: :resolved)
    stale_union = %{compiled_union | codec_version: :stale}

    assert Compiled.union_field(compiled_union, :last).name == :last
    assert Compiled.union_field(stale_union, :first).name == :first

    assert Compact.encode({:last, "value"}, compiled_union) ==
             Compact.encode({:last, "value"}, union)
  end

  defp schema do
    mode = Schema.enumeration(:mode, plain: 0, dictionary: 8)

    Schema.record(:root, [
      Schema.field(1, :id, :i64, required: true),
      Schema.field(2, :mode, mode),
      Schema.field(3, :child, Schema.ref(ReferencedSchemas, :child), required: true),
      Schema.field(5, :values, {:list, :i32})
    ])
  end

  defp hex(value) do
    value
    |> String.replace(~r/\s+/, "")
    |> Base.decode16!(case: :mixed)
  end
end
