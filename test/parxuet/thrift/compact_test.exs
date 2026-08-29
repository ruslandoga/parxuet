defmodule Parxuet.Thrift.CompactTest do
  use ExUnit.Case, async: true

  alias Parxuet.Thrift.Compact
  alias Parxuet.Thrift.Error
  alias Parxuet.Thrift.Schema

  defmodule ReferencedSchemas do
    @moduledoc false
    def boolean, do: :bool
  end

  describe "Compact struct encoding" do
    test "matches the canonical scalar field vector" do
      schema =
        Schema.record(:scalar_fields, [
          Schema.field(1, :number, :i32, required: true),
          Schema.field(2, :yes, :bool),
          Schema.field(3, :no, :bool),
          Schema.field(4, :text, :string)
        ])

      encoded = hex("15 01 11 12 18 01 41 00")
      value = %{number: -1, yes: true, no: false, text: "A"}

      assert {:ok, ^encoded} = Compact.encode(value, schema)
      assert {:ok, ^value, "payload"} = Compact.decode(encoded <> "payload", schema)
    end

    test "restores field-id state after a nested struct" do
      inner = Schema.record(:inner, [Schema.field(1, :value, :i32, required: true)])

      outer =
        Schema.record(:outer, [
          Schema.field(1, :first, :i32, required: true),
          Schema.field(2, :inner, inner, required: true),
          Schema.field(3, :last, :i32, required: true)
        ])

      encoded = hex("15 02 1C 15 04 00 15 06 00")
      value = %{first: 1, inner: %{value: 2}, last: 3}

      assert {:ok, ^encoded} = Compact.encode(value, outer)
      assert {:ok, ^value, ""} = Compact.decode(encoded, outer)
    end

    test "skips an unknown nested list of structs" do
      schema =
        Schema.record(:known_fields, [
          Schema.field(1, :first, :i32, required: true),
          Schema.field(3, :last, :i32, required: true)
        ])

      encoded = hex("15 0E 19 1C 18 01 78 00 15 10 00")

      assert {:ok, %{first: 7, last: 8}, ""} = Compact.decode(encoded, schema)
    end

    test "skips Parquet's reserved long-form extension field" do
      schema = Schema.record(:empty, [])
      encoded = hex("08 FE FF 03 01 78 00")

      assert {:ok, %{}, ""} = Compact.decode(encoded, schema)
    end

    test "skips unknown set, map, and UUID wire values" do
      schema = Schema.record(:empty, [])

      # field 1: set<i16> [1, -1]
      assert {:ok, %{}, ""} = Compact.decode(hex("1A 24 02 01 00"), schema)

      # field 1: map<i32, binary> %{1 => "x"}
      assert {:ok, %{}, ""} = Compact.decode(hex("1B 01 58 02 01 78 00"), schema)

      uuid = <<0x1D, 0::128, 0>>
      assert {:ok, %{}, ""} = Compact.decode(uuid, schema)

      # fields 1..3: i8, i64, and double
      scalars = <<0x13, 0xFF, 0x16, 0x02, 0x17, 1.5::float-little-64, 0>>
      assert {:ok, %{}, ""} = Compact.decode(scalars, schema)

      assert {:error, %Error{reason: :invalid_boolean}} =
               Compact.decode(hex("1A 11 00 00"), schema)
    end

    test "rejects duplicate known fields" do
      schema = Schema.record(:sample, [Schema.field(1, :value, :i32)])
      encoded = hex("15 02 05 02 00")

      assert {:error, %Error{reason: :duplicate_field, path: [:value]}} =
               Compact.decode(encoded, schema)
    end

    test "rejects a known field encoded with the wrong wire type" do
      schema = Schema.record(:sample, [Schema.field(1, :value, :i64)])

      assert {:error, %Error{reason: :type_mismatch, path: [:value]}} =
               Compact.decode(hex("15 02 00"), schema)
    end

    test "validates required fields after STOP" do
      schema = Schema.record(:sample, [Schema.field(1, :value, :i32, required: true)])

      assert {:error, %Error{reason: :missing_required_fields, details: [:value], offset: 1}} =
               Compact.decode(<<0>>, schema)

      assert {:error, %Error{reason: :missing_required_fields, details: [:value]}} =
               Compact.encode(%{}, schema)
    end

    test "rejects nil but preserves false, zero, and empty lists" do
      schema =
        Schema.record(:sample, [
          Schema.field(1, :enabled, :bool),
          Schema.field(2, :count, :i32),
          Schema.field(3, :items, {:list, :string})
        ])

      value = %{enabled: false, count: 0, items: []}
      assert {:ok, encoded} = Compact.encode(value, schema)
      assert {:ok, ^value, ""} = Compact.decode(encoded, schema)

      assert {:error, %Error{reason: :invalid_value, path: [:enabled]}} =
               Compact.encode(%{enabled: nil}, schema)

      assert {:error, %Error{reason: :unknown_fields, details: [:typo]}} =
               Compact.encode(%{typo: 1}, schema)
    end

    test "encodes a referenced boolean in the struct field header" do
      boolean = Schema.ref(ReferencedSchemas, :boolean)
      schema = Schema.record(:referenced_boolean, [Schema.field(1, :value, boolean)])

      assert {:ok, <<0x11, 0x00>>} = Compact.encode(%{value: true}, schema)
      assert {:ok, %{value: true}, ""} = Compact.decode(<<0x11, 0x00>>, schema)

      assert {:error, %Error{reason: :depth_limit}} =
               Compact.encode(%{value: true}, schema, max_depth: 0)

      assert {:error, %Error{reason: :depth_limit}} =
               Compact.decode(<<0x11, 0x00>>, schema, max_depth: 0)
    end
  end

  describe "collections, enums, and unions" do
    test "supports short and extended list sizes" do
      schema = Schema.record(:lists, [Schema.field(1, :values, {:list, :i32})])

      for size <- [0, 14, 15, 128] do
        value = %{values: Enum.to_list(1..size//1)}
        value = if size == 0, do: %{values: []}, else: value

        assert {:ok, encoded} = Compact.encode(value, schema)
        assert {:ok, ^value, ""} = Compact.decode(encoded, schema)
      end
    end

    test "accepts both legal boolean collection type nibbles" do
      schema = Schema.record(:flags, [Schema.field(1, :values, {:list, :bool})])

      assert {:ok, %{values: [true, false]}, ""} =
               Compact.decode(hex("19 21 01 02 00"), schema)

      assert {:ok, %{values: [true, false]}, ""} =
               Compact.decode(hex("19 22 01 02 00"), schema)

      assert {:error, %Error{reason: :invalid_boolean}} =
               Compact.decode(hex("19 21 01 00 00"), schema)
    end

    test "maps known enums to atoms and preserves future values" do
      enum = Schema.enumeration(:mode, plain: 0, dictionary: 8)
      schema = Schema.record(:sample, [Schema.field(1, :mode, enum)])

      assert {:ok, %{mode: {:unknown, 99}}, ""} =
               Compact.decode(hex("15 C6 01 00"), schema)

      assert {:ok, encoded} = Compact.encode(%{mode: {:unknown, 99}}, schema)
      assert encoded == hex("15 C6 01 00")
    end

    test "encodes unions as tagged values and rejects multiple arms" do
      empty = Schema.record(:empty, [])

      union =
        Schema.union(:unit, [
          Schema.field(1, :millis, empty),
          Schema.field(2, :micros, empty)
        ])

      assert {:ok, encoded} = Compact.encode({:millis, %{}}, union)
      assert encoded == hex("1C 00 00")
      assert {:ok, {:millis, %{}}, ""} = Compact.decode(encoded, union)

      assert {:error, %Error{reason: :multiple_union_fields}} =
               Compact.decode(hex("1C 00 1C 00 00"), union)

      assert {:ok, {:unknown, 3, :struct}, ""} = Compact.decode(hex("3C 00 00"), union)

      assert {:error, %Error{reason: :multiple_union_fields}} =
               Compact.decode(hex("3C 00 0C 02 00 00"), union)

      assert {:ok, <<0>>} = Compact.encode(nil, union)
      assert {:error, %Error{reason: :unknown_union_field}} = Compact.encode({:nanos, %{}}, union)
      assert {:error, %Error{reason: :invalid_value}} = Compact.encode(%{}, union)
    end
  end

  describe "numeric and binary values" do
    test "round-trips signed integer boundaries" do
      for {schema, values} <- [
            {:i8, [-128, -1, 0, 1, 127]},
            {:i16, [-32_768, -1, 0, 1, 32_767]},
            {:i32, [-2_147_483_648, -1, 0, 1, 2_147_483_647]},
            {:i64, [-9_223_372_036_854_775_808, -1, 0, 1, 9_223_372_036_854_775_807]}
          ],
          value <- values do
        assert {:ok, encoded} = Compact.encode(value, schema)
        assert {:ok, ^value, ""} = Compact.decode(encoded, schema)
      end

      assert {:error, %Error{reason: :integer_out_of_range}} = Compact.encode(128, :i8)
      assert {:error, %Error{reason: :integer_out_of_range}} = Compact.encode(32_768, :i16)
      assert {:error, %Error{reason: :invalid_value}} = Compact.encode(:one, :i32)
    end

    test "preserves non-finite double bit patterns" do
      values = [
        1.25,
        :positive_infinity,
        :negative_infinity,
        {:nan, 0x7FF8_0000_0000_0042}
      ]

      for value <- values do
        assert {:ok, encoded} = Compact.encode(value, :double)
        assert {:ok, ^value, ""} = Compact.decode(encoded, :double)
      end

      assert {:error, %Error{reason: :invalid_nan_bits}} = Compact.encode({:nan, 0}, :double)
      assert {:error, %Error{reason: :invalid_value}} = Compact.encode(:not_a_double, :double)
    end

    test "validates UTF-8 strings but keeps binary opaque" do
      invalid_utf8 = <<0xFF>>

      assert {:error, %Error{reason: :invalid_utf8}} = Compact.encode(invalid_utf8, :string)
      assert {:error, %Error{reason: :invalid_utf8}} = Compact.decode(<<1, 0xFF>>, :string)

      assert {:ok, encoded} = Compact.encode(invalid_utf8, :binary)
      assert {:ok, ^invalid_utf8, ""} = Compact.decode(encoded, :binary)
      assert {:error, %Error{reason: :invalid_value}} = Compact.encode(42, :binary)
    end

    test "encodes primitive and collection booleans canonically" do
      assert {:ok, <<1>>} = Compact.encode(true, :bool)
      assert {:ok, <<2>>} = Compact.encode(false, :bool)
      assert {:error, %Error{reason: :invalid_value}} = Compact.encode(1, :bool)

      assert {:ok, encoded} = Compact.encode([true, false], {:list, :bool})
      assert encoded == hex("21 01 02")

      for schema <- [:i8, :i16, :double] do
        assert {:ok, _encoded} = Compact.encode([], {:list, schema})
      end
    end
  end

  describe "malformed input and limits" do
    test "all truncation prefixes return structured errors" do
      schema =
        Schema.record(:sample, [
          Schema.field(1, :id, :i64, required: true),
          Schema.field(2, :name, :string, required: true),
          Schema.field(3, :values, {:list, :i32}, required: true)
        ])

      assert {:ok, encoded} =
               Compact.encode(%{id: 123_456, name: "parquet", values: [1, 2, 3]}, schema)

      for size <- 0..(byte_size(encoded) - 1) do
        prefix = binary_part(encoded, 0, size)
        assert {:error, %Error{}} = Compact.decode(prefix, schema)
      end
    end

    test "rejects overflowing varints and invalid type nibbles" do
      assert {:error, %Error{reason: :varint_overflow}} =
               Compact.decode(hex("80 80 80 80 10"), :i32)

      assert {:error, %Error{reason: :varint_overflow}} =
               Compact.decode(hex("80 80 80 80 80"), :i32)

      schema = Schema.record(:empty, [])

      assert {:error, %Error{reason: :invalid_wire_type}} =
               Compact.decode(hex("1E"), schema)

      assert {:error, %Error{reason: :field_id_out_of_range}} =
               Compact.decode(hex("01 FE FF 03 11 00"), schema)
    end

    test "applies binary, collection, depth, node, and byte limits" do
      list_schema = {:list, :binary}
      assert {:ok, encoded} = Compact.encode(["abcd", "efgh"], list_schema)

      assert {:error, %Error{reason: :binary_size_limit}} =
               Compact.decode(encoded, list_schema, max_binary_size: 3)

      assert {:error, %Error{reason: :collection_size_limit}} =
               Compact.decode(encoded, list_schema, max_collection_size: 1)

      assert {:error, %Error{reason: :node_limit}} =
               Compact.decode(encoded, list_schema, max_nodes: 2)

      assert {:error, %Error{reason: :byte_limit}} =
               Compact.decode(encoded, list_schema, max_bytes: 2)

      nested = {:list, {:list, {:list, :i32}}}
      assert {:ok, nested_encoded} = Compact.encode([[[1]]], nested)

      assert {:error, %Error{reason: :depth_limit}} =
               Compact.decode(nested_encoded, nested, max_depth: 1)

      assert {:error, %Error{reason: :binary_size_limit}} =
               Compact.encode("abcd", :binary, max_binary_size: 3)

      assert {:error, %Error{reason: :collection_size_limit}} =
               Compact.encode([1, 2], {:list, :i32}, max_collection_size: 1)

      assert {:error, %Error{reason: :depth_limit}} =
               Compact.encode([[[1]]], nested, max_depth: 1)

      assert {:error, %Error{reason: :byte_limit}} =
               Compact.encode("abcd", :binary, max_bytes: 2)

      assert_raise ArgumentError, fn -> Compact.decode(<<>>, :i32, max_depth: -1) end
      assert_raise ArgumentError, fn -> Compact.encode(1, :i32, max_nodes: 1) end
    end

    test "rejects record and list values of the wrong shape" do
      record = Schema.record(:empty, [])

      assert {:error, %Error{reason: :invalid_value}} = Compact.encode([], record)
      assert {:error, %Error{reason: :invalid_value}} = Compact.encode(%{}, {:list, :i32})

      assert {:error, %Error{reason: :type_mismatch}} =
               Compact.decode(hex("13 00 00"), {:list, :i32})
    end
  end

  defp hex(value) do
    value
    |> String.replace(~r/\s+/, "")
    |> Base.decode16!(case: :mixed)
  end
end
