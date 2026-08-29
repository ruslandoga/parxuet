defmodule Parxuet.Parquet.Thrift.Plan do
  @moduledoc false

  alias Parxuet.Parquet.Thrift.Generated
  alias Parxuet.Parquet.Thrift.Schema
  alias Parxuet.Thrift.Compiled

  @roots [
    :file_metadata,
    :page_header,
    :schema_element,
    :file_crypto_metadata,
    :bloom_filter_header,
    :offset_index,
    :column_index
  ]

  @cache_key {__MODULE__, :registry}
  @not_cached {__MODULE__, :not_cached}
  @cache_version {1, Schema.module_info(:md5), Generated.module_info(:md5)}

  for root <- @roots do
    @spec unquote(root)() :: Compiled.Record.t()
    def unquote(root)(), do: fetch_root(unquote(root))
  end

  @doc false
  @spec record(atom()) :: Compiled.Record.t()
  def record(name), do: registry() |> Map.fetch!(:records) |> Map.fetch!(name)

  @spec warmup() :: :ok
  def warmup do
    _registry = registry()
    :ok
  end

  defp fetch_root(root) do
    registry = registry()
    name = Map.fetch!(registry.roots, root)
    Map.fetch!(registry.records, name)
  end

  defp registry do
    case :persistent_term.get(@cache_key, @not_cached) do
      {@cache_version, registry} -> registry
      _missing_or_stale -> compile_and_cache()
    end
  end

  defp compile_and_cache do
    schemas = Map.new(@roots, &{&1, apply(Schema, &1, [])})

    registry =
      Compiled.compile_registry(schemas,
        codec: Generated,
        resolver: __MODULE__
      )

    :persistent_term.put(@cache_key, {@cache_version, registry})
    registry
  end
end
