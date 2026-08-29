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

  @registry_cache_key {__MODULE__, :registry}
  @not_cached {__MODULE__, :not_cached}
  @cache_version {
    2,
    Schema.module_info(:md5),
    Generated.module_info(:md5),
    Compiled.module_info(:md5)
  }

  for root <- @roots do
    @spec unquote(root)() :: Compiled.Record.t()
    def unquote(root)(), do: fetch_root(unquote(root))
  end

  @doc false
  @spec record(atom()) :: Compiled.Record.t()
  def record(name), do: registry() |> Map.fetch!(:records) |> Map.fetch!(name)

  @spec warmup() :: :ok
  def warmup do
    Enum.each(@roots, &fetch_root/1)
    :ok
  end

  defp fetch_root(root) do
    key = {__MODULE__, :root, root}

    case :persistent_term.get(key, @not_cached) do
      {@cache_version, plan} -> plan
      _missing_or_stale -> compile_and_cache_root(key, root)
    end
  end

  defp compile_and_cache_root(key, root) do
    plan =
      root
      |> then(&apply(Schema, &1, []))
      |> Compiled.compile(
        codec: Generated,
        resolver: __MODULE__,
        references: :resolved
      )

    :persistent_term.put(key, {@cache_version, plan})
    plan
  end

  # Kept for symbolic plans retained across an application upgrade and callers
  # of the internal record resolver. New roots contain no symbolic references.
  defp registry do
    case :persistent_term.get(@registry_cache_key, @not_cached) do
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

    :persistent_term.put(@registry_cache_key, {@cache_version, registry})
    registry
  end
end
