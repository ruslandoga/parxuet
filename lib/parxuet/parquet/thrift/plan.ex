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
  @cache_layout_version 2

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
    version = cache_version()

    case :persistent_term.get(key, @not_cached) do
      {^version, plan} -> plan
      _missing_or_stale -> compile_and_cache_root(key, root, version)
    end
  end

  defp compile_and_cache_root(key, root, version) do
    plan =
      root
      |> then(&apply(Schema, &1, []))
      |> Compiled.compile(
        codec: Generated,
        resolver: __MODULE__,
        references: :resolved
      )

    if cache_version() == version do
      :persistent_term.put(key, {version, plan})
      plan
    else
      fetch_root(root)
    end
  end

  # Kept for symbolic plans retained across an application upgrade and callers
  # of the internal record resolver. New roots contain no symbolic references.
  defp registry do
    version = cache_version()

    case :persistent_term.get(@registry_cache_key, @not_cached) do
      {^version, registry} -> registry
      _missing_or_stale -> compile_and_cache_registry(version)
    end
  end

  defp compile_and_cache_registry(version) do
    schemas = Map.new(@roots, &{&1, apply(Schema, &1, [])})

    registry =
      Compiled.compile_registry(schemas,
        codec: Generated,
        resolver: __MODULE__
      )

    if cache_version() == version do
      :persistent_term.put(@registry_cache_key, {version, registry})
      registry
    else
      registry()
    end
  end

  defp cache_version do
    {
      @cache_layout_version,
      Schema.module_info(:md5),
      generated_version(),
      Compiled.module_info(:md5)
    }
  end

  defp generated_version do
    if function_exported?(Generated, :version, 0) do
      Generated.version()
    else
      {:legacy, Generated.module_info(:md5)}
    end
  end
end
