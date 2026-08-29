defmodule Parxuet.NativeFooterBench do
  alias Parxuet.Native

  @warmup_ms String.to_integer(System.get_env("BENCH_WARMUP_MS", "300"))
  @measure_ms String.to_integer(System.get_env("BENCH_MEASURE_MS", "1000"))
  @batch 16

  def run([directory]) do
    fixtures =
      directory
      |> Path.join("*.parquet")
      |> Path.wildcard()
      |> Enum.sort()
      |> Enum.map(fn path ->
        footer = extract_footer!(path)
        {:ok, resource} = Native.unsafe_decode_footer(footer)
        {path, footer, resource}
      end)

    IO.puts(
      "operation\tfixture\tfooter_bytes\tscheduler\titerations\ttotal_ns\tns_per_op\tops_per_sec"
    )

    for {path, footer, resource} <- fixtures,
        {operation, function} <- [
          unsafe_decode_resource: fn -> Native.unsafe_decode_footer(footer) end,
          summary: fn -> Native.summary(resource) end,
          copy_original: fn -> Native.copy_original_footer(resource) end,
          canonical_encode: fn -> Native.encode_canonical_footer(resource) end,
          unsafe_decode_and_copy_original: fn ->
            Native.unsafe_decode_and_copy_original(footer)
          end,
          unsafe_decode_and_canonical_encode: fn ->
            Native.unsafe_decode_and_encode_canonical(footer)
          end
        ] do
      :erlang.garbage_collect()
      smoke!(operation, function.())
      :erlang.garbage_collect()
      {iterations, total_ns} = benchmark(function)
      ns_per_op = total_ns / iterations
      ops_per_sec = iterations * 1_000_000_000 / total_ns

      IO.puts(
        Enum.join(
          [
            operation,
            Path.basename(path),
            byte_size(footer),
            :dirty_cpu,
            iterations,
            total_ns,
            :erlang.float_to_binary(ns_per_op, decimals: 1),
            :erlang.float_to_binary(ops_per_sec, decimals: 1)
          ],
          "\t"
        )
      )
    end
  end

  def run(_arguments), do: raise("usage: mix run bench/native_footer_bench.exs FIXTURE_DIRECTORY")

  defp benchmark(function) do
    warmup_deadline = deadline(@warmup_ms)
    loop_until(function, warmup_deadline, 0)

    start = System.monotonic_time()
    iterations = loop_until(function, start + milliseconds(@measure_ms), 0)

    {iterations, System.monotonic_time() - start}
    |> then(fn {count, native_time} ->
      {count, System.convert_time_unit(native_time, :native, :nanosecond)}
    end)
  end

  defp smoke!(:summary, value) when is_map(value), do: :ok
  defp smoke!(_operation, {:ok, value}) when is_reference(value) or is_binary(value), do: :ok
  defp smoke!(operation, result), do: raise("#{operation} smoke check failed: #{inspect(result)}")

  defp loop_until(function, deadline, iterations) do
    if System.monotonic_time() >= deadline do
      iterations
    else
      Enum.reduce(1..@batch, nil, fn _, _ -> function.() end)
      loop_until(function, deadline, iterations + @batch)
    end
  end

  defp deadline(milliseconds), do: System.monotonic_time() + milliseconds(milliseconds)
  defp milliseconds(value), do: System.convert_time_unit(value, :millisecond, :native)

  defp extract_footer!(path) do
    file = File.read!(path)
    size = byte_size(file)
    <<footer_length::little-32, "PAR1">> = binary_part(file, size - 8, 8)
    binary_part(file, size - 8 - footer_length, footer_length)
  end
end

Parxuet.NativeFooterBench.run(System.argv())
