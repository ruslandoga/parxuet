defmodule Parxuet.MixProject do
  use Mix.Project

  def project do
    [
      app: :parxuet,
      version: "0.1.0",
      elixir: "~> 1.20",
      start_permanent: Mix.env() == :prod,
      package: package(),
      deps: [
        {:rustler, "~> 0.38.0", runtime: false}
      ]
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  # Explicit native sources make source builds reproducible while keeping
  # platform-specific artifacts in priv/native out of Hex packages.
  defp package do
    [
      files: [
        "lib",
        "native/parxuet_native/src",
        "native/parxuet_native/Cargo.toml",
        "native/parxuet_native/Cargo.lock",
        "mix.exs",
        "mix.lock",
        "mise.toml",
        "README.md",
        "README_ARROW_NATIVE_PROTOTYPE.md"
      ]
    ]
  end
end
