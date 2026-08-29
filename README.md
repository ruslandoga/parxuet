# Parxuet

Parxuet is a pure Elixir implementation of the Apache Parquet file format. Its core metadata codec
does not call native code: it includes a bounded Apache Thrift Compact Protocol encoder and decoder,
schema-generated Parquet record plans, unknown-field skipping, and the Parquet 2.13.0 metadata
schema.

The project is currently in its foundational stage; column and page data readers and writers are
not implemented yet. An experimental Apache Arrow Rustler footer backend is included as a
performance reference, with an opaque resource API and a safe pure-Elixir validation boundary. See
[the native prototype notes](README_ARROW_NATIVE_PROTOTYPE.md) for its API and semantic caveats.

Parxuet targets Elixir 1.20 or later. The native comparison backend pins Rust 1.98.0 through
`mise.toml`.
