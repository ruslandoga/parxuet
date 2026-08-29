# Arrow Rustler footer prototype

This isolated prototype uses Rustler 0.38 and Apache Arrow Rust `parquet`
59.2.0 with default features disabled. Rust 1.98.0 is pinned through
`mise.toml`.

The native resource owns Arrow's decoded `ParquetMetaData` plus the exact
original footer bytes. Exact retention is intentional: Arrow's public semantic
model does not expose every wire field (for example `ColumnMetaData` key/value
metadata) and cannot re-emit unknown future fields. `copy_original_footer/1`
and `decode_and_copy_original/1` therefore copy the validated original; they
are controls, not writer benchmarks. The explicitly named
`encode_canonical_footer/1` and `decode_and_encode_canonical/1` use Arrow's public
`ParquetMetaDataWriter` and may normalize schema, encoding order, column order,
optional totals, statistics, and unknown fields. Canonical output is tested by
semantic re-decoding, never by unconditional byte identity.

Resource finalization is an experimental-backend caveat: the BEAM may invoke a
Rustler resource destructor during ordinary scheduler GC, and dropping a large
Arrow metadata tree is not automatically dirty-scheduled. Keep the configured
resource limits and concurrency conservative in latency-sensitive services. A
production native backend should provide lifecycle-aware background cleanup or
an explicit dirty-scheduled release operation.

Decode uses `ParquetMetaDataReader::decode_metadata_with_options` with full
`PageEncodingStats`, rather than Arrow's default lossy bitmask optimization.
This is the public preservation-capable sibling of `decode_metadata` and uses
the same internal decoder.

All NIFs are scheduled on dirty CPU threads. Native panics are caught and the
release profile retains Rust's unwind behavior.

## Safe boundary

`decode_footer/1`, `decode_and_copy_original/1`, and
`decode_and_encode_canonical/1` are safe by
default. They first run Parxuet's schema-aware pure-Elixir Compact Protocol
decoder, which validates expected field wire types with limits of 64 MiB, 64
wire levels, 131,072 values in one collection, and one million decoded nodes.
Only the exact decoded prefix is eligible to cross the NIF boundary; these APIs
reject any remainder.

An iterative semantic pass then checks the allocation shape that a flat
Parquet schema can induce inside Arrow:

- at most 8,192 flattened schema elements and leaf columns;
- at most 100,000 row groups and 131,072 total column chunks;
- at most 64 logical schema levels;
- at most 64 MiB of aggregate expanded leaf-path name bytes;
- exactly one complete preorder schema tree;
- exactly one column chunk per leaf in every row group.

`unsafe_decode_footer/1`, `unsafe_decode_and_copy_original/1`, and
`unsafe_decode_and_encode_canonical/1` bypass this schema-aware pass. They
exist only to measure the Arrow backend on already-trusted fixture bytes.
Native parser or allocator failures can terminate the BEAM VM, so application
data must use the safe entry points.

## Native defense in depth

Arrow 59.2 validates required fields and schema semantics and bounds unknown
field recursion, but its public decoder can reserve vectors directly from
declared Thrift list lengths. The native layer therefore also performs a
generic structural budget pass that does not copy input bytes before Arrow:

- footer payload: 64 MiB;
- a single collection: 131,072 values;
- all collection values: 262,144;
- flattened schema: 8,192 elements;
- one schema name: 1 MiB, and all expanded leaf paths: 64 MiB;
- compact-protocol and logical-schema depth: 64;
- exactly one complete footer; trailing bytes are rejected.

This generic native pass is defense in depth, not a replacement for the safe
Elixir boundary: it deliberately does not know every Parquet field's expected
wire type. It also rejects overflowing varints, truncated binary values,
malformed schema child counts, and invalid collection element types.

Encrypted footers are out of scope while the `parquet` encryption feature is
disabled. Unknown future wire fields remain available through exact retention
only when Arrow can decode the rest of the footer; Arrow canonical encoding is
not an unknown-field-preserving operation.

Known Arrow canonicalizations/losses include `ColumnMetaData` key/value pairs,
statistics `nan_count`, IEEE-754/unknown column-order variants, unknown Thrift
fields, encryption metadata while the feature is disabled, encoding order and
duplicates, top-level row-count recomputation, and always emitting optional
compressed-size and column-order information. Exact-original copying preserves
these bytes after successful decode; only `encode_canonical_footer/1` is a
metadata writer performance measurement.

## API

```elixir
{:ok, resource} = Parxuet.Native.decode_footer(footer_payload)
summary = Parxuet.Native.summary(resource)
{:ok, exact_payload} = Parxuet.Native.copy_original_footer(resource)
{:ok, canonical_payload} = Parxuet.Native.encode_canonical_footer(resource)
```

Run tests with:

```sh
mise install
mix deps.get
PARXUET_FIXTURE_DIR=/path/to/fixtures mise exec -- mix test
mise exec -- cargo test --manifest-path native/parxuet_native/Cargo.toml
```
