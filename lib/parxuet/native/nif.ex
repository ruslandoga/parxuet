defmodule Parxuet.Native.Nif do
  @moduledoc false

  use Rustler, otp_app: :parxuet, crate: "parxuet_native"

  def decode_metadata_unchecked_dirty(_binary), do: :erlang.nif_error(:nif_not_loaded)
  def metadata_summary_dirty(_resource), do: :erlang.nif_error(:nif_not_loaded)
  def encode_original_dirty(_resource), do: :erlang.nif_error(:nif_not_loaded)
  def encode_canonical_dirty(_resource), do: :erlang.nif_error(:nif_not_loaded)
  def round_trip_metadata_unchecked_dirty(_binary), do: :erlang.nif_error(:nif_not_loaded)

  def canonical_round_trip_metadata_unchecked_dirty(_binary),
    do: :erlang.nif_error(:nif_not_loaded)
end
