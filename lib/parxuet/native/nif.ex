defmodule Parxuet.Native.Nif do
  @moduledoc false

  use Rustler, otp_app: :parxuet, crate: "parxuet_native"

  def decode_metadata_unchecked_dirty(_binary), do: :erlang.nif_error(:nif_not_loaded)
  def metadata_summary_dirty(_resource), do: :erlang.nif_error(:nif_not_loaded)
  def copy_original_dirty(_resource), do: :erlang.nif_error(:nif_not_loaded)
  def encode_canonical_dirty(_resource), do: :erlang.nif_error(:nif_not_loaded)

  def decode_and_copy_original_unchecked_dirty(_binary),
    do: :erlang.nif_error(:nif_not_loaded)

  def decode_and_encode_canonical_unchecked_dirty(_binary),
    do: :erlang.nif_error(:nif_not_loaded)
end
