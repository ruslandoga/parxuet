defmodule Parxuet.Thrift.Error do
  @moduledoc false

  defexception [:reason, :offset, :details, path: []]

  @type t :: %__MODULE__{
          reason: atom(),
          offset: non_neg_integer() | nil,
          path: [atom() | non_neg_integer() | {:field, integer()}],
          details: term()
        }

  @impl Exception
  def message(%__MODULE__{} = error) do
    location =
      case error.offset do
        nil -> ""
        offset -> " at byte #{offset}"
      end

    path =
      case error.path do
        [] -> ""
        parts -> " at #{format_path(parts)}"
      end

    details =
      case error.details do
        nil -> ""
        value -> ": #{inspect(value)}"
      end

    "Thrift #{error.reason}#{location}#{path}#{details}"
  end

  defp format_path(parts) do
    Enum.map_join(parts, ".", fn
      part when is_atom(part) -> Atom.to_string(part)
      part when is_integer(part) -> Integer.to_string(part)
      {:field, id} -> "field(#{id})"
    end)
  end
end
