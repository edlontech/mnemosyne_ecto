defmodule MnemosyneEcto.Audience do
  @moduledoc """
  Storage form of node audiences: a deterministic external term, or NULL for an
  unclassified node. NULL counts as `:repo`, as in
  `Mnemosyne.AccessControl.View.scope/2`.
  """

  @repo :erlang.term_to_binary(:repo, [:deterministic])

  @doc "Encoded `:repo`, the value a NULL stored audience is compared as."
  @spec repo() :: binary()
  def repo, do: @repo

  @doc "Encodes an audience for storage. Nil stays nil."
  @spec encode(term()) :: binary() | nil
  def encode(nil), do: nil
  def encode(audience), do: :erlang.term_to_binary(audience, [:deterministic])

  @doc "Decodes a stored audience. Nil stays nil, and `:safe` blocks atom creation."
  @spec decode(binary() | nil) :: term()
  def decode(nil), do: nil

  # sobelow_skip ["Misc.BinToTerm"]
  def decode(audience), do: :erlang.binary_to_term(audience, [:safe])

  @doc """
  Never-null lookup key of a decoded audience. Nil and `:repo` share a key, and
  re-encoding keeps keys equal across encoder versions.
  """
  @spec key(term()) :: binary()
  def key(audience), do: encode(audience || :repo)
end
