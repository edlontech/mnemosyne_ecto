defmodule MnemosyneEcto.Schema.TagKey do
  @moduledoc """
  Ecto schema for the V3 `mnemosyne_tag_keys` table.

  A row is one lexical key of a tag node or, with kind `"owner"`, the exact
  owner of a normalized label in its tenant, repo and audience. The typed
  `audience_key` keeps the column a binary on both engines.
  """
  use Ecto.Schema

  @type t :: %__MODULE__{}
  @primary_key false
  @timestamps_opts false

  schema "mnemosyne_tag_keys" do
    field :tenant_id, :string, primary_key: true
    field :repo_id, :string, primary_key: true
    field :audience_key, :binary, primary_key: true
    field :kind, :string, primary_key: true
    field :value, :string, primary_key: true
    field :node_id, :string, primary_key: true
  end
end
