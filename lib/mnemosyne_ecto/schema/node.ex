defmodule MnemosyneEcto.Schema.Node do
  @moduledoc """
  Shared definition for the polymorphic `mnemosyne_nodes` table schema.

  All node types (semantic, episodic, procedural, etc.) live in a single table
  with a JSON `data` field and a vector `embedding` column. Adjacency lives in the
  V3 edges table; the legacy `links` column is kept for pre-cutover recovery and
  is not loaded by queries. The embedding
  column type is the only thing that differs between database engines, so the
  concrete schema modules (`MnemosyneEcto.Schema.Node.Postgres` and
  `MnemosyneEcto.Schema.Node.SQLite`) inject it via `use`.

      use MnemosyneEcto.Schema.Node, embedding_type: Pgvector.Ecto.Vector
  """

  @doc false
  defmacro __using__(opts) do
    embedding_type = Keyword.fetch!(opts, :embedding_type)

    quote do
      use Ecto.Schema

      @type t :: %__MODULE__{}
      @primary_key {:id, :string, autogenerate: false}
      @timestamps_opts false

      schema "mnemosyne_nodes" do
        field :tenant_id, :string
        field :repo_id, :string
        field :type, :string
        field :data, :map, default: %{}
        field :embedding, unquote(embedding_type)
        field :links, MnemosyneEcto.Ecto.Links, default: %{}, load_in_query: false
        field :created_at, :utc_datetime_usec
        field :revision, :integer, default: 0
        field :negative_digest, :binary
      end
    end
  end
end
