if Code.ensure_loaded?(Ecto.Adapters.SQLite3) do
  defmodule MnemosyneEcto.Adapter.SQLite do
    @moduledoc """
    SQLite + sqlite-vec implementation of `MnemosyneEcto.Adapter`.

    Stores embeddings as float32 blobs in a regular table (`float[N]` column),
    performs KNN via sqlite-vec's `vec_distance_cosine/2` with an `ORDER BY`
    brute-force scan (which honours the tenant/repo/type SQL filters), and tracks
    the migrated schema version in a dedicated `#{"<prefix>"}schema_version` table.

    The `sqlite-vec` extension must be loaded on every connection via the repo's
    `:load_extensions` option, e.g.

        config :my_app, MyApp.Repo,
          adapter: Ecto.Adapters.SQLite3,
          load_extensions: [MnemosyneEcto.SqliteVec.path()]
    """

    @behaviour MnemosyneEcto.Adapter

    use Ecto.Migration

    import Ecto.Query

    alias MnemosyneEcto.Schema.Node.SQLite, as: NodeSchema
    alias MnemosyneEcto.SqliteVec.Float32

    @impl true
    def node_schema, do: NodeSchema

    @impl true
    def encode_embedding(nil), do: nil
    def encode_embedding(list) when is_list(list), do: Float32.new(list)
    def encode_embedding(%Float32{} = vec), do: vec

    @impl true
    def decode_embedding(nil), do: nil
    def decode_embedding(%Float32{} = vec), do: Float32.to_list(vec)
    def decode_embedding(list) when is_list(list), do: list

    @impl true
    def vector_search(state, type, query_embedding, limit) do
      type_str = Atom.to_string(type)
      query_blob = query_embedding |> Float32.new() |> Float32.to_binary()

      from n in {"#{state.prefix}nodes", NodeSchema},
        where: n.tenant_id == ^state.tenant_id,
        where: n.repo_id == ^state.repo_id,
        where: n.type == ^type_str,
        where: not is_nil(n.embedding),
        order_by:
          fragment("vec_distance_cosine(?, vec_f32(?))", n.embedding, type(^query_blob, :binary)),
        limit: ^limit
    end

    @impl true
    def order_by_distance(query, embedding) do
      blob = embedding |> Float32.new() |> Float32.to_binary()

      from n in query,
        order_by:
          fragment("vec_distance_cosine(?, vec_f32(?))", n.embedding, type(^blob, :binary))
    end

    # sqlite-vec neither clamps nor handles a zero vector, whose NaN SQLite turns into NULL.
    @impl true
    def cosine_similarity do
      dynamic(
        [subject: s, candidate: c],
        fragment(
          "COALESCE(MAX(-1.0, MIN(1.0, 1.0 - vec_distance_cosine(?, ?))), 0.0)",
          c.embedding,
          s.embedding
        )
      )
    end

    @impl true
    def where_tag_labels(query, labels) do
      labels_json = JSON.encode!(labels)

      from n in query,
        where:
          fragment(
            "json_extract(?, '$.label') IN (SELECT value FROM json_each(?)) OR EXISTS (SELECT 1 FROM json_each(?, '$.aliases') AS a WHERE a.value IN (SELECT value FROM json_each(?)))",
            n.data,
            ^labels_json,
            n.data,
            ^labels_json
          )
    end

    @impl true
    def setup(_opts), do: :ok

    @impl true
    # Ecto requires a type atom. The dimension is fixed by the migration, not request data.
    # sobelow_skip ["DOS.BinToAtom"]
    def embedding_column_type(dimensions) when is_integer(dimensions) and dimensions > 0,
      do: :"float[#{dimensions}]"

    @impl true
    def timestamp_column_type, do: :utc_datetime_usec

    @impl true
    def create_vector_indexes(_table, _opts), do: :ok

    @impl true
    def migrated_version(repo, prefix) do
      table_name = "#{prefix}schema_version"

      case repo.query("SELECT version FROM #{table_name} LIMIT 1") do
        {:ok, %{rows: [[version]]}} when is_integer(version) -> version
        _ -> 0
      end
    end

    @impl true
    def set_version(prefix, version) do
      table_name = "#{prefix}schema_version"
      execute "CREATE TABLE IF NOT EXISTS #{table_name} (version INTEGER NOT NULL)"
      execute "DELETE FROM #{table_name}"
      execute "INSERT INTO #{table_name} (version) VALUES (#{version})"
    end

    @impl true
    def teardown(prefix) do
      execute "DROP TABLE IF EXISTS #{prefix}schema_version"
    end
  end
end
