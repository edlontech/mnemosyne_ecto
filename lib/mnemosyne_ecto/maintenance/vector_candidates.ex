defmodule MnemosyneEcto.Maintenance.VectorCandidates do
  @moduledoc """
  Exact raw cosine evidence for intent and semantic maintenance items.

  The database ranks every eligible neighbor of the subject and returns only
  the strongest, so no embedding, adjacency or neighbor ID list is decoded.
  A neighbor is eligible when it has the subject's tenant, repo and node type,
  another ID, an embedding and the subject's audience (`nil` counts as
  `:repo`, compared as stored bytes like the metadata audience guard). A
  semantic neighbor must also share a membership tag of that audience with
  the subject and score above `:threshold`. The score is
  `c:MnemosyneEcto.Adapter.cosine_similarity/0`, ties go to the smaller ID and
  retrieval ranking is untouched.

  Projections carry the fields `Mnemosyne.Maintenance.Policy` reads, and the
  item's dependencies are the projected revisions. A subject that is no longer
  stored in scope with its operation's type is `{:error, :stale}`; one without
  an embedding has no candidates.
  """

  import Ecto.Query

  alias Mnemosyne.MaintenanceBackend
  alias Mnemosyne.NodeMetadata
  alias Mnemosyne.Pipeline.SemanticConsolidator
  alias MnemosyneEcto.Queries.MetadataQueries

  @types %{intents: "intent", semantics: "semantic"}
  @repo_audience :erlang.term_to_binary(:repo, [:deterministic])
  @row_types %{
    id: :string,
    revision: :integer,
    negative_digest: :binary,
    created_at: :utc_datetime_usec,
    data: :map,
    embedded: :boolean,
    score: :float
  }

  @doc """
  Returns the subject and at most one ranked neighbor for an `:intents` or
  `:semantics` item. Options: `:threshold`, the semantic similarity a neighbor
  must exceed (default `SemanticConsolidator.default_threshold/0`).
  """
  @spec candidates(MaintenanceBackend.item(), keyword(), map()) ::
          {:ok, MaintenanceBackend.evidence(), map()} | {:error, :stale}
  def candidates(%{operation: operation, id: id} = item, opts, state)
      when is_map_key(@types, operation) do
    case state.repo.one(subject_query(operation, id, state)) do
      nil ->
        {:error, :stale}

      row ->
        {embedded, subject} = operation |> project(row, state) |> Map.pop!(:embedded)

        candidates =
          if embedded,
            do: neighbor(operation, id, row.audience || @repo_audience, opts, state),
            else: []

        dependencies = Map.new([subject | candidates], &{&1.id, &1.revision})

        {:ok,
         %{item: %{item | dependencies: dependencies}, subject: subject, candidates: candidates},
         state}
    end
  end

  defp subject_query(operation, id, state) do
    from n in nodes(state),
      as: :node,
      left_join: m in ^MetadataQueries.source(state),
      as: :meta,
      on: m.tenant_id == n.tenant_id and m.node_id == n.id,
      left_join: r in ^"#{state.prefix}node_maintenance",
      as: :maintenance,
      on: r.tenant_id == n.tenant_id and r.repo_id == n.repo_id and r.node_id == n.id,
      where: n.tenant_id == ^state.tenant_id and n.repo_id == ^state.repo_id,
      where: n.id == ^id and n.type == ^Map.fetch!(@types, operation),
      select: ^projection(operation),
      select_merge: %{embedded: not is_nil(n.embedding)}
  end

  defp neighbor(operation, id, audience, opts, state) do
    score = state.adapter.cosine_similarity()

    from(c in nodes(state),
      as: :candidate,
      join: s in ^nodes(state),
      as: :subject,
      on: s.tenant_id == c.tenant_id and s.repo_id == c.repo_id and s.id == ^id,
      left_join: m in ^MetadataQueries.source(state),
      as: :meta,
      on: m.tenant_id == c.tenant_id and m.node_id == c.id,
      left_join: r in ^"#{state.prefix}node_maintenance",
      as: :maintenance,
      on: r.tenant_id == c.tenant_id and r.repo_id == c.repo_id and r.node_id == c.id,
      where: c.tenant_id == ^state.tenant_id and c.repo_id == ^state.repo_id,
      where: c.type == ^Map.fetch!(@types, operation) and c.id != ^id,
      where: not is_nil(c.embedding) and not is_nil(s.embedding),
      where: coalesce(m.audience, type(^@repo_audience, :binary)) == type(^audience, :binary),
      select: ^projection(operation, :candidate),
      select_merge: ^%{score: score},
      order_by: ^[desc: score],
      order_by: [asc: c.id],
      limit: 1
    )
    |> eligible(operation, id, audience, score, opts, state)
    |> state.repo.all()
    |> Enum.map(&project(operation, &1, state))
  end

  defp eligible(query, :intents, _id, _audience, _score, _opts, _state), do: query

  defp eligible(query, :semantics, id, audience, score, opts, state) do
    threshold = Keyword.get(opts, :threshold, SemanticConsolidator.default_threshold()) * 1.0

    from [candidate: c] in query,
      where: c.id in subquery(shared_tag_members(id, audience, state)),
      where: ^dynamic(^score > type(^threshold, :float))
  end

  # Members of the subject's same-audience tags. Each hop has one branch per
  # endpoint column, so the primary key and the reverse index are probed by
  # endpoint. Only the outer query decides which members are eligible.
  defp shared_tag_members(id, audience, state) do
    tags =
      from x in subquery(neighbors(id, state)),
        join: t in ^nodes(state),
        on: t.tenant_id == ^state.tenant_id and t.repo_id == ^state.repo_id and t.id == x.id,
        left_join: m in ^MetadataQueries.source(state),
        on: m.tenant_id == t.tenant_id and m.node_id == t.id,
        where: t.type == "tag",
        where: coalesce(m.audience, type(^@repo_audience, :binary)) == type(^audience, :binary),
        select: t.id

    from e in membership(state),
      where: e.node_a in subquery(tags),
      select: e.node_b,
      union_all:
        ^from(e in membership(state), where: e.node_b in subquery(tags), select: e.node_a)
  end

  defp neighbors(id, state) do
    from e in membership(state),
      where: e.node_a == ^id,
      select: %{id: e.node_b},
      union_all: ^from(e in membership(state), where: e.node_b == ^id, select: %{id: e.node_a})
  end

  defp membership(state) do
    from e in edges(state),
      where: e.tenant_id == ^state.tenant_id and e.repo_id == ^state.repo_id,
      where: e.type == "membership"
  end

  defp projection(operation, binding \\ :node) do
    node = %{
      id: dynamic([{^binding, n}], n.id),
      revision: dynamic([maintenance: r], coalesce(r.revision, 0)),
      negative_digest: dynamic([maintenance: r], r.negative_digest),
      created_at: dynamic([{^binding, n}], n.created_at),
      data: dynamic([{^binding, n}], n.data),
      audience: dynamic([meta: m], m.audience)
    }

    if operation == :semantics, do: Map.merge(node, metadata()), else: node
  end

  defp metadata do
    %{
      meta_node_id: dynamic([meta: m], m.node_id),
      access_count: dynamic([meta: m], m.access_count),
      last_accessed_at: dynamic([meta: m], m.last_accessed_at),
      meta_created_at: dynamic([meta: m], m.created_at),
      cumulative_reward: dynamic([meta: m], m.cumulative_reward),
      reward_count: dynamic([meta: m], m.reward_count)
    }
  end

  defp project(operation, row, state) do
    loaded = state.repo.load(@row_types, row)

    loaded
    |> Map.delete(:data)
    |> Map.put(:audience, decode(row.audience) || :repo)
    |> Map.merge(fields(operation, loaded.data, row))
  end

  defp fields(:intents, data, _row), do: %{description: data["description"]}

  defp fields(:semantics, data, row),
    do: %{proposition: data["proposition"], metadata: node_metadata(row)}

  defp node_metadata(%{meta_node_id: nil}), do: nil

  defp node_metadata(row) do
    %NodeMetadata{
      audience: decode(row.audience),
      access_count: row.access_count,
      last_accessed_at: row.last_accessed_at,
      created_at: row.meta_created_at,
      cumulative_reward: row.cumulative_reward,
      reward_count: row.reward_count
    }
  end

  defp decode(nil), do: nil

  # Decodes audiences written by the backend's encode_term/1; `:safe` blocks atom creation.
  # sobelow_skip ["Misc.BinToTerm"]
  defp decode(audience), do: :erlang.binary_to_term(audience, [:safe])

  defp nodes(state), do: "#{state.prefix}nodes"
  defp edges(state), do: "#{state.prefix}edges"
end
