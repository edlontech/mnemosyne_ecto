defmodule MnemosyneEcto.DecayIndex do
  @moduledoc false

  import Ecto.Query

  alias Mnemosyne.DecayPolicy
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Edges
  alias MnemosyneEcto.Queries.MetadataQueries
  alias MnemosyneEcto.Queries.NodeQueries

  @batch 500

  @doc "Refresh deadlines from committed scoring fields inside the graph write."
  @spec refresh([String.t()], map()) :: :ok
  def refresh(ids, state) do
    policy = DecayPolicy.default()
    key = fingerprint(policy)

    ids
    |> Enum.chunk_every(@batch)
    |> Enum.each(fn chunk ->
      rows =
        for {id, type, meta} <- scores(chunk, state), do: row(state, id, type, meta, policy, key)

      save(rows, state)
    end)
  end

  @doc "Revalidates one bounded page under the same graph lock as access and reward writes."
  @spec prune(map(), map(), function()) :: {:ok, map()}
  def prune(request, state, remove) do
    policies =
      Map.new(request.policies, fn {type, policy} ->
        {Atom.to_string(type), {policy, fingerprint(policy)}}
      end)

    now = DateTime.to_unix(request.now, :microsecond)
    limit = min(@batch, request.batch_size)
    keys = candidates(policies, state, now, limit + 1, request.position)
    {page, rest} = Enum.split(keys, limit)
    ids = Enum.map(page, &elem(&1, 3))

    {expired, renewed} =
      Enum.reduce(scores(ids, state), {[], []}, fn {id, type, meta}, {expired, renewed} ->
        {policy, key} = Map.fetch!(policies, type)

        if DecayPolicy.expired?(meta, policy, request.now) do
          {[id | expired], renewed}
        else
          {expired, [row(state, id, type, meta, policy, key) | renewed]}
        end
      end)

    save(renewed, state)
    neighbors = routing_neighbors(expired, state)
    remove.(expired, state)
    orphan_ids = neighbors |> Enum.chunk_every(@batch) |> Enum.flat_map(&orphans(&1, state))
    orphan_ids |> Enum.chunk_every(@batch) |> Enum.each(&remove.(&1, state))
    deleted = expired ++ orphan_ids

    {:ok,
     %{
       checked: length(page),
       deleted: length(deleted),
       deleted_ids: deleted,
       more?: rest != [],
       next_key: if(rest != [], do: List.last(page))
     }}
  end

  # Separate index ranges, not `policy != key`, so even idle runs avoid a
  # walk over every row with the current policy. Old policies and V3 seeds
  # converge in bounded batches under the requested configuration.
  defp candidates(policies, state, now, limit, position) do
    {start_type, _, _, _} = position || {"", "", 0, ""}

    queries =
      for {type, {_, key}} <- Enum.sort(policies), type >= start_type do
        scope =
          from d in source(state),
            where:
              d.tenant_id == ^state.tenant_id and d.repo_id == ^state.repo_id and d.type == ^type,
            order_by: [d.policy, d.decay_at, d.node_id],
            select: {d.type, d.policy, d.decay_at, d.node_id}

        scope = seek(scope, type, position)

        [
          from(d in scope, where: d.policy < ^key),
          from(d in scope, where: d.policy == ^key and d.decay_at <= ^now),
          from(d in scope, where: d.policy > ^key)
        ]
      end

    queries
    |> List.flatten()
    |> Enum.reduce_while([], fn query, acc ->
      left = limit - length(acc)
      rows = state.repo.all(limit(query, ^left))
      if length(rows) == left, do: {:halt, acc ++ rows}, else: {:cont, acc ++ rows}
    end)
  end

  defp seek(query, type, {type, policy, deadline, id}) do
    from d in query,
      where:
        fragment(
          "(?, ?, ?) > (?, ?, ?)",
          d.policy,
          d.decay_at,
          d.node_id,
          ^policy,
          ^deadline,
          ^id
        )
  end

  defp seek(query, _, _), do: query

  defp scores([], _), do: []

  defp scores(ids, state) do
    from(n in NodeQueries.scoped(state),
      left_join: m in ^MetadataQueries.source(state),
      on: m.tenant_id == n.tenant_id and m.node_id == n.id,
      where: n.id in ^ids,
      select:
        {n.id, n.type, m.node_id,
         map(m, [:created_at, :last_accessed_at, :access_count, :reward_count, :cumulative_reward])}
    )
    |> state.repo.all()
    |> Enum.map(fn {id, type, metadata_id, fields} ->
      {id, type, metadata_id && struct!(NodeMetadata, fields)}
    end)
  end

  defp row(state, id, type, meta, policy, key) do
    %{
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      node_id: id,
      type: type,
      policy: key,
      decay_at: DecayPolicy.deadline(meta, policy)
    }
  end

  defp save([], _), do: :ok

  defp save(rows, state) do
    state.repo.insert_all(source(state), rows,
      conflict_target: [:tenant_id, :repo_id, :node_id],
      on_conflict: {:replace, [:type, :policy, :decay_at]}
    )
  end

  defp fingerprint(policy) do
    :crypto.hash(:sha256, :erlang.term_to_binary(policy, [:deterministic])) |> Base.encode16()
  end

  defp source(state), do: "#{state.prefix}decay"

  defp routing_neighbors([], _), do: []

  defp routing_neighbors(ids, state) do
    from(e in subquery(Edges.neighbors(ids, state)),
      join: n in ^NodeQueries.scoped(state),
      on: n.id == e.other,
      where: n.type in ["tag", "intent"] and n.id not in ^ids,
      distinct: true,
      select: n.id
    )
    |> state.repo.all()
  end

  defp orphans(ids, state) do
    edges =
      from e in "#{state.prefix}edges",
        where: e.tenant_id == ^state.tenant_id and e.repo_id == ^state.repo_id

    from(n in NodeQueries.scoped(state),
      as: :node,
      where: n.id in ^ids,
      where: not exists(from e in edges, where: e.node_a == parent_as(:node).id, select: 1),
      where: not exists(from e in edges, where: e.node_b == parent_as(:node).id, select: 1),
      select: n.id
    )
    |> state.repo.all()
  end
end
