defmodule MnemosyneEcto.TagKeys do
  @moduledoc """
  Scoped lexical keys and exact owners of tag nodes in the V3 `tag_keys` table.

  `index/2` stores the keys `Mnemosyne.Pipeline.TagKeys.entries/2` derives from
  a tag's label and aliases. They are discovery keys, so several tags may share
  one, as legacy duplicates do. Each exact key, a normalized label or alias, has
  at most one `owner` row per tenant, repo and audience, which exact tag reuse
  resolves to through `owners/3`.

  The owner of a key is elected among the tags holding it: a label beats an
  alias, then `Mnemosyne.Pipeline.TagConsolidator.survivor_rank/3` orders them
  by membership edges, creation and ID. A key is re-elected only when a tag
  holding it is indexed or reassigned, so membership changes alone do not move
  ownership.

  Audiences match exactly as in `Mnemosyne.AccessControl.View.scope/2`, with
  nil treated as `:repo`, so the audience key is never null. Every function is
  limited to the state's tenant and repo. Mutations run in
  `c:Ecto.Repo.transaction/2`, so they join the caller's transaction.
  """

  import Ecto.Query

  alias Mnemosyne.Pipeline.TagKeys, as: LexicalKeys
  alias MnemosyneEcto.Queries.MetadataQueries
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.Schema.TagKey

  @batch 500
  @exact ["label", "alias"]

  @doc """
  Replaces the lexical keys of each tag and re-elects the owners of its exact
  keys, those it held before and those it holds now.

  A tag is a map with `:id`, `:label` and optional `:aliases`, such as
  `Mnemosyne.Graph.Node.Tag`. Its audience is read from stored metadata, so
  callers store nodes and metadata first. An ID stored in no node of this scope
  rejects the call with `{:error, {:missing, ids}}` before anything is written.

  An owner is only replaced when it is still the one read during election. If
  another transaction installed an owner meanwhile, the call rolls back with
  `{:error, {:owner_conflict, keys}}` listing the keys being elected, so the
  caller can retry with fresh owners.
  """
  @spec index([map()], map()) :: {:ok, map()} | {:error, term()}
  def index(tags, state) do
    ids = tags |> Enum.map(& &1.id) |> Enum.uniq()

    transaction(state, fn ->
      with {:ok, audiences} <- audience_keys(ids, state) do
        replace_keys(ids, tags, audiences, state)
      end
    end)
  end

  defp replace_keys(ids, tags, audiences, state) do
    rows =
      for tag <- tags,
          {kind, value} <- LexicalKeys.entries(tag.label, Map.get(tag, :aliases)),
          do: row(state, audiences[tag.id], Atom.to_string(kind), value, tag.id)

    exact = for row <- rows, row.kind in @exact, do: {row.audience_key, row.value}
    held = owned(ids, state)
    each_chunk(ids, &delete_discovery(&1, state))
    insert(rows, state)
    elect(held ++ exact, state)
  end

  @doc """
  Removes every key of the given tags and re-elects the owners of the exact keys
  they owned, before the tags themselves are merged away or deleted.

  IDs without keys in this scope are ignored, so a replay after the tags are
  gone does nothing. Conflicts return `{:error, {:owner_conflict, keys}}` as in
  `index/2`.
  """
  @spec reassign([String.t()], map()) :: {:ok, map()} | {:error, term()}
  def reassign(ids, state) do
    transaction(state, fn ->
      held = owned(ids, state)
      each_chunk(ids, &delete_all(scoped(state, &1), state))
      elect(held, state)
    end)
  end

  @doc """
  Returns the owner ID of each label that has one in `audience`, keyed by the
  normalized label.

  Labels are normalized with `Mnemosyne.Pipeline.TagKeys.normalize/1` and only
  the owner rows are read, never node data, embeddings or adjacency.
  """
  @spec owners([String.t()], term(), map()) :: {:ok, %{String.t() => String.t()}, map()}
  def owners(labels, audience, state) do
    audience_key = audience_key(audience)

    owners =
      labels
      |> Enum.map(&LexicalKeys.normalize/1)
      |> Enum.uniq()
      |> Enum.chunk_every(@batch)
      |> Enum.flat_map(fn values ->
        from(k in scoped(state),
          where: k.kind == "owner" and k.audience_key == ^audience_key and k.value in ^values,
          select: {k.value, k.node_id}
        )
        |> state.repo.all()
      end)
      |> Map.new()

    {:ok, owners, state}
  end

  defp elect([], _state), do: :ok

  defp elect(keys, state) do
    keys = Enum.uniq(keys)
    chunks = Enum.chunk_every(keys, @batch)
    current = chunks |> Enum.flat_map(&current_owners(&1, state)) |> Map.new()
    winners = chunks |> Enum.flat_map(&winners(&1, state)) |> Map.new()

    stale = for key <- keys, owner = current[key], owner != winners[key], do: {key, owner}
    fresh = for key <- keys, winner = winners[key], winner != current[key], do: {key, winner}

    stale |> Enum.chunk_every(@batch) |> Enum.each(&delete_owners(&1, state))

    rows =
      for {{audience_key, value}, id} <- fresh, do: row(state, audience_key, "owner", value, id)

    if insert(rows, state) == length(rows) do
      :ok
    else
      {:error, {:owner_conflict, rows |> Enum.map(& &1.value) |> Enum.sort()}}
    end
  end

  defp current_owners(keys, state) do
    from(k in scoped(state),
      where: k.kind == "owner",
      where: ^matching(keys),
      select: {{k.audience_key, k.value}, k.node_id}
    )
    |> state.repo.all()
  end

  # Ranks holders per key in SQL in TagConsolidator.survivor_rank/3 order, a label
  # first, so only one winner per key is read. Node creation is NOT NULL.
  defp winners(keys, state) do
    edges = "#{state.prefix}edges"

    ranked =
      from k in scoped(state),
        join: n in ^NodeQueries.source(state),
        on: n.tenant_id == k.tenant_id and n.repo_id == k.repo_id and n.id == k.node_id,
        where: k.kind in @exact,
        where: ^matching(keys),
        select: %{
          audience_key: k.audience_key,
          value: k.value,
          node_id: k.node_id,
          rank:
            over(row_number(),
              partition_by: [k.audience_key, k.value],
              order_by: [
                asc: fragment("CASE WHEN ? = 'label' THEN 0 ELSE 1 END", k.kind),
                desc:
                  fragment(
                    "(SELECT count(*) FROM ? AS e WHERE e.tenant_id = ? AND e.repo_id = ? AND e.node_a = ? AND e.type = 'membership') + (SELECT count(*) FROM ? AS e WHERE e.tenant_id = ? AND e.repo_id = ? AND e.node_b = ? AND e.type = 'membership')",
                    identifier(^edges),
                    k.tenant_id,
                    k.repo_id,
                    k.node_id,
                    identifier(^edges),
                    k.tenant_id,
                    k.repo_id,
                    k.node_id
                  ),
                asc: n.created_at,
                asc: k.node_id
              ]
            )
        }

    from(r in subquery(ranked),
      where: r.rank == 1,
      select: {{r.audience_key, r.value}, r.node_id}
    )
    |> state.repo.all()
  end

  defp matching(keys) do
    Enum.reduce(keys, false, fn {audience_key, value}, acc ->
      dynamic([k], ^acc or (k.audience_key == ^audience_key and k.value == ^value))
    end)
  end

  defp owned(ids, state) do
    ids
    |> Enum.chunk_every(@batch)
    |> Enum.flat_map(fn chunk ->
      from(k in scoped(state, chunk),
        where: k.kind == "owner",
        select: {k.audience_key, k.value}
      )
      |> state.repo.all()
    end)
  end

  defp delete_owners(stale, state) do
    matching =
      Enum.reduce(stale, false, fn {{audience_key, value}, id}, acc ->
        dynamic(
          [k],
          ^acc or (k.audience_key == ^audience_key and k.value == ^value and k.node_id == ^id)
        )
      end)

    delete_all(from(k in scoped(state), where: k.kind == "owner", where: ^matching), state)
  end

  defp audience_keys(ids, state) do
    found =
      ids
      |> Enum.chunk_every(@batch)
      |> Enum.flat_map(fn chunk ->
        from(n in NodeQueries.scoped(state),
          left_join: m in ^MetadataQueries.source(state),
          on: m.tenant_id == n.tenant_id and m.node_id == n.id,
          where: n.id in ^chunk,
          select: {n.id, m.audience}
        )
        |> state.repo.all()
      end)
      |> Map.new(fn {id, audience} -> {id, audience_key(decode(audience))} end)

    case Enum.reject(ids, &is_map_key(found, &1)) do
      [] -> {:ok, found}
      missing -> {:error, {:missing, Enum.sort(missing)}}
    end
  end

  # Re-encoding the decoded term keeps keys equal across encoder versions.
  defp audience_key(audience), do: :erlang.term_to_binary(audience || :repo, [:deterministic])

  defp decode(nil), do: nil

  # Decodes audiences written by the backend's encode_term/1; `:safe` blocks atom creation.
  # sobelow_skip ["Misc.BinToTerm"]
  defp decode(audience), do: :erlang.binary_to_term(audience, [:safe])

  defp row(state, audience_key, kind, value, node_id) do
    %{
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      audience_key: audience_key,
      kind: kind,
      value: value,
      node_id: node_id
    }
  end

  defp insert(rows, state) do
    rows
    |> Enum.chunk_every(@batch)
    |> Enum.reduce(0, fn chunk, inserted ->
      {count, _} = state.repo.insert_all(source(state), chunk, on_conflict: :nothing)
      inserted + count
    end)
  end

  defp delete_discovery(ids, state),
    do: delete_all(from(k in scoped(state, ids), where: k.kind != "owner"), state)

  defp each_chunk(ids, fun), do: ids |> Enum.chunk_every(@batch) |> Enum.each(fun)

  defp delete_all(query, state), do: state.repo.delete_all(query)

  defp transaction(state, fun) do
    result =
      state.repo.transaction(fn ->
        with {:error, reason} <- fun.(), do: state.repo.rollback(reason)
      end)

    with {:ok, _result} <- result, do: {:ok, state}
  end

  defp scoped(state, ids) do
    from k in scoped(state), where: k.node_id in ^ids
  end

  defp scoped(state) do
    from k in source(state),
      where: k.tenant_id == ^state.tenant_id and k.repo_id == ^state.repo_id
  end

  defp source(state), do: {"#{state.prefix}tag_keys", TagKey}
end
