defmodule MnemosyneEcto.Edges do
  @moduledoc """
  Scoped typed adjacency stored in the V3 `edges` table.

  Each undirected typed pair is one row whose endpoints are kept in byte order.
  Every function is limited to the state's tenant and repo. Mutations run in
  `c:Ecto.Repo.transaction/2`, so they join the caller's transaction when one is
  open and stay atomic on their own otherwise. Endpoints are node rows, so
  callers persist nodes before writing their edges.

  Both endpoints of an edge must share an audience, compared exactly as
  `Mnemosyne.AccessControl.View.scope/2` does with nil treated as `:repo`. A
  stored audience is immutable, so it wins over changeset metadata, which only
  labels nodes whose stored audience is still nil.
  """

  import Ecto.Query

  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Edge
  alias Mnemosyne.Graph.Node, as: NodeProtocol
  alias MnemosyneEcto.Adapter
  alias MnemosyneEcto.Queries.MetadataQueries
  alias MnemosyneEcto.Queries.NodeQueries

  @batch 500
  @types Map.new(Edge.types(), &{Atom.to_string(&1), &1})

  @doc """
  Writes the adjacency carried by `changeset`.

  The `links` map of every addition replaces all edges touching that node,
  while `changeset.links` only add edges. Duplicates collapse to one row.
  Self-links and links to IDs stored in no scope are dropped, as
  `Mnemosyne.Graph.link/4` ignores missing endpoints. An ID stored under another
  tenant or repo rejects the whole changeset with `{:error, {:cross_scope, ids}}`,
  and a pair whose endpoints differ in audience rejects it with
  `{:error, {:audience_mismatch, ids}}`, both before anything is written.
  """
  @spec apply_changeset(Changeset.t(), map()) :: {:ok, map()} | {:error, term()}
  def apply_changeset(%Changeset{additions: additions, links: links, metadata: metadata}, state) do
    replaced = Enum.map(additions, &NodeProtocol.id/1)

    pairs =
      additions
      |> Enum.flat_map(&snapshot_links/1)
      |> Enum.concat(links)
      |> Enum.reject(fn {a, b, _type} -> a == b end)
      |> Enum.map(&canonical/1)
      |> Enum.uniq()

    endpoints = Enum.uniq(replaced ++ Enum.flat_map(pairs, fn {a, b, _type} -> [a, b] end))

    with {:ok, stored} <- scoped_audiences(endpoints, state),
         pairs =
           for({a, b, _} = pair <- pairs, is_map_key(stored, a), is_map_key(stored, b), do: pair),
         :ok <- same_audience(pairs, audiences(stored, metadata)) do
      rows =
        for {a, b, type} <- pairs do
          %{
            tenant_id: state.tenant_id,
            repo_id: state.repo_id,
            node_a: a,
            node_b: b,
            type: Atom.to_string(type)
          }
        end

      transaction(state, fn ->
        replaced |> Enum.chunk_every(@batch) |> Enum.each(&delete_incident(&1, state))

        rows
        |> Enum.chunk_every(@batch)
        |> Enum.each(&state.repo.insert_all(source(state), &1, on_conflict: :nothing))
      end)
    end
  end

  @doc """
  Replaces the `links` of each node with its stored adjacency.

  Only edges touching the requested IDs are read, in bounded batches. Every
  node gets all four edge types, with empty sets where it has no edges.
  """
  @spec hydrate([struct()], map()) :: {:ok, [struct()], map()} | {:error, term()}
  def hydrate(nodes, state) do
    ids = nodes |> Enum.map(&NodeProtocol.id/1) |> Enum.uniq()
    requested = MapSet.new(ids)

    adjacency =
      ids
      |> Enum.chunk_every(@batch)
      |> Enum.flat_map(fn chunk ->
        from(e in scoped(state),
          where: e.node_a in ^chunk or e.node_b in ^chunk,
          select: {e.node_a, e.node_b, e.type}
        )
        |> state.repo.all()
      end)
      |> Enum.reduce(%{}, fn {a, b, type}, acc ->
        type = Map.fetch!(@types, type)

        acc
        |> put_neighbor(a, b, type, requested)
        |> put_neighbor(b, a, type, requested)
      end)

    hydrated =
      Enum.map(nodes, fn node ->
        %{node | links: Map.get(adjacency, NodeProtocol.id(node), Edge.empty_links())}
      end)

    {:ok, hydrated, state}
  end

  @doc """
  Moves every edge of `loser` onto `survivor` inside the database.

  One insert-from-select recanonicalizes the endpoints, skips pairs the survivor
  already has and drops the direct link between the two, then the loser's own
  rows are deleted. Both IDs must be distinct nodes of this scope with the same
  audience.
  """
  @spec transfer(String.t(), String.t(), map()) :: {:ok, map()} | {:error, term()}
  def transfer(id, id, _state), do: {:error, {:self_transfer, id}}

  def transfer(loser, survivor, state) do
    with {:ok, stored} <- scoped_audiences([loser, survivor], state),
         [] <- Enum.reject([loser, survivor], &is_map_key(stored, &1)),
         :ok <- same_audience([{loser, survivor, nil}], audiences(stored, %{})) do
      transaction(state, fn ->
        state.repo.insert_all(source(state), transfer_query(loser, survivor, state),
          on_conflict: :nothing
        )

        delete_incident([loser], state)
      end)
    else
      {:error, _reason} = error -> error
      missing -> {:error, {:missing, missing}}
    end
  end

  defp transfer_query(loser, survivor, state) do
    collation = byte_order(state.adapter)

    adjacency =
      from e in scoped(state),
        where: e.node_a == ^loser or e.node_b == ^loser,
        select: %{
          tenant_id: e.tenant_id,
          repo_id: e.repo_id,
          type: e.type,
          other:
            fragment("CASE WHEN ? = ? THEN ? ELSE ? END", e.node_a, ^loser, e.node_b, e.node_a)
        }

    from o in subquery(adjacency),
      where: o.other != ^survivor,
      select: %{
        tenant_id: o.tenant_id,
        repo_id: o.repo_id,
        type: o.type,
        node_a:
          fragment(
            "CASE WHEN ? < ? COLLATE ? THEN ? ELSE ? END",
            o.other,
            ^survivor,
            identifier(^collation),
            o.other,
            ^survivor
          ),
        node_b:
          fragment(
            "CASE WHEN ? < ? COLLATE ? THEN ? ELSE ? END",
            o.other,
            ^survivor,
            identifier(^collation),
            ^survivor,
            o.other
          )
      }
  end

  defp scoped_audiences(ids, state) do
    {stored, foreign} =
      ids
      |> Enum.chunk_every(@batch)
      |> Enum.flat_map(fn chunk ->
        from(n in NodeQueries.source(state),
          left_join: m in ^MetadataQueries.source(state),
          on: m.tenant_id == n.tenant_id and m.node_id == n.id,
          where: n.id in ^chunk,
          select:
            {n.id, n.tenant_id == ^state.tenant_id and n.repo_id == ^state.repo_id, m.audience}
        )
        |> state.repo.all()
      end)
      |> Enum.split_with(&elem(&1, 1))

    case foreign do
      [] -> {:ok, Map.new(stored, fn {id, _scoped, audience} -> {id, decode(audience)} end)}
      _ -> {:error, {:cross_scope, foreign |> Enum.map(&elem(&1, 0)) |> Enum.sort()}}
    end
  end

  defp audiences(stored, metadata) do
    Map.new(stored, fn {id, audience} ->
      {id, audience || metadata |> Map.get(id, %{}) |> Map.get(:audience) || :repo}
    end)
  end

  defp same_audience(pairs, audiences) do
    mismatched =
      for {a, b, _type} <- pairs, audiences[a] != audiences[b], id <- [a, b], uniq: true, do: id

    case mismatched do
      [] -> :ok
      ids -> {:error, {:audience_mismatch, Enum.sort(ids)}}
    end
  end

  defp decode(nil), do: nil

  # Decodes audiences written by the backend's encode_term/1; `:safe` blocks atom creation.
  # sobelow_skip ["Misc.BinToTerm"]
  defp decode(audience), do: :erlang.binary_to_term(audience, [:safe])

  defp snapshot_links(node) do
    id = NodeProtocol.id(node)
    for {type, others} <- NodeProtocol.links(node), other <- others, do: {id, other, type}
  end

  defp canonical({a, b, type}) when a < b, do: {a, b, type}
  defp canonical({a, b, type}), do: {b, a, type}

  defp put_neighbor(adjacency, id, neighbor, type, requested) do
    if MapSet.member?(requested, id) do
      adjacency
      |> Map.put_new_lazy(id, &Edge.empty_links/0)
      |> update_in([id, type], &MapSet.put(&1, neighbor))
    else
      adjacency
    end
  end

  defp delete_incident(ids, state) do
    from(e in scoped(state), where: e.node_a in ^ids or e.node_b in ^ids)
    |> state.repo.delete_all()
  end

  defp transaction(state, fun) do
    with {:ok, _result} <- state.repo.transaction(fun), do: {:ok, state}
  end

  defp scoped(state) do
    from e in source(state),
      where: e.tenant_id == ^state.tenant_id and e.repo_id == ^state.repo_id
  end

  defp source(state), do: "#{state.prefix}edges"

  # The V3 canonical-endpoint check compares bytes; PostgreSQL needs the C collation for that.
  defp byte_order(Adapter.Postgres), do: "C"
  defp byte_order(Adapter.SQLite), do: "BINARY"
end
