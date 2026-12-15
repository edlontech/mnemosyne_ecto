defmodule MnemosyneEcto.Maintenance.Invalidation do
  @moduledoc """
  Expands changed roots inside the graph write transaction. Call before removing
  keys or edges and again once replacements are visible. Only roots cross the
  database boundary; each operation advances its affected subjects in SQL.
  """
  import Ecto.Query
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.Queries.NodeQueries

  @doc "Queues maintenance for affected tags and semantic nodes, and only the intents that changed."
  @spec changed([String.t()], map()) :: {:ok, map()} | {:error, term()}
  def changed([], state), do: {:ok, state}

  def changed(ids, state) do
    roots = from n in NodeQueries.scoped(state), where: n.id in ^ids, select: n.id
    linked = members(roots, state)

    tags =
      from n in NodeQueries.scoped(state),
        where: n.type == "tag",
        where: n.id in ^ids or n.id in subquery(linked),
        select: n.id

    lexical = lexical_neighbors(tags, state)
    peers = members(tags, state)

    facts =
      from n in NodeQueries.scoped(state),
        where: n.type == "semantic",
        where: n.id in ^ids or n.id in subquery(peers),
        select: n.id

    affected =
      from n in NodeQueries.scoped(state),
        where: n.type == "tag",
        where: n.id in subquery(tags) or n.id in subquery(lexical),
        select: n.id

    with {:ok, _} <- Work.touch(:tags, affected, state),
         {:ok, _} <- Work.touch(:semantics, facts, state),
         do: Work.touch(:intents, intents(ids, state), state)
  end

  defp members(subjects, state) do
    edges =
      from e in "#{state.prefix}edges",
        where:
          e.tenant_id == ^state.tenant_id and e.repo_id == ^state.repo_id and
            e.type == "membership"

    reverse = from e in edges, where: e.node_b in subquery(subjects), select: e.node_a
    from e in edges, where: e.node_a in subquery(subjects), select: e.node_b, union_all: ^reverse
  end

  # A changed tag may be either the short or the long side of a pair.
  defp lexical_neighbors(tags, state) do
    source = "#{state.prefix}tag_keys"

    from k in source,
      join: other in ^source,
      on:
        other.tenant_id == k.tenant_id and other.repo_id == k.repo_id and
          other.audience_key == k.audience_key and other.value == k.value,
      where: ^matching_keys(),
      where:
        k.tenant_id == ^state.tenant_id and k.repo_id == ^state.repo_id and
          k.node_id in subquery(tags),
      select: other.node_id
  end

  defp matching_keys do
    dynamic(
      [k, other],
      (k.kind == "token" and other.kind == "token") or
        (k.kind == "initials" and other.kind == "singular") or
        (k.kind == "singular" and other.kind == "initials")
    )
  end

  # A changed intent finds its nearest pair from its own side, so its peers stay asleep.
  defp intents(ids, state) do
    from n in NodeQueries.scoped(state), where: n.type == "intent" and n.id in ^ids, select: n.id
  end
end
