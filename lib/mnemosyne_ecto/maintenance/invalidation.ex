defmodule MnemosyneEcto.Maintenance.Invalidation do
  @moduledoc """
  Expands changed roots inside the graph write transaction. Call before removing
  keys or edges and again once replacements are visible. Only roots cross the
  database boundary; each operation advances its affected subjects in SQL.
  """
  import Ecto.Query
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.Queries.NodeQueries

  @public :erlang.term_to_binary(:repo, [:deterministic])

  @spec changed([String.t()], map()) :: {:ok, map()} | {:error, term()}
  def changed([], s), do: {:ok, s}

  def changed(ids, s) do
    roots = from n in NodeQueries.scoped(s), where: n.id in ^ids, select: n.id
    linked = members(roots, s)

    tags =
      from n in NodeQueries.scoped(s),
        where: n.type == "tag",
        where: n.id in ^ids or n.id in subquery(linked),
        select: n.id

    lexical = lexical_neighbors(tags, s)
    peers = members(tags, s)

    facts =
      from n in NodeQueries.scoped(s),
        where: n.type == "semantic",
        where: n.id in ^ids or n.id in subquery(peers),
        select: n.id

    affected =
      from n in NodeQueries.scoped(s),
        where: n.type == "tag",
        where: n.id in subquery(tags) or n.id in subquery(lexical),
        select: n.id

    with {:ok, _} <- Work.touch(:tags, affected, s),
         {:ok, _} <- Work.touch(:semantics, facts, s),
         do: Work.touch(:intents, intents(ids, s), s)
  end

  defp members(subjects, s) do
    edges =
      from e in "#{s.prefix}edges",
        where: e.tenant_id == ^s.tenant_id and e.repo_id == ^s.repo_id and e.type == "membership"

    reverse = from e in edges, where: e.node_b in subquery(subjects), select: e.node_a
    from e in edges, where: e.node_a in subquery(subjects), select: e.node_b, union_all: ^reverse
  end

  # A changed tag may be either the short or the long side of a pair.
  defp lexical_neighbors(tags, s) do
    source = "#{s.prefix}tag_keys"

    from k in source,
      join: other in ^source,
      on:
        other.tenant_id == k.tenant_id and other.repo_id == k.repo_id and
          other.audience_key == k.audience_key and other.value == k.value,
      where: ^matching_keys(),
      where:
        k.tenant_id == ^s.tenant_id and k.repo_id == ^s.repo_id and k.node_id in subquery(tags),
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

  defp intents(ids, s) do
    query =
      from n in NodeQueries.scoped(s),
        left_join: m in ^"#{s.prefix}node_metadata",
        on: m.tenant_id == n.tenant_id and m.node_id == n.id,
        where: n.type == "intent"

    audiences =
      from [n, m] in query,
        where: n.id in ^ids,
        select: coalesce(m.audience, type(^@public, :binary))

    from [n, m] in query,
      where: coalesce(m.audience, type(^@public, :binary)) in subquery(audiences),
      select: n.id
  end
end
