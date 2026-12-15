defmodule MnemosyneEcto.Maintenance.TagCandidates do
  @moduledoc """
  Bounded lexical evidence for tag maintenance items, read from V3 tag keys
  and edges.

  A neighbor is another tag of the subject's tenant, repo and audience (`nil`
  counts as `:repo`) that `Mnemosyne.Pipeline.TagKeys` relates to the subject:
  an equal singular key, or a strict token subset or initialism in either
  direction. Audiences must match in both the indexed `tag_keys` and the stored
  metadata, compared as bytes like the metadata audience guard.

  The database narrows tags to those holding the subject's singular key,
  initials, all of its tokens or none but its tokens, then ranks them: equal
  keys first by `Mnemosyne.Pipeline.TagConsolidator.survivor_rank/3`, the
  others by membership count then ID. Token multiplicities are checked before limiting to five neighbors. A membership counts only when
  the member shares the tag's audience.

  Projections carry the fields `Mnemosyne.Maintenance.Policy` reads, including
  up to three same-audience semantic member propositions per tag in ID order.
  The item's dependencies are the revisions of the subject, its neighbors and
  those facts. Embeddings and adjacency are never decoded. A subject that is no
  longer a tag in scope is `{:error, :stale}`.
  """

  import Ecto.Query

  alias Mnemosyne.MaintenanceBackend
  alias Mnemosyne.Pipeline.TagKeys, as: LexicalKeys
  alias MnemosyneEcto.Queries.MetadataQueries
  alias MnemosyneEcto.Schema.TagKey

  @limit 5
  @facts 3
  @repo_audience :erlang.term_to_binary(:repo, [:deterministic])
  @row_types %{
    id: :string,
    revision: :integer,
    negative_digest: :binary,
    created_at: :utc_datetime_usec,
    data: :map,
    membership_count: :integer
  }

  @doc """
  Returns the subject and at most five ranked lexical neighbors for a `:tags`
  item. Takes no options.
  """
  @spec candidates(MaintenanceBackend.item(), keyword(), map()) ::
          {:ok, MaintenanceBackend.evidence(), map()} | {:error, :stale}
  def candidates(%{operation: :tags, id: id} = item, _opts, state) do
    case project([id], state) do
      [] ->
        {:error, :stale}

      [{subject, audience}] ->
        tokens = subject.label |> LexicalKeys.singular() |> String.split()
        ids = if tokens == [], do: [], else: neighbors(id, tokens, audience, state)
        ranked = Map.new(project(ids, state), fn {tag, _audience} -> {tag.id, tag} end)
        candidates = for id <- ids, tag = ranked[id], tag.audience == subject.audience, do: tag
        facts = facts([id | ids], audience, state)

        [subject | candidates] = Enum.map([subject | candidates], &with_facts(&1, facts))

        dependencies =
          Map.new([subject | candidates] ++ Enum.concat(Map.values(facts)), &{&1.id, &1.revision})

        {:ok,
         %{item: %{item | dependencies: dependencies}, subject: subject, candidates: candidates},
         state}
    end
  end

  defp with_facts(tag, facts),
    do: Map.put(tag, :facts, for(fact <- Map.get(facts, tag.id, []), do: fact.proposition))

  defp neighbors(id, tokens, audience, state) do
    id |> ranking(tokens, audience, state) |> limit(^@limit) |> state.repo.all()
  end

  defp ranking(id, tokens, audience, state) do
    audience_key = audience_key(audience)

    from m in subquery(matches(tokens, audience_key, state)),
      join: n in ^nodes(state),
      as: :tag,
      on: n.tenant_id == ^state.tenant_id and n.repo_id == ^state.repo_id and n.id == m.id,
      left_join: meta in ^MetadataQueries.source(state),
      as: :meta,
      on: meta.tenant_id == n.tenant_id and meta.node_id == n.id,
      join: k in ^{"#{state.prefix}tag_keys", TagKey},
      as: :singular,
      on:
        k.tenant_id == n.tenant_id and k.repo_id == n.repo_id and k.node_id == n.id and
          k.audience_key == ^audience_key and k.kind == "singular",
      where: n.type == "tag" and n.id != ^id,
      where: ^same_audience(:meta, audience),
      where: ^related(tokens, state.adapter),
      order_by:
        ^[
          desc: dynamic([m], m.exact),
          desc: membership_count(state),
          asc:
            dynamic([m, tag: n], fragment("CASE WHEN ? = 1 THEN ? END", m.exact, n.created_at)),
          asc: dynamic([tag: n], n.id)
        ],
      select: n.id
  end

  # Tags holding the subject's singular key or its initials as a one-word key,
  # the subject's one word as their initials, or any of its tokens.
  defp matches(tokens, audience_key, state) do
    key = Enum.join(tokens, " ")

    singular_keys =
      case tokens do
        [_, _ | _] -> [key, Enum.map_join(tokens, &String.first/1)]
        _ -> [key]
      end

    initials = if match?([_], tokens), do: tokens, else: []

    from k in tag_keys(state),
      where: k.audience_key == ^audience_key,
      where:
        (k.kind == "singular" and k.value in ^singular_keys) or
          (k.kind == "initials" and k.value in ^initials) or
          (k.kind == "token" and k.value in ^Enum.uniq(tokens)),
      group_by: k.node_id,
      select: %{
        id: k.node_id,
        exact:
          max(
            fragment(
              "CASE WHEN ? = 'singular' AND ? = ? THEN 1 ELSE 0 END",
              k.kind,
              k.value,
              ^key
            )
          ),
        keyed: max(fragment("CASE WHEN ? = 'token' THEN 0 ELSE 1 END", k.kind))
      }
  end

  # The token index contains distinct words. Subtract the actual multiplicities
  # from the singular keys. Strict inclusion means all nonzero deltas have one sign.
  defp related(tokens, MnemosyneEcto.Adapter.Postgres) do
    key = Enum.join(tokens, " ")

    dynamic(
      [m, singular: k],
      m.keyed == 1 or
        fragment(
          """
          (SELECT (min(d) >= 0 AND max(d) > 0) OR (max(d) <= 0 AND min(d) < 0)
           FROM (SELECT word, sum(delta) d FROM (
             SELECT word, 1 delta FROM unnest(string_to_array(?, ' ')) words(word)
             UNION ALL SELECT word, -1 FROM unnest(string_to_array(?, ' ')) words(word)
           ) words GROUP BY word) counts)
          """,
          k.value,
          ^key
        )
    )
  end

  defp related(tokens, MnemosyneEcto.Adapter.SQLite) do
    key = JSON.encode!(tokens)

    dynamic(
      [m, singular: k],
      m.keyed == 1 or
        fragment(
          """
          (SELECT (min(d) >= 0 AND max(d) > 0) OR (max(d) <= 0 AND min(d) < 0)
           FROM (SELECT word, sum(delta) d FROM (
             SELECT value word, 1 delta FROM json_each('[' || replace(json_quote(?), ' ', '","') || ']')
             UNION ALL SELECT value, -1 FROM json_each(?)
           ) words GROUP BY word) counts)
          """,
          k.value,
          ^key
        )
    )
  end

  # Members sharing the tag's audience, one scalar subquery per endpoint column
  # so each probes its endpoint index, as `MnemosyneEcto.TagKeys` ranks owners.
  defp membership_count(state) do
    edges = edges(state)
    meta = "#{state.prefix}node_metadata"
    repo = @repo_audience

    dynamic(
      [tag: n, meta: t],
      fragment(
        "(SELECT count(*) FROM ? AS e LEFT JOIN ? AS m ON m.tenant_id = e.tenant_id AND m.node_id = e.node_b WHERE e.tenant_id = ? AND e.repo_id = ? AND e.node_a = ? AND e.type = 'membership' AND COALESCE(m.audience, ?) = ?) + (SELECT count(*) FROM ? AS e LEFT JOIN ? AS m ON m.tenant_id = e.tenant_id AND m.node_id = e.node_a WHERE e.tenant_id = ? AND e.repo_id = ? AND e.node_b = ? AND e.type = 'membership' AND COALESCE(m.audience, ?) = ?)",
        identifier(^edges),
        identifier(^meta),
        n.tenant_id,
        n.repo_id,
        n.id,
        type(^repo, :binary),
        coalesce(t.audience, type(^repo, :binary)),
        identifier(^edges),
        identifier(^meta),
        n.tenant_id,
        n.repo_id,
        n.id,
        type(^repo, :binary),
        coalesce(t.audience, type(^repo, :binary))
      )
    )
  end

  defp project([], _state), do: []

  defp project(ids, state) do
    from(n in nodes(state),
      as: :tag,
      left_join: m in ^MetadataQueries.source(state),
      as: :meta,
      on: m.tenant_id == n.tenant_id and m.node_id == n.id,
      where: n.tenant_id == ^state.tenant_id and n.repo_id == ^state.repo_id,
      left_join: r in ^"#{state.prefix}node_maintenance",
      on: r.tenant_id == n.tenant_id and r.repo_id == n.repo_id and r.node_id == n.id,
      where: n.id in ^ids and n.type == "tag",
      select: %{
        id: n.id,
        revision: coalesce(r.revision, 0),
        negative_digest: r.negative_digest,
        created_at: n.created_at,
        data: n.data,
        audience: m.audience
      },
      select_merge: ^%{membership_count: membership_count(state)}
    )
    |> state.repo.all()
    |> Enum.map(fn row ->
      loaded = state.repo.load(@row_types, row)

      tag = %{
        id: loaded.id,
        revision: loaded.revision,
        negative_digest: loaded.negative_digest,
        created_at: loaded.created_at,
        audience: decode(row.audience) || :repo,
        label: loaded.data["label"],
        aliases: loaded.data["aliases"] || [],
        membership_count: loaded.membership_count
      }

      {tag, row.audience}
    end)
  end

  # Up to three same-audience semantic members per tag, in ID order, each hop
  # probing one endpoint column.
  defp facts(ids, audience, state) do
    members =
      from e in membership(state),
        where: e.node_a in ^ids,
        select: %{tag: e.node_a, id: e.node_b},
        union_all:
          ^from(e in membership(state),
            where: e.node_b in ^ids,
            select: %{tag: e.node_b, id: e.node_a}
          )

    ranked =
      from x in subquery(members),
        join: n in ^nodes(state),
        on: n.tenant_id == ^state.tenant_id and n.repo_id == ^state.repo_id and n.id == x.id,
        left_join: m in ^MetadataQueries.source(state),
        as: :meta,
        on: m.tenant_id == n.tenant_id and m.node_id == n.id,
        left_join: r in ^"#{state.prefix}node_maintenance",
        on: r.tenant_id == n.tenant_id and r.repo_id == n.repo_id and r.node_id == n.id,
        where: n.type == "semantic",
        where: ^same_audience(:meta, audience),
        select: %{
          tag: x.tag,
          id: n.id,
          revision: coalesce(r.revision, 0),
          data: n.data,
          rank: over(row_number(), partition_by: x.tag, order_by: n.id)
        }

    from(r in subquery(ranked),
      where: r.rank <= ^@facts,
      order_by: [asc: r.tag, asc: r.rank],
      select: %{tag: r.tag, id: r.id, revision: r.revision, data: r.data}
    )
    |> state.repo.all()
    |> Enum.group_by(& &1.tag, fn row ->
      loaded = state.repo.load(%{revision: :integer, data: :map}, row)
      %{id: row.id, revision: loaded.revision, proposition: loaded.data["proposition"]}
    end)
  end

  defp same_audience(binding, audience) do
    audience = audience || @repo_audience

    dynamic(
      [{^binding, m}],
      coalesce(m.audience, type(^@repo_audience, :binary)) == type(^audience, :binary)
    )
  end

  defp membership(state) do
    from e in edges(state),
      where: e.tenant_id == ^state.tenant_id and e.repo_id == ^state.repo_id,
      where: e.type == "membership"
  end

  # Matches the keys `MnemosyneEcto.TagKeys` writes, which re-encode the decoded audience.
  defp audience_key(audience),
    do: :erlang.term_to_binary(decode(audience) || :repo, [:deterministic])

  defp decode(nil), do: nil

  # Decodes audiences written by the backend's encode_term/1; `:safe` blocks atom creation.
  # sobelow_skip ["Misc.BinToTerm"]
  defp decode(audience), do: :erlang.binary_to_term(audience, [:safe])

  defp tag_keys(state) do
    from k in {"#{state.prefix}tag_keys", TagKey},
      where: k.tenant_id == ^state.tenant_id and k.repo_id == ^state.repo_id
  end

  defp nodes(state), do: "#{state.prefix}nodes"
  defp edges(state), do: "#{state.prefix}edges"
end
