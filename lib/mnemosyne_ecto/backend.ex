defmodule MnemosyneEcto.Backend do
  @moduledoc """
  Database-agnostic Ecto implementation of `Mnemosyne.GraphBackend`.

  Persists knowledge graph nodes in a single polymorphic `nodes` table with JSON
  `data` and vector embeddings. Typed edges, metadata and durable ingestion
  receipts are stored in separate tables. `Mnemosyne.Maintenance` runs in the
  caller, outside the store, and releases connections before model calls.

  `get_ingestion/2` returns the scoped durable record or `nil` without changing
  backend state. `delete_ingestion/2` removes only the scoped source record, leaving
  graph deletion to the caller. `commit_ingestion/3` atomically arbitrates a scoped
  source record and its graph changes. New sources return `:inserted`; equal
  digest and fingerprint retries return `:existing` with the original durable
  receipt without applying the supplied graph. Conflicting retries return
  `IngestionError`, while database or
  graph persistence failures return `StorageError`.

  Node audiences and caller-owned custom metadata persist across all write paths.
  A database-conditional upsert permits first classification but rejects changes
  or removal of an assigned audience with `AccessError(:immutable_audience)`.
  Rejection rolls back the entire metadata batch, graph change, or ingestion.

  The concrete database engine is resolved automatically from the configured
  repository's Ecto adapter:

    * `Ecto.Adapters.Postgres` → PostgreSQL + pgvector
    * `Ecto.Adapters.SQLite3` → SQLite + sqlite-vec

  See `MnemosyneEcto.Adapter` for the per-engine seam.

  ## Telemetry

  See `MnemosyneEcto.Telemetry` for the full list of events and their metadata.

  ## Error handling

  Callbacks whose behaviour spec includes `{:error, ...}` returns
  (`apply_changeset`, `get_ingestion`, `commit_ingestion`, `delete_ingestion`, `delete_nodes`,
  `find_candidates`, `get_nodes_by_type`, `get_tags_by_labels`, `update_metadata`) catch
  exceptions and return
  `{:error, StorageError.t()}`. `commit_ingestion` returns `IngestionError` for a
  durable source conflict instead. `apply_changeset`, `commit_ingestion`, and
  `update_metadata` return `AccessError` for immutable audience violations.
  Callbacks that only define `{:ok, ...}` returns (`get_node`, `get_linked_nodes`,
  `get_nearest_nodes`, `get_metadata`, `delete_metadata`) let exceptions
  propagate, as the caller is expected to handle crashes via supervision.

  ## V3 storage

  Graph adjacency is served from the V3 edges table; public reads batch-hydrate
  `links` and never read the legacy JSON column. Every graph read and write
  first requires `MnemosyneEcto.Backfill.ready?/1`, failing closed with
  `StorageError` reason `:backfill_incomplete` (raised by the `{:ok, ...}`-only
  reads). The first write to an empty scope records it as ready in the same
  transaction. Node IDs stored in another tenant or repo are never overwritten
  or deleted; such writes return reason `{:cross_scope, ids}`. Metadata and
  ingestion-record callbacks are not gated.
  """

  @behaviour Mnemosyne.GraphBackend
  @behaviour Mnemosyne.MaintenanceBackend

  import Ecto.Query

  require Logger

  alias Mnemosyne.Errors.Framework.StorageError
  alias Mnemosyne.Errors.Invalid.AccessError
  alias Mnemosyne.Errors.Invalid.IngestionError
  alias Mnemosyne.Graph.Node, as: NodeProtocol
  alias Mnemosyne.Graph.Node.Tag
  alias Mnemosyne.Graph.Similarity
  alias Mnemosyne.NodeMetadata
  alias Mnemosyne.Pipeline.TagDeduplicator
  alias MnemosyneEcto.Adapter
  alias MnemosyneEcto.Backfill
  alias MnemosyneEcto.Edges
  alias MnemosyneEcto.IngestionSerializer
  alias MnemosyneEcto.Maintenance.Invalidation
  alias MnemosyneEcto.Maintenance.Merge
  alias MnemosyneEcto.Maintenance.TagCandidates
  alias MnemosyneEcto.Maintenance.VectorCandidates
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.NodeSerializer
  alias MnemosyneEcto.Queries.IngestionQueries
  alias MnemosyneEcto.Queries.MetadataQueries
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys
  alias MnemosyneEcto.Telemetry

  @required_opts [:repo, :repo_id]

  @impl true
  def init(opts) do
    with :ok <- validate_opts(opts) do
      repo = opts[:repo]

      {:ok,
       %{
         repo: repo,
         adapter: Adapter.for_repo(repo),
         tenant_id: Keyword.get(opts, :tenant_id, "default"),
         repo_id: opts[:repo_id],
         prefix: Keyword.get(opts, :prefix, "mnemosyne_")
       }}
    end
  end

  @impl true
  def maintenance_execution, do: :caller

  @impl true
  def pending(state), do: maintenance(:pending, state, fn -> Work.pending(state) end)

  @impl true
  def work_available?(op, state),
    do: maintenance(:work_available?, state, fn -> Work.work_available?(op, state) end)

  @impl true
  def claim_work(op, limit, state),
    do: maintenance(:claim_work, state, fn -> Work.claim_work(op, limit, state) end)

  @impl true
  def candidates(item, opts, state) do
    maintenance(:candidates, state, fn ->
      result = Work.transaction(state, fn -> evidence(item, opts, state) end)
      with {:ok, evidence} <- result, do: {:ok, evidence, state}
    end)
  end

  defp evidence(item, opts, state) do
    module = if item.operation == :tags, do: TagCandidates, else: VectorCandidates

    with {:ok, _} <- Work.validate(item, state),
         {:ok, evidence, _} <- module.candidates(item, opts, state) do
      {:ok, evidence}
    end
  end

  @impl true
  def complete_work(item, state),
    do: maintenance(:complete_work, state, fn -> Work.complete_work(item, state) end)

  @impl true
  def release_work(item, state),
    do: maintenance(:release_work, state, fn -> Work.release_work(item, state) end)

  @impl true
  def commit_merge(item, decision, state),
    do: maintenance(:commit_merge, state, fn -> Merge.commit_merge(item, decision, state) end)

  @impl true
  def record_access(ids, at, state) do
    maintenance(:record_access, state, fn ->
      nodes = from n in NodeQueries.scoped(state), where: n.id in ^ids, select: n.id
      at = DateTime.from_unix!(DateTime.to_unix(at, :microsecond), :microsecond)

      query =
        from m in MetadataQueries.base(state),
          where: m.node_id in subquery(nodes),
          update: [
            inc: [access_count: 1],
            set: [
              last_accessed_at:
                fragment(
                  "CASE WHEN ? > ? THEN ? ELSE ? END",
                  m.last_accessed_at,
                  type(^at, :utc_datetime_usec),
                  m.last_accessed_at,
                  type(^at, :utc_datetime_usec)
                )
            ]
          ]

      # Take the scope lock before touching metadata, just like merges and exact reuse.
      graph_transaction(state, fn ->
        state.repo.update_all(query, [])
        {:ok, state}
      end)
    end)
  end

  defp maintenance(operation, state, fun) do
    ready!(operation, state)

    case fun.() do
      {:error, :stale} = stale -> stale
      {:error, reason} -> {:error, storage_error(operation, reason)}
      result -> result
    end
  rescue
    error in [StorageError, DBConnection.ConnectionError, Postgrex.Error, Exqlite.Error] ->
      {:error, storage_error(operation, error)}
  end

  @impl true
  def get_ingestion(source_id, state) do
    metadata = %{tenant_id: state.tenant_id, repo_id: state.repo_id, source_id: source_id}

    Telemetry.span(:get_ingestion, metadata, fn ->
      result =
        try do
          row = state |> IngestionQueries.for_source(source_id) |> state.repo.one()
          record = if row, do: IngestionSerializer.from_row(row)
          {:ok, record, state}
        rescue
          exception ->
            Logger.error("get_ingestion failed: #{Exception.message(exception)}")
            {:error, storage_error(:get_ingestion, exception)}
        end

      {status, record_count} =
        case result do
          {:ok, nil, _state} -> {:missing, 0}
          {:ok, _record, _state} -> {:found, 1}
          {:error, _error} -> {:error, 0}
        end

      {result, %{record_count: record_count}, Map.put(metadata, :status, status)}
    end)
  end

  @impl true
  def delete_ingestion(source_id, state) do
    metadata = %{tenant_id: state.tenant_id, repo_id: state.repo_id, source_id: source_id}

    Telemetry.span(:delete_ingestion, metadata, fn ->
      result =
        try do
          state
          |> IngestionQueries.for_source(source_id)
          |> state.repo.delete_all()

          {:ok, state}
        rescue
          exception ->
            Logger.error("delete_ingestion failed: #{Exception.message(exception)}")
            {:error, storage_error(:delete_ingestion, exception)}
        end

      {result, %{status: if(match?({:ok, _}, result), do: :ok, else: :error)}}
    end)
  end

  @impl true
  def commit_ingestion(record, changeset, state) do
    metadata = %{
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      source_id: record.source_id
    }

    Telemetry.span(:commit_ingestion, metadata, fn ->
      result =
        try do
          graph_transaction(state, fn ->
            commit_ingestion_transaction(record, changeset, state)
          end)
          |> normalize_commit_result(state)
        rescue
          exception ->
            Logger.error("commit_ingestion failed: #{Exception.message(exception)}")
            {:error, storage_error(:commit_ingestion, exception)}
        end

      {status, record_inserted, nodes_inserted} =
        case result do
          {:ok, :inserted, _receipt, _state} ->
            {:inserted, 1, length(changeset.additions)}

          {:ok, :existing, _receipt, _state} ->
            {:existing, 0, 0}

          {:error, %IngestionError{}} ->
            {:conflict, 0, 0}

          {:error, _error} ->
            {:error, 0, 0}
        end

      measurements = %{record_inserted: record_inserted, nodes_inserted: nodes_inserted}
      {result, measurements, Map.put(metadata, :status, status)}
    end)
  end

  @impl true
  def apply_changeset(changeset, state) do
    metadata = %{tenant_id: state.tenant_id, repo_id: state.repo_id}

    Telemetry.span(:apply_changeset, metadata, fn ->
      result =
        graph_transaction(state, fn ->
          {resolved, _} = resolve_tags(changeset, state)
          persist_changeset(resolved, state)
          {:ok, state}
        end)
        |> case do
          {:ok, _} -> {:ok, state}
          {:error, %AccessError{} = error} -> {:error, error}
          {:error, reason} -> {:error, storage_error(:apply_changeset, reason)}
        end

      {result, %{nodes_inserted: length(changeset.additions)}}
    end)
  end

  @impl true
  def delete_nodes([], state), do: {:ok, state}

  def delete_nodes(node_ids, state) when is_list(node_ids) do
    metadata = %{
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      node_count: length(node_ids)
    }

    Telemetry.span(:delete_nodes, metadata, fn ->
      result =
        graph_transaction(state, fn ->
          removed =
            state.repo.all(
              from n in NodeQueries.scoped(state), where: n.id in ^node_ids, select: n.id
            )

          invalidate!(removed, state)
          check!(TagKeys.reassign(removed, state), state)
          delete_metadata_for_ids(node_ids, state)
          {:ok, delete_nodes_by_ids(node_ids, state)}
        end)
        |> case do
          {:ok, _} -> {:ok, state}
          {:error, reason} -> {:error, storage_error(:delete_nodes, reason)}
        end

      {result, %{}}
    end)
  end

  @impl true
  def find_candidates(node_types, query_embedding, tag_embeddings, vf_config, _opts, state) do
    metadata = %{
      node_types: node_types,
      tenant_id: state.tenant_id,
      repo_id: state.repo_id
    }

    Telemetry.span(:find_candidates, metadata, fn ->
      vf_module = Map.get(vf_config, :module, Mnemosyne.ValueFunction.Default)

      try do
        ready!(:find_candidates, state)

        rows_by_type =
          Enum.map(node_types, fn type ->
            params = get_in(vf_config, [:params, type]) || %{}
            top_k = Map.get(params, :top_k, 20)
            limit = top_k * 2

            rows =
              [query_embedding | tag_embeddings]
              |> Enum.flat_map(fn embedding ->
                state.adapter.vector_search(state, type, embedding, limit)
                |> state.repo.all()
              end)
              |> Enum.uniq_by(& &1.id)

            {type, rows}
          end)

        all_node_ids =
          rows_by_type
          |> Enum.flat_map(fn {_type, rows} -> Enum.map(rows, & &1.id) end)
          |> Enum.uniq()

        metadata_map = fetch_metadata_map(all_node_ids, state)

        candidates =
          Enum.flat_map(rows_by_type, fn {type, rows} ->
            params = get_in(vf_config, [:params, type]) || %{}
            threshold = Map.get(params, :threshold, 0.0)
            top_k = Map.get(params, :top_k, 20)

            rows
            |> Enum.map(fn row ->
              node = NodeSerializer.from_row(row, state.adapter)
              emb = NodeProtocol.embedding(node)
              relevance = compute_relevance(emb, query_embedding, tag_embeddings)
              node_meta = Map.get(metadata_map, node.id)
              score = vf_module.score(relevance, node, node_meta, params)
              {node, score}
            end)
            |> Enum.filter(fn {_node, score} -> score >= threshold end)
            |> Enum.sort_by(&elem(&1, 1), :desc)
            |> Enum.take(top_k)
          end)

        deduped =
          Enum.uniq_by(candidates, fn {node, _score} -> NodeProtocol.id(node) end)

        nodes = hydrate!(Enum.map(deduped, &elem(&1, 0)), state)
        result = {:ok, Enum.zip(nodes, Enum.map(deduped, &elem(&1, 1))), state}
        {result, %{candidate_count: length(deduped)}}
      rescue
        e ->
          Logger.error("find_candidates failed: #{Exception.message(e)}")
          {{:error, storage_error(:find_candidates, e)}, %{}}
      end
    end)
  end

  @impl true
  def get_node(id, state) do
    metadata = %{tenant_id: state.tenant_id, repo_id: state.repo_id, node_id: id}

    Telemetry.span(:get_node, metadata, fn ->
      ready!(:get_node, state)
      nodes = state |> NodeQueries.scoped() |> NodeQueries.by_ids([id]) |> load!(state)
      {{:ok, List.first(nodes), state}, %{}}
    end)
  end

  @impl true
  def get_linked_nodes(node_ids, _edge_type, state) do
    ready!(:get_linked_nodes, state)

    {:ok,
     state |> NodeQueries.scoped() |> NodeQueries.by_ids(Enum.uniq(node_ids)) |> load!(state),
     state}
  end

  @impl true
  def get_nearest_nodes([], _node_types, _vectors, _limit, state), do: {:ok, [], state}

  def get_nearest_nodes(ids, node_types, vectors, limit, state) do
    ready!(:get_nearest_nodes, state)

    query =
      state
      |> NodeQueries.scoped()
      |> NodeQueries.by_ids(Enum.uniq(ids))
      |> NodeQueries.by_types(node_types)
      |> where([n], not is_nil(n.embedding))
      |> limit(^limit)

    nodes =
      vectors
      |> Enum.flat_map(&(query |> state.adapter.order_by_distance(&1) |> state.repo.all()))
      |> Enum.uniq_by(& &1.id)
      |> Enum.map(&NodeSerializer.from_row(&1, state.adapter))

    {:ok, hydrate!(nodes, state), state}
  end

  @impl true
  def get_nodes_by_type(node_types, state) do
    metadata = %{
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      node_types: node_types
    }

    Telemetry.span(:get_nodes_by_type, metadata, fn ->
      try do
        ready!(:get_nodes_by_type, state)
        nodes = state |> NodeQueries.scoped() |> NodeQueries.by_types(node_types) |> load!(state)
        {{:ok, nodes, state}, %{}}
      rescue
        e ->
          Logger.error("get_nodes_by_type failed: #{Exception.message(e)}")
          {{:error, storage_error(:get_nodes_by_type, e)}, %{}}
      end
    end)
  end

  @impl true
  def get_tags_by_labels(labels, state) do
    metadata = %{tenant_id: state.tenant_id, repo_id: state.repo_id, label_count: length(labels)}

    Telemetry.span(:get_tags_by_labels, metadata, fn ->
      try do
        ready!(:get_tags_by_labels, state)

        tags =
          state
          |> NodeQueries.scoped()
          |> NodeQueries.by_types([:tag])
          |> state.adapter.where_tag_labels(labels)
          |> load!(state)

        {{:ok, tags, state}, %{tag_count: length(tags)}}
      rescue
        e ->
          Logger.error("get_tags_by_labels failed: #{Exception.message(e)}")
          {{:error, storage_error(:get_tags_by_labels, e)}, %{}}
      end
    end)
  end

  @impl true
  def get_metadata(node_ids, state) do
    rows =
      state
      |> MetadataQueries.base()
      |> MetadataQueries.by_node_ids(node_ids)
      |> where([m], m.node_id not in subquery(foreign_nodes(node_ids, state)))
      |> state.repo.all()

    result = Map.new(rows, fn row -> {row.node_id, row_to_node_metadata(row)} end)
    {:ok, result, state}
  end

  @impl true
  def update_metadata(entries, state) when map_size(entries) == 0, do: {:ok, state}

  def update_metadata(entries, state) do
    case write_metadata(entries, state, fn -> upsert_metadata(entries, state) end) do
      {:ok, _} -> {:ok, state}
      {:error, %AccessError{} = error} -> {:error, error}
      {:error, reason} -> {:error, storage_error(:update_metadata, reason)}
    end
  rescue
    exception -> {:error, storage_error(:update_metadata, exception)}
  end

  @impl true
  def delete_metadata(node_ids, state) do
    entries = Map.new(node_ids, &{&1, nil})

    case write_metadata(entries, state, fn -> delete_metadata_for_ids(node_ids, state) end) do
      {:ok, _} -> {:ok, state}
      {:error, reason} -> raise storage_error(:delete_metadata, reason)
    end
  end

  defp write_metadata(entries, state, write) do
    Work.transaction(state, fn ->
      ready = lock_scope(state)
      changed = if ready, do: audience_changes(entries, state), else: []
      invalidate!(changed, state)
      write.()
      reindex(changed, state)
      invalidate!(changed, state)
      {:ok, state}
    end)
  end

  defp audience_changes(entries, _state) when map_size(entries) == 0, do: []

  defp audience_changes(entries, state) do
    ids = Map.keys(entries)

    from(n in NodeQueries.scoped(state),
      left_join: m in ^MetadataQueries.source(state),
      on: m.tenant_id == n.tenant_id and m.node_id == n.id,
      where: n.id in ^ids,
      select: {n.id, m.audience}
    )
    |> state.repo.all()
    |> Enum.flat_map(fn {id, value} ->
      if (decode_term(value) || :repo) != audience(entries, id), do: [id], else: []
    end)
  end

  defp reindex([], _state), do: :ok

  defp reindex(ids, state) do
    tags =
      from(n in NodeQueries.scoped(state),
        where: n.type == "tag" and n.id in ^ids,
        select: {n.id, n.data}
      )
      |> state.repo.all()
      |> Enum.map(fn {id, data} -> %{id: id, label: data["label"], aliases: data["aliases"]} end)

    check!(TagKeys.index(tags, state), state)
  end

  # -- Private helpers --

  defp validate_opts(opts) do
    missing = Enum.reject(@required_opts, &Keyword.has_key?(opts, &1))

    case missing do
      [] -> :ok
      keys -> {:error, storage_error(:init, "missing required options: #{inspect(keys)}")}
    end
  end

  @doc false
  @spec graph_transaction(map(), (-> {:ok, value} | {:error, term()})) ::
          {:ok, value} | {:error, term()}
        when value: var
  def graph_transaction(state, fun) do
    write = fn ->
      activate!(state)
      fun.()
    end

    case Work.transaction(state, write) do
      {:error, {:owner_conflict, _}} = error ->
        if state.repo.in_transaction?(), do: error, else: Work.transaction(state, write)

      result ->
        result
    end
  end

  defp commit_ingestion_transaction(record, changeset, state) do
    case state.repo.one(IngestionQueries.for_source(state, record.source_id)) do
      nil ->
        {resolved, rewrites} = resolve_tags(changeset, state)
        ids = Enum.reject(record.receipt.node_ids, &is_map_key(rewrites, &1))
        receipt = %{record.receipt | node_ids: ids}

        row =
          IngestionSerializer.to_row(%{record | receipt: receipt}, state.tenant_id, state.repo_id)

        persist_changeset(resolved, state)
        {1, _} = state.repo.insert_all(IngestionQueries.source(state), [row])
        {:ok, {:inserted, receipt}}

      row ->
        {:ok, resolve_existing_ingestion(record, IngestionSerializer.from_row(row), state)}
    end
  end

  defp resolve_existing_ingestion(record, stored, state) do
    if same_payload?(stored, record) do
      {:existing, stored.receipt}
    else
      state.repo.rollback(
        IngestionError.exception(source_id: record.source_id, reason: :source_conflict)
      )
    end
  end

  defp normalize_commit_result({:ok, {status, receipt}}, state) do
    {:ok, status, receipt, state}
  end

  defp normalize_commit_result({:error, %AccessError{} = error}, _state), do: {:error, error}
  defp normalize_commit_result({:error, %IngestionError{} = error}, _state), do: {:error, error}
  defp normalize_commit_result({:error, %StorageError{} = error}, _state), do: {:error, error}

  defp normalize_commit_result({:error, reason}, _state) do
    {:error, storage_error(:commit_ingestion, reason)}
  end

  defp same_payload?(stored, supplied) do
    stored.fingerprint_version == supplied.fingerprint_version and
      stored.payload_digest == supplied.payload_digest
  end

  # Readiness is rechecked inside the write transaction; an empty scope without
  # a checkpoint is activated with it, and an existing row is never overwritten.
  defp activate!(state) do
    source = "#{state.prefix}maintenance_backfill"

    scope =
      from p in source, where: p.tenant_id == ^state.tenant_id and p.repo_id == ^state.repo_id

    row = %{tenant_id: state.tenant_id, repo_id: state.repo_id, phase: "done"}

    # Serialize graph writers before reading owners. SQLite already holds the writer lock.
    if match?({1, _}, state.repo.insert_all(source, [row], on_conflict: :nothing)) do
      if state.repo.exists?(NodeQueries.scoped(state)),
        do: state.repo.rollback(storage_error(:activate, :backfill_incomplete))

      state.repo.update_all(update(scope, set: [ready: type(^true, :boolean)]), [])
    end

    unless lock_scope(state),
      do: state.repo.rollback(storage_error(:activate, :backfill_incomplete))
  end

  defp lock_scope(state) do
    scope =
      from p in "#{state.prefix}maintenance_backfill",
        where: p.tenant_id == ^state.tenant_id and p.repo_id == ^state.repo_id,
        select: type(p.ready, :boolean)

    query = if state.adapter == Adapter.Postgres, do: lock(scope, "FOR UPDATE"), else: scope
    state.repo.one(query)
  end

  defp ready!(operation, state) do
    Backfill.ready?(state) || raise storage_error(operation, :backfill_incomplete)
  end

  defp load!(query, state) do
    query
    |> state.repo.all()
    |> Enum.map(&NodeSerializer.from_row(&1, state.adapter))
    |> hydrate!(state)
  end

  defp hydrate!(nodes, state) do
    with {:ok, hydrated, _} <- Edges.hydrate(nodes, state), do: hydrated
  end

  defp resolve_tags(changeset, state) do
    tags = for %Tag{} = tag <- changeset.additions, do: tag
    resolve_tags(tags, changeset, state)
  end

  defp resolve_tags([], changeset, _state), do: {changeset, %{}}

  defp resolve_tags(tags, changeset, state) do
    ids = Enum.map(tags, & &1.id)

    existing =
      from(n in NodeQueries.source(state), where: n.id in ^ids, select: n.id)
      |> state.repo.all()
      |> MapSet.new()

    {updates, incoming} = Enum.split_with(tags, &MapSet.member?(existing, &1.id))
    groups = Enum.group_by(incoming, &audience(changeset.metadata, &1.id))

    owners =
      for {scope, batch} <- groups, into: %{} do
        batch
        |> Enum.map(& &1.label)
        |> TagKeys.owners(scope, state)
        |> then(fn {:ok, found, _} -> {scope, found} end)
      end

    current =
      owners
      |> Map.values()
      |> Enum.flat_map(&Map.values/1)
      |> Enum.concat(Enum.map(updates, & &1.id))
      |> Enum.uniq()
      |> fetch_metadata_map(state)

    effective = Map.merge(current, changeset.metadata)

    updates = Enum.group_by(updates, &audience(effective, &1.id))

    rewrites =
      for {scope, batch} <- groups,
          scoped = Map.filter(owners[scope], fn {_, id} -> audience(effective, id) == scope end),
          match <- tag_matches(batch, scoped, Map.get(updates, scope, [])),
          into: %{},
          do: match

    {TagDeduplicator.rewrite(changeset, rewrites, current), rewrites}
  end

  # Raw updates keep their IDs. Resolve new tags against the final labels, not retired aliases.
  defp tag_matches(tags, owners, updates) do
    edited = MapSet.new(updates, & &1.id)
    unchanged = Map.reject(owners, fn {_, id} -> MapSet.member?(edited, id) end)

    proposed =
      for tag <- updates,
          label <- List.wrap(tag.aliases) ++ [tag.label],
          into: %{},
          do: {TagDeduplicator.normalize_label(label), tag.id}

    owners = Map.merge(proposed, unchanged)

    {matches, _} =
      Enum.map_reduce(tags, owners, fn tag, known ->
        key = TagDeduplicator.normalize_label(tag.label)
        {{tag.id, known[key]}, Map.put_new(known, key, tag.id)}
      end)

    for {id, owner} <- matches, owner != nil and owner != id, do: {id, owner}
  end

  defp audience(metadata, id), do: get_in(metadata, [id, Access.key(:audience)]) || :repo

  defp persist_changeset(changeset, state) do
    rows =
      Enum.map(
        changeset.additions,
        &NodeSerializer.to_storage_row(&1, state.tenant_id, state.repo_id, state.adapter)
      )

    {changed_rows, replacing?} = changed_rows(rows, state)
    classified = audience_changes(changeset.metadata, state)
    edges = Edges.changed_roots(changeset, state)
    nodes = Enum.uniq(Enum.map(changed_rows, & &1.id) ++ classified)
    changed = Enum.uniq(nodes ++ edges)
    # Additions and link-only writes preserve every old neighbor. One pass after insert suffices.
    if replacing? or classified != [], do: invalidate!(changed, state)
    insert_nodes(changed_rows, state)
    check!(Edges.apply_changeset(changeset, state), state)
    upsert_metadata(changeset.metadata, state)
    reindex(nodes, state)
    invalidate!(changed, state)
  end

  defp changed_rows([], _state), do: {[], false}

  defp changed_rows(rows, state) do
    ids = Enum.map(rows, & &1.id)

    stored =
      from(n in NodeQueries.scoped(state),
        where: n.id in ^ids,
        select: {n.id, {n.type, n.data, n.embedding}}
      )
      |> state.repo.all()
      |> Map.new()

    changed = Enum.reject(rows, &({&1.type, &1.data, &1.embedding} == stored[&1.id]))
    {changed, map_size(stored) > 0}
  end

  defp invalidate!([], _state), do: :ok
  defp invalidate!(ids, state), do: check!(Invalidation.changed(ids, state), state)

  defp check!({:ok, _}, _state), do: :ok
  defp check!({:error, reason}, state), do: state.repo.rollback(reason)

  defp insert_nodes([], _state), do: :ok

  defp insert_nodes(rows, state) do
    source = NodeQueries.source(state)

    on_conflict =
      from n in source,
        where:
          n.tenant_id == fragment("EXCLUDED.tenant_id") and
            n.repo_id == fragment("EXCLUDED.repo_id"),
        update: [
          set: [
            type: fragment("EXCLUDED.type"),
            data: fragment("EXCLUDED.data"),
            embedding: fragment("EXCLUDED.embedding")
          ]
        ]

    {count, _} =
      state.repo.insert_all(source, rows, on_conflict: on_conflict, conflict_target: [:id])

    if count != length(rows) do
      ids = Enum.map(rows, & &1.id)

      foreign =
        from(n in source,
          where: n.id in ^ids,
          where: n.tenant_id != ^state.tenant_id or n.repo_id != ^state.repo_id,
          select: n.id,
          order_by: n.id
        )
        |> state.repo.all()

      state.repo.rollback({:cross_scope, foreign})
    end
  end

  # Metadata has no repo_id. Keep standalone metadata, but never access another repo's nodes.
  defp foreign_nodes(node_ids, state) do
    from n in NodeQueries.base(state),
      where: n.id in ^node_ids and n.repo_id != ^state.repo_id,
      select: n.id
  end

  defp delete_metadata_for_ids(node_ids, state) do
    foreign = foreign_nodes(node_ids, state)

    state
    |> MetadataQueries.base()
    |> MetadataQueries.by_node_ids(node_ids)
    |> where([m], m.node_id not in subquery(foreign))
    |> state.repo.delete_all()
  end

  # Edges cascade from their scoped endpoint rows.
  defp delete_nodes_by_ids(node_ids, state) do
    state
    |> NodeQueries.scoped()
    |> NodeQueries.by_ids(node_ids)
    |> state.repo.delete_all()
  end

  defp upsert_metadata(metadata, _state) when map_size(metadata) == 0, do: :ok

  defp upsert_metadata(metadata, state) do
    case state.repo.all(foreign_nodes(Map.keys(metadata), state)) do
      [] -> :ok
      ids -> state.repo.rollback({:cross_scope, ids})
    end

    now = DateTime.utc_now()
    source = MetadataQueries.source(state)

    rows =
      Enum.map(metadata, fn {node_id, %NodeMetadata{} = meta} ->
        %{
          tenant_id: state.tenant_id,
          node_id: node_id,
          audience: encode_term(meta.audience),
          custom: meta.custom,
          access_count: meta.access_count,
          last_accessed_at: meta.last_accessed_at,
          created_at: meta.created_at || now,
          cumulative_reward: meta.cumulative_reward,
          reward_count: meta.reward_count
        }
      end)

    on_conflict =
      from m in source,
        where: is_nil(m.audience) or m.audience == fragment("EXCLUDED.audience"),
        update: [
          set: [
            audience: fragment("EXCLUDED.audience"),
            custom: fragment("EXCLUDED.custom"),
            access_count: fragment("EXCLUDED.access_count"),
            last_accessed_at: fragment("EXCLUDED.last_accessed_at"),
            cumulative_reward: fragment("EXCLUDED.cumulative_reward"),
            reward_count: fragment("EXCLUDED.reward_count")
          ]
        ]

    {count, _} =
      state.repo.insert_all(source, rows,
        on_conflict: on_conflict,
        conflict_target: [:tenant_id, :node_id]
      )

    if count != length(rows) do
      state.repo.rollback(AccessError.exception(reason: :immutable_audience))
    end

    :ok
  end

  defp fetch_metadata_map([], _state), do: %{}

  defp fetch_metadata_map(node_ids, state) do
    rows =
      state
      |> MetadataQueries.base()
      |> MetadataQueries.by_node_ids(node_ids)
      |> state.repo.all()

    Map.new(rows, fn row -> {row.node_id, row_to_node_metadata(row)} end)
  end

  defp compute_relevance(nil, _query_embedding, _tag_embeddings), do: 0.0

  defp compute_relevance(emb, query_embedding, tag_embeddings) do
    query_sim = Similarity.cosine_similarity(query_embedding, emb)

    tag_sim =
      tag_embeddings
      |> Enum.map(&Similarity.cosine_similarity(&1, emb))
      |> Enum.max(fn -> 0.0 end)

    max(query_sim, tag_sim) |> max(0.0)
  end

  defp row_to_node_metadata(row) do
    %NodeMetadata{
      audience: decode_term(row.audience),
      custom: row.custom || %{},
      access_count: row.access_count,
      last_accessed_at: row.last_accessed_at,
      created_at: row.created_at,
      cumulative_reward: row.cumulative_reward,
      reward_count: row.reward_count
    }
  end

  defp encode_term(nil), do: nil
  defp encode_term(value), do: :erlang.term_to_binary(value, [:deterministic])

  defp decode_term(nil), do: nil

  # Decodes terms this module wrote via encode_term/1; `:safe` blocks atom creation.
  # sobelow_skip ["Misc.BinToTerm"]
  defp decode_term(value), do: :erlang.binary_to_term(value, [:safe])

  defp storage_error(_operation, %StorageError{} = error), do: error

  defp storage_error(operation, reason) do
    %StorageError{operation: operation, reason: reason}
  end
end
