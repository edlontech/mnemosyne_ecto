defmodule MnemosyneEcto.Maintenance.Work do
  @moduledoc """
  Durable V3 work, scoped by prefix, tenant, repository and operation.
  Revisions and rejections live in `node_maintenance`, not the vector-indexed
  node row. Until first touched a node has revision zero and no rejection.
  Leases use the database clock. Their public expiry is Unix milliseconds.
  `transaction/2` accepts a zero-argument, database-only function returning
  `{:ok, value}` or `{:error, reason}`. Propagate nested errors to roll back
  the enclosing transaction. Only the outermost SQLite write may be retried.

  Graph writers run in `graph_transaction/2`, which holds the scope's backfill
  row for update. Validation shares that row before locking nodes and
  revisions, so the two never take those row locks in opposite orders.
  """

  import Ecto.Query

  alias Mnemosyne.MaintenanceBackend
  alias MnemosyneEcto.Adapter

  @operations [:tags, :intents, :semantics]
  @lease_ms :timer.minutes(5)
  @retry_ms :timer.seconds(1)
  # Timestamps are compared as text on SQLite, so every clock read uses this one format.
  @sqlite_now "strftime('%Y-%m-%dT%H:%M:%f000Z', 'now')"

  @doc """
  Advances the revision, clears the last rejection and enqueues each selected
  subject once. Pass a scoped nodes query or a query selecting one ID column. The
  selected IDs and their new revisions stay in SQL, including for large fanout.
  """
  @spec touch(MaintenanceBackend.op(), Ecto.Query.t(), map()) :: MaintenanceBackend.write()
  def touch(op, subjects, state) when op in @operations do
    subjects = if subjects.select, do: subjects, else: select(subjects, [n], n.id)

    selected =
      from n in nodes(state),
        where: n.id in subquery(subjects),
        select: {n.tenant_id, n.repo_id, n.id}

    {sql, params} = state.repo.to_sql(:all, selected)

    transaction(state, fn ->
      touch_selected(state, op, sql, params)
      {:ok, state}
    end)
  end

  defp touch_selected(state, op, sql, params) do
    revisions = table(state, "node_maintenance")
    work = table(state, "maintenance_work")

    bump = """
    INSERT INTO #{revisions} AS r (tenant_id, repo_id, node_id, revision)
    SELECT tenant_id, repo_id, id, 1 FROM selected WHERE TRUE ORDER BY id
    ON CONFLICT (tenant_id, repo_id, node_id) DO UPDATE SET
    revision = r.revision + 1, negative_digest = NULL
    """

    enqueue = """
    INSERT INTO #{work} (tenant_id, repo_id, node_id, operation, revision, available_at)
    SELECT tenant_id, repo_id, node_id, '#{op}', revision,
    """

    coalesce = """
    ON CONFLICT (tenant_id, repo_id, node_id, operation) DO UPDATE SET
    revision = excluded.revision, available_at = excluded.available_at,
    lease_token = NULL, leased_until = NULL
    """

    case state.adapter do
      Adapter.Postgres ->
        state.repo.query!(
          """
          WITH selected(tenant_id, repo_id, id) AS (#{sql}),
          touched AS (#{bump} RETURNING tenant_id, repo_id, node_id, revision)
          #{enqueue} clock_timestamp() FROM touched #{coalesce}
          """,
          params
        )

      Adapter.SQLite ->
        # SQLite cannot feed RETURNING into a CTE. Freeze the selection under the writer lock.
        ids = "temp.mnemosyne_work_touch_ids"

        state.repo.query!(
          "CREATE TEMP TABLE #{ids} (tenant_id TEXT, repo_id TEXT, id TEXT PRIMARY KEY) WITHOUT ROWID"
        )

        state.repo.query!("INSERT INTO #{ids} #{sql}", params)
        state.repo.query!("WITH selected AS (SELECT * FROM #{ids}) #{bump}")

        state.repo.query!("""
        #{enqueue} #{@sqlite_now} FROM #{revisions}
        WHERE (tenant_id, repo_id, node_id) IN (SELECT tenant_id, repo_id, id FROM #{ids})
        #{coalesce}
        """)

        state.repo.query!("DROP TABLE #{ids}")
    end
  end

  defp table(state, suffix), do: ~s("#{String.replace(state.prefix, "\"", "\"\"")}#{suffix}")

  @doc "Claims at most `limit` eligible generations in availability and ID order."
  @spec claim_work(MaintenanceBackend.op(), pos_integer(), map()) ::
          MaintenanceBackend.read([MaintenanceBackend.item()])
  def claim_work(op, limit, state) when op in @operations and is_integer(limit) and limit > 0 do
    result =
      transaction(state, fn ->
        query =
          from w in eligible(op, state),
            order_by: [w.available_at, w.node_id],
            limit: ^limit,
            select: {w.node_id, w.revision}

        rows = state.repo.all(lock_for(query, state, :claim))
        until = db_now(state) |> DateTime.add(@lease_ms, :millisecond)

        items =
          for {id, revision} <- rows do
            token = :crypto.strong_rand_bytes(16)

            q =
              from w in work(op, state),
                where: w.node_id == ^id,
                update: [
                  set: [
                    lease_token: type(^token, :binary),
                    leased_until: ^timestamp(until, state)
                  ]
                ]

            {1, _} = state.repo.update_all(q, [])

            %{
              id: id,
              operation: op,
              revision: revision,
              lease_token: token,
              leased_until: DateTime.to_unix(until, :millisecond),
              dependencies: %{},
              negative_digest: nil
            }
          end

        {:ok, items}
      end)

    with {:ok, items} <- result, do: {:ok, items, state}
  end

  @doc """
  Locks the subject and observed evidence in ID order, then checks the live
  claim. Call inside the mutation transaction, before changing either endpoint.
  Include every decision-relevant node revision in `item.dependencies`.
  """
  @spec validate(MaintenanceBackend.item(), map()) :: MaintenanceBackend.write()
  def validate(item, state) do
    if state.repo.in_transaction?() do
      storage(fn ->
        acquire_writer(state)
        validate_locked(item, state)
      end)
    else
      {:error, :transaction_required}
    end
  end

  defp validate_locked(item, state) do
    # Wait out graph writers first; they lock revisions before nodes.
    lock_scope(state, :share)
    expected = Map.put_new(item.dependencies, item.id, item.revision)
    ids = Map.keys(expected)
    # Only a missing revision needs to block first-touch FK checks. Otherwise let
    # concurrent enqueues take KEY SHARE while we wait for the revision lock.
    identity_lock = if 0 in Map.values(expected), do: :update, else: :identity
    identities = from n in nodes(state), where: n.id in ^ids, order_by: n.id, select: n.id

    present =
      identities |> lock_for(state, identity_lock) |> state.repo.all() |> Map.new(&{&1, 0})

    revisions =
      from r in scoped(state, "node_maintenance"),
        where: r.node_id in ^ids,
        order_by: r.node_id,
        select: {r.node_id, r.revision}

    actual = revisions |> lock_for(state, :update) |> state.repo.all() |> Enum.into(present)
    lease = owned(item, state) |> lock_for(state, :update)

    if actual == expected and actual[item.id] == item.revision and state.repo.exists?(lease),
      do: {:ok, state},
      else: {:error, :stale}
  end

  @doc "Acknowledges current evidence, recording a rejection digest only on success."
  @spec complete_work(MaintenanceBackend.item(), map()) :: MaintenanceBackend.write()
  def complete_work(item, state) do
    transaction(state, fn ->
      with {:ok, _} <- validate_locked(item, state),
           {1, _} <- state.repo.delete_all(owned(item, state)) do
        save_digest(item, state)
        {:ok, state}
      else
        {0, _} -> {:error, :stale}
        error -> error
      end
    end)
  end

  defp save_digest(%{negative_digest: nil}, _state), do: :ok

  defp save_digest(%{id: id, negative_digest: digest}, state) do
    q =
      from r in scoped(state, "node_maintenance"),
        where: r.node_id == ^id,
        update: [set: [negative_digest: type(^digest, :binary)]]

    {1, _} = state.repo.update_all(q, [])
  end

  @doc "Delays retry of this live generation only, regardless of its evidence."
  @spec release_work(MaintenanceBackend.item(), map()) :: MaintenanceBackend.write()
  def release_work(item, state) do
    transaction(state, fn ->
      next = db_now(state) |> DateTime.add(@retry_ms, :millisecond) |> timestamp(state)

      case state.repo.update_all(owned(item, state),
             set: [lease_token: nil, leased_until: nil, available_at: next]
           ) do
        {1, _} -> {:ok, state}
        {0, _} -> {:error, :stale}
      end
    end)
  end

  @doc "Counts all outstanding generations, including delayed and leased rows."
  @spec pending(map()) :: MaintenanceBackend.read(MaintenanceBackend.counts())
  def pending(state) do
    storage(fn ->
      counts =
        from(w in scoped(state, "maintenance_work"),
          group_by: w.operation,
          select: {w.operation, count()}
        )
        |> state.repo.all()

      totals =
        Enum.reduce(counts, %{tags: 0, intents: 0, semantics: 0}, fn {op, n}, acc ->
          Map.replace!(acc, String.to_existing_atom(op), n)
        end)

      {:ok, totals, state}
    end)
  end

  @doc "Checks for immediately claimable work without counting the backlog."
  @spec work_available?(MaintenanceBackend.op(), map()) :: MaintenanceBackend.read(boolean())
  def work_available?(op, state) when op in @operations do
    query = lock_for(eligible(op, state), state, :claim)
    storage(fn -> {:ok, state.repo.exists?(query), state} end)
  end

  defp nodes(state), do: scoped(state, "nodes")

  defp scoped(state, suffix) do
    from r in "#{state.prefix}#{suffix}",
      where: r.tenant_id == ^state.tenant_id and r.repo_id == ^state.repo_id
  end

  defp work(op, state),
    do: from(w in scoped(state, "maintenance_work"), where: w.operation == ^Atom.to_string(op))

  defp eligible(op, state) do
    now = clock(state.adapter)

    work(op, state)
    |> where(
      ^dynamic([w], w.available_at <= ^now and (is_nil(w.leased_until) or w.leased_until <= ^now))
    )
  end

  defp owned(item, state) do
    now = clock(state.adapter)

    from(w in work(item.operation, state),
      where:
        w.node_id == ^item.id and w.revision == ^item.revision and
          w.lease_token == type(^item.lease_token, :binary)
    )
    |> where(^dynamic([w], w.leased_until > ^now))
  end

  defp clock(Adapter.Postgres), do: dynamic(fragment("clock_timestamp()"))
  defp clock(Adapter.SQLite), do: dynamic(fragment(@sqlite_now))

  defp db_now(%{adapter: Adapter.Postgres, repo: repo}) do
    [[now]] = repo.query!("SELECT clock_timestamp()").rows
    now
  end

  defp db_now(%{adapter: Adapter.SQLite, repo: repo}) do
    [[us]] = repo.query!("SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER) * 1000").rows
    DateTime.from_unix!(us, :microsecond)
  end

  defp timestamp(dt, %{adapter: Adapter.SQLite}), do: DateTime.to_iso8601(dt)
  defp timestamp(dt, %{adapter: Adapter.Postgres}), do: dt

  @doc "Adds the PostgreSQL row lock for `mode`. SQLite serializes writers instead."
  @spec lock_for(Ecto.Query.t(), map(), :claim | :identity | :update | :share) :: Ecto.Query.t()
  def lock_for(query, %{adapter: Adapter.Postgres}, :claim),
    do: lock(query, "FOR UPDATE SKIP LOCKED")

  def lock_for(query, %{adapter: Adapter.Postgres}, :identity),
    do: lock(query, "FOR NO KEY UPDATE")

  def lock_for(query, %{adapter: Adapter.Postgres}, :update), do: lock(query, "FOR UPDATE")
  def lock_for(query, %{adapter: Adapter.Postgres}, :share), do: lock(query, "FOR SHARE")
  def lock_for(query, %{adapter: Adapter.SQLite}, _), do: query

  @doc """
  Runs a graph write in `transaction/2` after taking the scope lock. An empty
  scope without a backfill checkpoint is activated first. A populated scope that
  is not ready rolls back with `:backfill_incomplete`.
  """
  @spec graph_transaction(map(), (-> {:ok, value} | {:error, term()})) ::
          {:ok, value} | {:error, term()}
        when value: var
  def graph_transaction(state, fun) do
    transaction(state, fn ->
      activate!(state)
      fun.()
    end)
  end

  # Readiness is rechecked inside the write transaction; an empty scope without
  # a checkpoint is activated with it, and an existing row is never overwritten.
  defp activate!(state) do
    source = "#{state.prefix}maintenance_backfill"
    row = %{tenant_id: state.tenant_id, repo_id: state.repo_id, phase: "done"}

    # Serialize graph writers before reading owners. SQLite already holds the writer lock.
    if match?({1, _}, state.repo.insert_all(source, [row], on_conflict: :nothing)) do
      if state.repo.exists?(nodes(state)), do: state.repo.rollback(:backfill_incomplete)
      ready = update(scoped(state, "maintenance_backfill"), set: [ready: type(^true, :boolean)])
      state.repo.update_all(ready, [])
    end

    lock_scope(state) || state.repo.rollback(:backfill_incomplete)
  end

  @doc "Locks the scope's backfill row and returns its readiness, nil without a row."
  @spec lock_scope(map(), :update | :share) :: boolean() | nil
  def lock_scope(state, mode \\ :update) do
    scoped(state, "maintenance_backfill")
    |> select([p], type(p.ready, :boolean))
    |> lock_for(state, mode)
    |> state.repo.one()
  end

  @doc false
  @spec transaction(map(), (-> {:ok, value} | {:error, term()})) ::
          {:ok, value} | {:error, term()}
        when value: var
  def transaction(state, fun) do
    nested? = state.repo.in_transaction?()
    run = fn -> transact(state, fun, nested?) end

    case run.() do
      {:error, %{__struct__: Exqlite.Error, message: m}}
      when not nested? and m in ["Database busy", "Database is busy", "database is locked"] ->
        run.()

      result ->
        result
    end
  end

  defp transact(state, fun, nested?) do
    opts = if state.adapter == Adapter.SQLite, do: [mode: :immediate], else: []

    callback = fn ->
      if nested?, do: acquire_writer(state)
      fun.()
    end

    storage(fn -> state.repo.transact(callback, opts) end)
  end

  # An enclosing SQLite transaction may have been opened in deferred mode.
  defp acquire_writer(%{adapter: Adapter.SQLite} = state) do
    state.repo.query!(
      "UPDATE #{table(state, "maintenance_work")} SET revision = revision WHERE 0"
    )
  end

  defp acquire_writer(_state), do: :ok

  defp storage(fun) do
    fun.()
  rescue
    error in [DBConnection.ConnectionError, Postgrex.Error, Exqlite.Error] -> {:error, error}
  end
end
