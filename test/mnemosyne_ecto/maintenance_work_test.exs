defmodule MnemosyneEcto.MaintenanceWorkTest do
  use ExUnit.Case, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  import Ecto.Query
  import MnemosyneEcto.Factory

  alias Ecto.Adapters.SQL.Sandbox
  alias MnemosyneEcto.Adapter
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.Queries.NodeQueries

  setup %{repo: repo} do
    state = %{
      repo: repo,
      adapter: Adapter.for_repo(repo),
      tenant_id: Ecto.UUID.generate(),
      repo_id: "work-test",
      prefix: "mnemosyne_"
    }

    on_exit(fn ->
      Sandbox.unboxed_run(repo, fn -> repo.delete_all(NodeQueries.base(state)) end)
    end)

    {:ok, state: state}
  end

  test "unavailable_is_still_pending", %{state: state} do
    Sandbox.unboxed_run(state.repo, fn ->
      a = insert_subject(state)
      b = insert_subject(state)
      other = %{state | repo_id: "other"}
      foreign_id = insert_subject(other)
      assert {:ok, ^state} = Work.touch(:semantics, subjects(state, [a, b, foreign_id]), state)
      nodes = NodeQueries.by_ids(NodeQueries.scoped(state), [a])
      assert {:ok, ^state} = Work.touch(:semantics, nodes, state)
      assert {:ok, %{semantics: 0}, ^other} = Work.pending(other)
      assert {:ok, %{tags: 0, intents: 0, semantics: 2}, ^state} = Work.pending(state)
      assert {:ok, true, ^state} = Work.work_available?(:semantics, state)
      assert {:ok, [one], ^state} = Work.claim_work(:semantics, 1, state)
      assert {:ok, ^state} = Work.release_work(one, state)
      assert {:ok, [two], ^state} = Work.claim_work(:semantics, 2, state)
      assert one.id != two.id
      assert %{one.id => one.revision, two.id => two.revision} == %{a => 2, b => 1}
      assert {:ok, false, ^state} = Work.work_available?(:semantics, state)
      assert {:ok, %{semantics: 2}, ^state} = Work.pending(state)
    end)
  end

  test "expired_token_cannot_clear_reclaimed_work", %{state: state} do
    id =
      Sandbox.unboxed_run(state.repo, fn ->
        id = insert_subject(state)
        assert {:ok, ^state} = Work.touch(:semantics, subjects(state, [id]), state)
        id
      end)

    parent = self()

    contenders =
      for _ <- 1..2 do
        Task.async(fn ->
          Sandbox.unboxed_run(state.repo, fn ->
            send(parent, {:ready, self()})

            receive do
              :claim -> Work.claim_work(:semantics, 1, state)
            end
          end)
        end)
      end

    for %{pid: pid} <- contenders, do: assert_receive({:ready, ^pid}, 5_000)
    Enum.each(contenders, &send(&1.pid, :claim))
    results = Enum.map(contenders, &Task.await/1)
    assert [{:ok, [], ^state}, {:ok, [old], ^state}] = Enum.sort(results)
    assert old.id == id
    assert is_integer(old.leased_until)

    Sandbox.unboxed_run(state.repo, fn ->
      expire_lease(id, state)
      assert {:error, :stale} = Work.complete_work(old, state)
      assert {:error, :stale} = Work.release_work(old, state)
      assert {:ok, [current], ^state} = Work.claim_work(:semantics, 1, state)
      assert current.revision == old.revision
      assert current.lease_token != old.lease_token
      assert {:error, :stale} = Work.release_work(old, state)
      assert {:error, :stale} = Work.complete_work(old, state)
      assert {:ok, false, ^state} = Work.work_available?(:semantics, state)
      assert {:ok, ^state} = Work.touch(:semantics, subjects(state, [id]), state)
      assert {:error, :stale} = Work.complete_work(current, state)
      assert {:ok, [new], ^state} = Work.claim_work(:semantics, 1, state)
      assert new.revision == old.revision + 1
      state.repo.delete_all(from n in NodeQueries.scoped(state), where: n.id == ^id)
      assert {:error, :stale} = Work.complete_work(new, state)
      assert {:ok, %{semantics: 0}, ^state} = Work.pending(state)
    end)
  end

  test "only a rejection with current prompt evidence records a digest", %{state: state} do
    Sandbox.unboxed_run(state.repo, fn ->
      fact = insert_subject(state)

      tag =
        insert_node(state,
          id: Ecto.UUID.generate(),
          type: "tag",
          embedding: nil,
          data: %{"label" => "alpha"},
          tenant_id: state.tenant_id,
          repo_id: state.repo_id
        ).id

      {a, b} = Enum.min_max([tag, fact])

      state.repo.insert_all("#{state.prefix}edges", [
        %{
          tenant_id: state.tenant_id,
          repo_id: state.repo_id,
          node_a: a,
          node_b: b,
          type: "membership"
        }
      ])

      state.repo.insert_all("#{state.prefix}tag_keys", [
        %{
          tenant_id: state.tenant_id,
          repo_id: state.repo_id,
          node_id: tag,
          kind: "label",
          value: "alpha",
          audience_key: :erlang.term_to_binary(:repo)
        }
      ])

      affected =
        from k in "#{state.prefix}tag_keys",
          join: e in ^"#{state.prefix}edges",
          on: e.tenant_id == k.tenant_id and e.repo_id == k.repo_id,
          where:
            k.tenant_id == ^state.tenant_id and k.repo_id == ^state.repo_id and k.value == "alpha" and
              e.type == "membership",
          where:
            (e.node_a == k.node_id and e.node_b == ^fact) or
              (e.node_b == k.node_id and e.node_a == ^fact),
          select: k.node_id

      assert {:ok, ^state} = Work.touch(:tags, affected, state)
      assert {:ok, [%{id: ^tag} = item], ^state} = Work.claim_work(:tags, 1, state)
      digest = :crypto.hash(:sha256, "rejected")
      rejection = %{item | negative_digest: digest, dependencies: %{fact => 0, tag => 1}}

      task =
        Task.async(fn ->
          Sandbox.unboxed_run(state.repo, fn ->
            Work.touch(:semantics, subjects(state, [fact]), state)
          end)
        end)

      assert {:ok, ^state} = Task.await(task)
      assert {:error, :stale} = Work.complete_work(rejection, state)
      assert is_nil(node_digest(tag, state))
      assert {:ok, %{tags: 1}, ^state} = Work.pending(state)
      current = %{rejection | dependencies: %{fact => 1, tag => 1}}
      assert {:ok, ^state} = Work.complete_work(current, state)
      assert node_digest(tag, state) == digest
      assert {:ok, %{tags: 0, semantics: 1}, ^state} = Work.pending(state)
      assert {:ok, ^state} = Work.touch(:tags, affected, state)
      assert is_nil(node_digest(tag, state))
    end)
  end

  test "nested stale acknowledgement rolls back earlier writes", %{state: state} do
    Sandbox.unboxed_run(state.repo, fn ->
      id = insert_subject(state)
      assert {:ok, ^state} = Work.touch(:semantics, subjects(state, [id]), state)
      assert {:ok, [item], ^state} = Work.claim_work(:semantics, 1, state)
      assert {:error, :transaction_required} = Work.validate(item, state)

      assert {:error, :stale} =
               Work.transaction(state, fn ->
                 assert {:ok, ^state} = Work.validate(item, state)
                 assert {:ok, ^state} = Work.touch(:semantics, subjects(state, [id]), state)
                 Work.complete_work(item, state)
               end)

      assert {:ok, ^state} = Work.complete_work(item, state)
      assert {:ok, %{semantics: 0}, ^state} = Work.pending(state)
    end)
  end

  test "contending claims skip a locked Postgres row or report a busy SQLite writer", %{
    state: state
  } do
    Sandbox.unboxed_run(state.repo, fn ->
      ids = [insert_subject(state), insert_subject(state)]
      assert {:ok, ^state} = Work.touch(:semantics, subjects(state, ids), state)
      assert {:ok, ^state} = Work.transaction(state, fn -> check_contention(state) end)
      assert {:ok, true, ^state} = Work.work_available?(:semantics, state)
    end)
  end

  defp check_contention(%{adapter: Adapter.Postgres} = state) do
    first =
      state.repo.one!(
        from w in "#{state.prefix}maintenance_work",
          where: w.tenant_id == ^state.tenant_id and w.repo_id == ^state.repo_id,
          order_by: [w.available_at, w.node_id],
          limit: 1,
          lock: "FOR UPDATE",
          select: w.node_id
      )

    task =
      Task.async(fn ->
        Sandbox.unboxed_run(state.repo, fn ->
          result = Work.claim_work(:semantics, 1, state)
          {result, Work.work_available?(:semantics, state)}
        end)
      end)

    assert {{:ok, [claimed], ^state}, {:ok, false, ^state}} = Task.await(task)
    refute claimed.id == first
    {:ok, state}
  end

  defp check_contention(%{adapter: Adapter.SQLite} = state) do
    # A separate pool has a short busy timeout and can reconnect after a failed BEGIN.
    repo = state.repo

    {:ok, pool} =
      repo.start_link(
        name: nil,
        pool: DBConnection.ConnectionPool,
        pool_size: 2,
        telemetry_prefix: [:maintenance_work_test],
        busy_timeout: 20
      )

    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:maintenance_work_test, :query],
        &__MODULE__.busy_attempt/4,
        self()
      )

    try do
      task =
        Task.async(fn ->
          repo.put_dynamic_repo(pool)
          Work.claim_work(:semantics, 1, state)
        end)

      assert {:error, %Exqlite.Error{message: "database is locked"}} = Task.await(task)
      assert_received :busy_begin
      assert_received :busy_begin
      refute_received :busy_begin
    after
      :telemetry.detach(handler)
      Supervisor.stop(pool)
    end

    {:ok, state}
  end

  @doc false
  def busy_attempt(
        _,
        _,
        %{result: {:error, %Exqlite.Error{statement: "BEGIN IMMEDIATE TRANSACTION"}}},
        parent
      ),
      do: send(parent, :busy_begin)

  def busy_attempt(_, _, _, _), do: :ok

  defp node_digest(id, state) do
    state.repo.one!(
      from r in "#{state.prefix}node_maintenance",
        where: r.node_id == ^id,
        select: r.negative_digest
    )
  end

  defp expire_lease(id, state) do
    q = from w in "#{state.prefix}maintenance_work", where: w.node_id == ^id

    q =
      case state.adapter do
        Adapter.Postgres ->
          from w in q,
            update: [set: [leased_until: fragment("clock_timestamp() - interval '1 second'")]]

        Adapter.SQLite ->
          from w in q,
            update: [
              set: [leased_until: fragment("strftime('%Y-%m-%dT%H:%M:%f000Z','now','-1 second')")]
            ]
      end

    assert {1, _} = state.repo.update_all(q, [])
  end

  defp subjects(state, ids) do
    from n in NodeQueries.base(state), where: n.id in ^ids, select: n.id
  end

  defp insert_subject(state) do
    insert_node(state,
      embedding: nil,
      id: Ecto.UUID.generate(),
      tenant_id: state.tenant_id,
      repo_id: state.repo_id
    ).id
  end
end
