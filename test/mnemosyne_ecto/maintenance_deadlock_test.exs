defmodule MnemosyneEcto.MaintenanceDeadlockTest do
  # SQLite serializes writers, so only PostgreSQL can interleave row locks.
  use ExUnit.Case, async: false

  alias Ecto.Adapters.SQL.Sandbox
  alias Mnemosyne.Graph.Changeset
  alias Mnemosyne.Graph.Node.Tag
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TestRepo.Postgres

  @handlers [:node_locked, :revision_bumped]

  test "completing_work_cannot_deadlock_a_node_replacement" do
    id = "deadlock-#{System.unique_integer([:positive])}"
    {:ok, state} = Backend.init(repo: Postgres, tenant_id: id, repo_id: id)
    tag = %Tag{id: "#{id}-tag", label: "alpha", created_at: ~U[2024-01-01 00:00:00.000000Z]}
    parent = self()

    # Reports the first matching query of `pid`, then holds that process when asked to.
    probe = fn name, pid, pattern, hold? ->
      :telemetry.attach(
        {__MODULE__, name},
        Postgres.config()[:telemetry_prefix] ++ [:query],
        fn _event, _measurements, metadata, _config ->
          if self() == pid and metadata.query =~ pattern do
            send(parent, {name, pid})
            if hold?, do: receive(do: (:resume -> :ok))
          end
        end,
        nil
      )
    end

    try do
      item =
        Sandbox.unboxed_run(Postgres, fn ->
          assert {:ok, _} = Backend.apply_changeset(%Changeset{additions: [tag]}, state)
          assert {:ok, [item], _} = Backend.claim_work(:tags, 1, state)
          item
        end)

      completer =
        Task.async(fn ->
          probe.(:node_locked, self(), "FOR NO KEY UPDATE", true)
          Sandbox.unboxed_run(Postgres, fn -> Backend.complete_work(item, state) end)
        end)

      assert_receive {:node_locked, completer_pid}, 5_000

      writer =
        Task.async(fn ->
          probe.(:revision_bumped, self(), "node_maintenance", false)
          replacement = %Changeset{additions: [%{tag | label: "beta"}]}
          Sandbox.unboxed_run(Postgres, fn -> Backend.apply_changeset(replacement, state) end)
        end)

      # The writer either bumps the revision or is already waiting for the completer.
      receive do
        {:revision_bumped, _} -> :ok
      after
        500 -> :ok
      end

      send(completer_pid, :resume)

      assert [{:ok, _}, {:ok, _}] = Task.await_many([completer, writer], 15_000)
    after
      for name <- @handlers, do: :telemetry.detach({__MODULE__, name})
      Sandbox.unboxed_run(Postgres, fn -> Postgres.delete_all(NodeQueries.base(state)) end)
    end
  end
end
