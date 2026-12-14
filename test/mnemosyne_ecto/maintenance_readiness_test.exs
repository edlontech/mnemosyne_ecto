defmodule MnemosyneEcto.MaintenanceReadinessTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias Mnemosyne.Errors.Framework.StorageError
  alias Mnemosyne.MaintenanceBackend
  alias MnemosyneEcto.Backend
  alias MnemosyneEcto.Migrations

  defmodule OldSchema do
    use Ecto.Migration
    def up, do: Migrations.up(version: 2, embedding_dimensions: 3, prefix: "workold_")
  end

  test "unverified scopes reject batches and recall accounting", %{state: state, repo: repo} do
    assert MaintenanceBackend.execution(Backend) == :caller
    assert {:ok, %{tags: 0, intents: 0, semantics: 0}, ^state} = Backend.pending(state)

    repo.insert_all("mnemosyne_maintenance_backfill", [
      %{tenant_id: state.tenant_id, repo_id: state.repo_id, phase: "verify"}
    ])

    assert {:error, %StorageError{reason: :backfill_incomplete}} = Backend.pending(state)

    assert {:error, %StorageError{reason: :backfill_incomplete}} =
             Backend.claim_work(:tags, 1, state)

    assert {:error, %StorageError{reason: :backfill_incomplete}} =
             Backend.record_access(["id"], DateTime.utc_now(), state)

    Ecto.Migrator.up(repo, 31_000_000_000_002, OldSchema, log: false, migration_lock: false)
    assert {:error, %StorageError{}} = Backend.pending(%{state | prefix: "workold_"})
  end
end
