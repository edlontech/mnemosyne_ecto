defmodule MnemosyneEcto.TestRepo.Postgres.Migrations.IncrementalMaintenance do
  use Ecto.Migration

  def up do
    MnemosyneEcto.Migrations.up(version: 3)
    MnemosyneEcto.Migrations.up(version: 3, prefix: "integration_")
  end

  def down do
    MnemosyneEcto.Migrations.down(version: 3, prefix: "integration_")
    MnemosyneEcto.Migrations.down(version: 3)
  end
end
