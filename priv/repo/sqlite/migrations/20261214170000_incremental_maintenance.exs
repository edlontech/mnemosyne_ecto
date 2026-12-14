defmodule MnemosyneEcto.TestRepo.SQLite.Migrations.IncrementalMaintenance do
  use Ecto.Migration

  def up, do: MnemosyneEcto.Migrations.up(version: 3)
  def down, do: MnemosyneEcto.Migrations.down(version: 3)
end
