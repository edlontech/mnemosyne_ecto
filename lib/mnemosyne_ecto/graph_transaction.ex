defmodule MnemosyneEcto.GraphTransaction do
  @moduledoc false

  alias MnemosyneEcto.Adapter

  @doc "Serializes writes before resolving exact tag owners, even in an empty scope."
  @spec run(map(), (-> {:ok, result} | {:error, term()})) :: {:ok, result} | {:error, term()}
        when result: var
  def run(state, fun) do
    nested? = state.repo.in_transaction?()

    case transact(state, fun, nested?) do
      {:error, %{__struct__: Exqlite.Error, message: m}}
      when not nested? and m in ["Database busy", "Database is busy", "database is locked"] ->
        transact(state, fun, false)

      result ->
        result
    end
  end

  defp transact(state, fun, nested?) do
    opts = if state.adapter == Adapter.SQLite, do: [mode: :immediate], else: []

    state.repo.transact(
      fn ->
        lock(state, nested?)
        fun.()
      end,
      opts
    )
  rescue
    error in [DBConnection.ConnectionError, Postgrex.Error, Exqlite.Error] -> {:error, error}
  end

  defp lock(%{adapter: Adapter.Postgres} = state, _) do
    scope = JSON.encode!([state.prefix, state.tenant_id, state.repo_id])
    <<key::signed-64, _::binary>> = :crypto.hash(:sha256, scope)
    state.repo.query!("SELECT pg_advisory_xact_lock($1::bigint)", [key])
  end

  # An enclosing SQLite transaction may have been opened in deferred mode.
  defp lock(%{adapter: Adapter.SQLite} = state, true) do
    table = String.replace(state.prefix, "\"", "\"\"")
    state.repo.query!(~s(UPDATE "#{table}nodes" SET id = id WHERE 0))
  end

  defp lock(%{adapter: Adapter.SQLite}, false), do: :ok
end
