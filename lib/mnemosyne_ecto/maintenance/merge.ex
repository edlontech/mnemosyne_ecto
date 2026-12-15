defmodule MnemosyneEcto.Maintenance.Merge do
  @moduledoc """
  Commits a single policy decision against live rows. The claim is consumed
  before invalidation can replace it, in the same transaction as the transfer.
  """
  import Ecto.Query

  alias Mnemosyne.MaintenanceBackend
  alias Mnemosyne.NodeMetadata
  alias MnemosyneEcto.Audience
  alias MnemosyneEcto.Edges
  alias MnemosyneEcto.Maintenance.Invalidation
  alias MnemosyneEcto.Maintenance.Work
  alias MnemosyneEcto.Queries.MetadataQueries
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys

  @types %{tags: "tag", intents: "intent", semantics: "semantic"}
  @fields %{tags: [:label, :aliases], intents: [:description], semantics: [:proposition]}

  @doc "Merges the losing node into the survivor atomically, returning `{:error, :stale}` if the decision no longer applies."
  @spec commit_merge(MaintenanceBackend.item(), MaintenanceBackend.decision(), map()) ::
          MaintenanceBackend.write()
  def commit_merge(item, %{survivor: keep, loser: drop} = decision, state) do
    if keep != drop and is_map_key(item.dependencies, keep) and
         is_map_key(item.dependencies, drop) do
      Work.graph_transaction(state, fn -> transfer(item, decision, state) end)
    else
      {:error, :stale}
    end
  end

  defp transfer(item, %{survivor: keep, loser: drop} = decision, state) do
    with {:ok, _} <- Work.complete_work(item, state),
         {:ok, data, metadata} <- inputs(item, keep, drop, state),
         {:ok, _} <- Invalidation.changed([keep, drop], state),
         {:ok, _} <- Edges.transfer(drop, keep, state),
         updated = update_survivor(item.operation, data, decision, state),
         {:ok, _} <- reindex(item.operation, keep, drop, updated, state) do
      merge_metadata(keep, drop, metadata, state)
      {1, _} = state.repo.delete_all(NodeQueries.by_ids(NodeQueries.scoped(state), [drop]))
      Invalidation.changed([keep], state)
    end
  end

  # In a reverse tag prompt the subject need not be either endpoint.
  defp inputs(item, keep, drop, state) do
    ids = Enum.uniq([keep, drop, item.id])

    rows =
      from(n in NodeQueries.scoped(state),
        where: n.id in ^ids and n.type == ^Map.fetch!(@types, item.operation),
        select: {n.id, n.data}
      )
      |> state.repo.all()
      |> Map.new()

    query = from m in MetadataQueries.base(state), where: m.node_id in ^ids, order_by: m.node_id
    metadata = Map.new(state.repo.all(Work.lock_for(query, state, :update)), &{&1.node_id, &1})

    audiences =
      ids
      |> Enum.map(&(get_in(metadata, [&1, Access.key(:audience)]) || Audience.repo()))
      |> Enum.uniq()

    if map_size(rows) == length(ids) and match?([_], audiences),
      do: {:ok, rows[keep], metadata},
      else: {:error, :stale}
  end

  defp update_survivor(op, data, decision, state) do
    changes =
      Map.new(Map.take(decision, @fields[op]), fn {key, value} -> {Atom.to_string(key), value} end)

    data = Map.merge(data, changes)

    fields =
      case decision do
        %{embedding: embedding} ->
          [data: data, embedding: state.adapter.encode_embedding(embedding)]

        _ ->
          [data: data]
      end

    {1, _} =
      state.repo.update_all(NodeQueries.by_ids(NodeQueries.scoped(state), [decision.survivor]),
        set: fields
      )

    data
  end

  defp merge_metadata(keep, drop, rows, state) do
    if removed = rows[drop] do
      merged =
        if rows[keep],
          do: NodeMetadata.merge(metadata(rows[keep]), metadata(removed)),
          else: metadata(removed)

      row = merged |> Map.from_struct() |> Map.merge(%{node_id: keep, tenant_id: state.tenant_id})

      state.repo.insert_all(MetadataQueries.source(state), [row],
        conflict_target: [:tenant_id, :node_id],
        on_conflict:
          {:replace,
           [
             :custom,
             :access_count,
             :last_accessed_at,
             :created_at,
             :cumulative_reward,
             :reward_count
           ]}
      )

      state.repo.delete_all(MetadataQueries.by_node_ids(MetadataQueries.base(state), [drop]))
    end
  end

  # The audience stays encoded: it is only carried over, and both rows share it.
  defp metadata(row), do: struct(NodeMetadata, Map.from_struct(row))

  defp reindex(:tags, keep, drop, data, state) do
    with {:ok, _} <- TagKeys.reassign([drop], state) do
      TagKeys.index([%{id: keep, label: data["label"], aliases: data["aliases"]}], state)
    end
  end

  defp reindex(_, _, _, _, state), do: {:ok, state}
end
