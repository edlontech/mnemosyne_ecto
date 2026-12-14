defmodule MnemosyneEcto.TagKeysTest do
  use MnemosyneEcto.DataCase, async: false, parameterize: MnemosyneEcto.DataCase.repos()

  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys

  @protected [{"acme", "eng"}]

  defp tag!(state, id, label, opts \\ []) do
    aliases = Keyword.get(opts, :aliases, [])

    insert_node(state, %{
      id: id,
      tenant_id: state.tenant_id,
      repo_id: state.repo_id,
      type: "tag",
      data: %{"label" => label, "aliases" => aliases},
      created_at: Keyword.get(opts, :created_at, ~U[2024-06-01 00:00:00.000000Z])
    })

    for i <- 1..Keyword.get(opts, :members, 0)//1 do
      member = "#{id}-member-#{i}"
      insert_node(state, %{id: member, tenant_id: state.tenant_id, repo_id: state.repo_id})
      [a, b] = Enum.sort([id, member])

      state.repo.insert_all("#{state.prefix}edges", [
        %{
          tenant_id: state.tenant_id,
          repo_id: state.repo_id,
          node_a: a,
          node_b: b,
          type: "membership"
        }
      ])
    end

    %{id: id, label: label, aliases: aliases}
  end

  defp audience!(state, id, audience) do
    encoded = audience && :erlang.term_to_binary(audience, [:deterministic])
    insert_node_metadata(state, %{tenant_id: state.tenant_id, node_id: id, audience: encoded})
  end

  defp owners(state, labels, audience) do
    assert {:ok, owners, ^state} = TagKeys.owners(labels, audience, state)
    owners
  end

  defp index!(state, tags), do: assert({:ok, ^state} = TagKeys.index(tags, state))

  defp keys(state, id) do
    from(k in "mnemosyne_tag_keys",
      where: k.tenant_id == ^state.tenant_id and k.node_id == ^id,
      select: {k.kind, k.value}
    )
    |> state.repo.all()
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Map.new(fn {kind, values} -> {kind, Enum.sort(values)} end)
  end

  defp delete_node!(state, id) do
    state |> NodeQueries.scoped() |> NodeQueries.by_ids([id]) |> state.repo.delete_all()
  end

  defp sources_queried(repo, fun) do
    ref = make_ref()
    test = self()
    event = repo.config()[:telemetry_prefix] ++ [:query]

    :telemetry.attach(
      ref,
      event,
      fn _event, _measurements, %{source: source}, _config -> send(test, {ref, source}) end,
      nil
    )

    try do
      fun.()
    after
      :telemetry.detach(ref)
    end

    Stream.repeatedly(fn -> receive do: ({^ref, source} -> source), after: (0 -> nil) end)
    |> Enum.take_while(& &1)
    |> Enum.uniq()
  end

  test "legacy_owner_is_deterministic", %{state: state} do
    fewer =
      tag!(state, "t-fewer", "ELIXIR", members: 1, created_at: ~U[2023-01-01 00:00:00.000000Z])

    newer =
      tag!(state, "t-newer", "elixir", members: 2, created_at: ~U[2024-01-02 00:00:00.000000Z])

    via_alias =
      tag!(state, "t-alias", "Erlang VM",
        aliases: ["Elixir"],
        members: 5,
        created_at: ~U[2020-01-01 00:00:00.000000Z]
      )

    older =
      tag!(state, "t-older", "Elixir", members: 2, created_at: ~U[2024-01-01 00:00:00.000000Z])

    secret =
      tag!(state, "t-secret", "elixir", members: 9, created_at: ~U[2019-01-01 00:00:00.000000Z])

    phoenix_b = tag!(state, "t-phx-b", "Phoenix")
    phoenix_a = tag!(state, "t-phx-a", "phoenix")

    insert_node_metadata(state, %{
      node_id: "t-newer",
      audience: :erlang.term_to_binary(:repo, minor_version: 1)
    })

    audience!(state, "t-fewer", nil)
    audience!(state, "t-secret", @protected)

    for {tag, owner} <- [
          {fewer, "t-fewer"},
          {newer, "t-newer"},
          {via_alias, "t-newer"},
          {older, "t-older"},
          {secret, "t-older"}
        ] do
      index!(state, [tag])
      assert owners(state, ["Elixir"], nil) == %{"elixir" => owner}
    end

    index!(state, [phoenix_b])
    index!(state, [phoenix_a])
    index!(state, [secret, older, via_alias, newer, fewer, phoenix_a, phoenix_b])

    public = %{"elixir" => "t-older", "erlang vm" => "t-alias", "phoenix" => "t-phx-a"}
    labels = ["elixir", "Erlang-VM", "PHOENIX", "unknown"]
    assert owners(state, labels, nil) == public
    assert owners(state, labels, :repo) == public
    assert owners(state, labels, @protected) == %{"elixir" => "t-secret"}
    assert owners(state, labels, [{"acme", "ops"}]) == %{}

    other_repo = %{state | repo_id: "r2"}
    other_tenant = %{state | tenant_id: "t2"}
    tag!(other_repo, "t-repo2", "elixir")
    tag!(other_tenant, "t-tenant2", "elixir")

    assert {:error, {:missing, ["t-repo2"]}} =
             TagKeys.index([%{id: "t-repo2", label: "elixir"}], state)

    index!(other_repo, [%{id: "t-repo2", label: "elixir", aliases: nil}])
    index!(other_tenant, [%{id: "t-tenant2", label: "elixir", aliases: []}])

    assert owners(other_repo, ["elixir"], nil) == %{"elixir" => "t-repo2"}
    assert owners(other_tenant, ["elixir"], nil) == %{"elixir" => "t-tenant2"}
    assert owners(state, ["elixir"], nil) == %{"elixir" => "t-older"}
  end

  test "reassignment_preserves_alternate_keys", %{state: state, repo: repo} do
    survivor = tag!(state, "k-survivor", "K8s", members: 3)
    loser = tag!(state, "k-loser", "Kubernetes", aliases: ["kube"], members: 1)
    docker = tag!(state, "d-owner", "Docker", members: 2)
    alternate = tag!(state, "d-alternate", "docker", members: 1)
    index!(state, [survivor, loser, docker, alternate])

    assert owners(state, ["k8s", "kubernetes", "kube", "docker"], nil) == %{
             "k8s" => "k-survivor",
             "kubernetes" => "k-loser",
             "kube" => "k-loser",
             "docker" => "d-owner"
           }

    merged = %{
      id: "k-survivor",
      label: "Kubernetes",
      aliases: ["K8s", "k8s", "KUBE", "kube", "kubernetes"]
    }

    for _replay <- 1..2 do
      assert {:ok, ^state} = TagKeys.reassign(["k-loser"], state)
      index!(state, [merged])
      delete_node!(state, "k-loser")
      assert {:ok, ^state} = TagKeys.reassign(["d-owner"], state)
      delete_node!(state, "d-owner")
    end

    survivor_keys = keys(state, "k-survivor")
    assert survivor_keys["label"] == ["kubernetes"]
    assert survivor_keys["alias"] == ["k8s", "kube"]
    assert survivor_keys["owner"] == ["k8s", "kube", "kubernetes"]
    assert keys(state, "k-loser") == %{}
    assert keys(state, "d-owner") == %{}
    assert keys(state, "d-alternate")["label"] == ["docker"]

    from(n in NodeQueries.scoped(state), where: n.type == "tag")
    |> repo.update_all(set: [data: %{"label" => "renamed", "aliases" => []}])

    queried =
      sources_queried(repo, fn ->
        assert owners(state, ["Kubernetes", "K8S", "kube", "Docker", "renamed"], nil) == %{
                 "kubernetes" => "k-survivor",
                 "k8s" => "k-survivor",
                 "kube" => "k-survivor",
                 "docker" => "d-alternate"
               }
      end)

    assert queried == ["mnemosyne_tag_keys"]

    index!(state, [%{id: "d-alternate", label: "Podman"}])
    assert owners(state, ["docker", "podman"], nil) == %{"podman" => "d-alternate"}
  end
end

defmodule MnemosyneEcto.TagKeysRaceTest do
  # SQLite serializes writers, so only PostgreSQL can commit an owner between an
  # election read and its write.
  use ExUnit.Case, async: false

  import MnemosyneEcto.Factory

  alias Ecto.Adapters.SQL.Sandbox
  alias MnemosyneEcto.Queries.NodeQueries
  alias MnemosyneEcto.TagKeys
  alias MnemosyneEcto.TestRepo.Postgres

  test "stale_election_cannot_erase_concurrent_owner" do
    unique = System.unique_integer([:positive, :monotonic])

    state = %{
      repo: Postgres,
      adapter: MnemosyneEcto.Adapter.for_repo(Postgres),
      tenant_id: "tag-keys-race-#{unique}",
      repo_id: "r1",
      prefix: "mnemosyne_"
    }

    [old, first, second] =
      for {id, label, aliases} <- [
            {"old", "Erlang", ["x"]},
            {"first", "x", []},
            {"second", "X", []}
          ] do
        id = "#{state.tenant_id}-#{id}"

        Sandbox.unboxed_run(Postgres, fn ->
          insert_node(state, %{
            id: id,
            tenant_id: state.tenant_id,
            repo_id: state.repo_id,
            type: "tag"
          })
        end)

        %{id: id, label: label, aliases: aliases}
      end

    try do
      assert {:ok, _} = Sandbox.unboxed_run(Postgres, fn -> TagKeys.index([old], state) end)

      parent = self()

      first_writer =
        Task.async(fn ->
          Sandbox.unboxed_run(Postgres, fn ->
            {:ok, waiter} =
              Postgres.transaction(fn ->
                {:ok, _} = TagKeys.index([first], state)
                send(parent, :first_indexed)
                receive do: ({:commit, waiter} -> waiter)
              end)

            send(waiter, :committed)
          end)
        end)

      assert_receive :first_indexed, 5_000

      second_writer =
        Task.async(fn ->
          me = self()
          handler = {__MODULE__, me}

          :telemetry.attach(
            handler,
            Postgres.config()[:telemetry_prefix] ++ [:query],
            fn _event, _measurements, metadata, _config ->
              if self() == me and metadata.query =~ "row_number" do
                send(first_writer.pid, {:commit, me})
                receive do: (:committed -> :ok)
              end
            end,
            nil
          )

          try do
            Sandbox.unboxed_run(Postgres, fn -> TagKeys.index([second], state) end)
          after
            :telemetry.detach(handler)
          end
        end)

      assert {:error, {:owner_conflict, ["x"]}} = Task.await(second_writer, 10_000)
      Task.await(first_writer, 10_000)

      assert {:ok, %{"x" => first_id}, _state} =
               Sandbox.unboxed_run(Postgres, fn -> TagKeys.owners(["x"], nil, state) end)

      assert first_id == first.id
    after
      Sandbox.unboxed_run(Postgres, fn ->
        ids = Enum.map([old, first, second], & &1.id)
        state |> NodeQueries.scoped() |> NodeQueries.by_ids(ids) |> Postgres.delete_all()
      end)
    end
  end
end
