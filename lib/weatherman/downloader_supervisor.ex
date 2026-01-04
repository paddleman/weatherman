defmodule Weatherman.DownloaderSupervisor do
  @moduledoc """
  Dynamic supervisor for managing downloader workers.
  Each session has its own supervisor.
  """
  use DynamicSupervisor

  def start_link(init_arg) do
    session_id = Keyword.fetch!(init_arg, :session_id)
    DynamicSupervisor.start_link(__MODULE__, init_arg, name: via_tuple(session_id))
  end

  @impl true
  def init(_init_arg) do
    DynamicSupervisor.init(strategy: :one_for_one, max_restarts: 10, max_seconds: 5)
  end

  @doc """
  Start a new downloader worker.
  """
  def start_worker(session_id) do
    child_spec = {Weatherman.Downloader, []}
    DynamicSupervisor.start_child(via_tuple(session_id), child_spec)
  end

  # Private Functions

  defp via_tuple(session_id) do
    {:via, Registry, {Weatherman.Registry, {__MODULE__, session_id}}}
  end
end
