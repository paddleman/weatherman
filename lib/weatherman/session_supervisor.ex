defmodule Weatherman.SessionSupervisor do
  @moduledoc """
  Supervisor for a single download session.
  Each session has its own DownloadState, DownloaderSupervisor, and Coordinator.
  """
  use Supervisor

  def start_link(opts) do
    session_id = Keyword.fetch!(opts, :session_id)
    Supervisor.start_link(__MODULE__, opts, name: via_tuple(session_id))
  end

  @impl true
  def init(opts) do
    session_id = Keyword.fetch!(opts, :session_id)

    children = [
      {Weatherman.DownloadState, session_id: session_id},
      {Weatherman.DownloaderSupervisor, session_id: session_id},
      {Weatherman.Coordinator, session_id: session_id}
    ]

    Supervisor.init(children, strategy: :one_for_all)
  end

  defp via_tuple(session_id) do
    {:via, Registry, {Weatherman.Registry, {__MODULE__, session_id}}}
  end
end
