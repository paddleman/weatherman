defmodule Weatherman.DownloadState do
  @moduledoc """
  GenServer to track download progress and allow resuming from interruptions.
  Stores the current station and date being processed.
  Each session has its own state file based on session_id.
  """
  use GenServer
  require Logger

  @state_dir "/tmp/weatherman_states"

  # Client API

  def start_link(opts) do
    session_id = Keyword.fetch!(opts, :session_id)
    GenServer.start_link(__MODULE__, opts, name: via_tuple(session_id))
  end

  @doc """
  Get the current download state.
  Returns {station, date} tuple or nil if starting fresh.
  """
  def get_state(session_id) do
    GenServer.call(via_tuple(session_id), :get_state)
  end

  @doc """
  Update the current download position.
  """
  def update_state(session_id, station, date) do
    GenServer.cast(via_tuple(session_id), {:update_state, station, date})
  end

  @doc """
  Mark download as complete and clear the state.
  """
  def clear_state(session_id) do
    GenServer.cast(via_tuple(session_id), :clear_state)
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    session_id = Keyword.fetch!(opts, :session_id)
    File.mkdir_p!(@state_dir)
    state_file = state_file_path(session_id)
    download_state = load_state(state_file)
    Logger.info("DownloadState[#{session_id}] initialized with: #{inspect(download_state)}")
    {:ok, %{session_id: session_id, state_file: state_file, download_state: download_state}}
  end

  @impl true
  def handle_call(:get_state, _from, state) do
    {:reply, state.download_state, state}
  end

  @impl true
  def handle_cast({:update_state, station, date}, state) do
    new_download_state = {station, date}
    save_state(state.state_file, new_download_state)
    {:noreply, %{state | download_state: new_download_state}}
  end

  @impl true
  def handle_cast(:clear_state, state) do
    File.rm(state.state_file)
    {:noreply, %{state | download_state: nil}}
  end

  # Private Functions

  defp via_tuple(session_id) do
    {:via, Registry, {Weatherman.Registry, {__MODULE__, session_id}}}
  end

  defp state_file_path(session_id) do
    Path.join(@state_dir, "weatherman_state_#{session_id}.dat")
  end

  defp load_state(state_file) do
    case File.read(state_file) do
      {:ok, binary} ->
        :erlang.binary_to_term(binary)

      {:error, :enoent} ->
        nil

      {:error, reason} ->
        Logger.warning("Failed to load state: #{inspect(reason)}")
        nil
    end
  end

  defp save_state(state_file, state) do
    binary = :erlang.term_to_binary(state)
    File.write(state_file, binary)
  end
end
