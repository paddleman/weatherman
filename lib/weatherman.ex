defmodule Weatherman do
  @moduledoc """
  Weather data downloader for Environment Canada SWOB-ML data.

  Downloads weather observation XML files from the Environment Canada datamart
  for specified stations and date ranges.

  Supports multiple concurrent download sessions.
  """

  alias Weatherman.{SessionSupervisor, Coordinator}

  @doc """
  Download weather data for all stations in the specified date range.

  Creates a new download session that runs independently.
  Returns the session_id which can be used to track progress.

  ## Parameters

    * `start_date` - Start date as a Date struct or "YYYY-MM-DD" string
    * `end_date` - End date as a Date struct or "YYYY-MM-DD" string
    * `opts` - Optional keyword list with :session_id (defaults to timestamp)

  ## Examples

      iex> Weatherman.download("2026-01-01", "2026-01-03")
      {:ok, 30}

      # With custom session ID
      iex> Weatherman.download("2026-01-01", "2026-01-03", session_id: "my_download")
      {:ok, 30}

  """
  def download(start_date, end_date, opts \\ []) do
    session_id = Keyword.get(opts, :session_id, generate_session_id())

    # Start the session supervisor with all required processes
    case DynamicSupervisor.start_child(
           Weatherman.SessionsDynamicSupervisor,
           {SessionSupervisor, session_id: session_id}
         ) do
      {:ok, _pid} ->
        # Session started successfully, begin download
        result = Coordinator.download(session_id, start_date, end_date)

        # Clean up session after download completes
        stop_session(session_id)

        result

      {:error, {:already_started, _pid}} ->
        {:error, :session_already_exists}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Start a download session without blocking.
  Returns {:ok, session_id} immediately and runs download in background.

  ## Examples

      iex> {:ok, session_id} = Weatherman.download_async("2026-01-01", "2026-01-03")
      iex> Weatherman.session_status(session_id)
      :running

  """
  def download_async(start_date, end_date, opts \\ []) do
    session_id = Keyword.get(opts, :session_id, generate_session_id())

    case DynamicSupervisor.start_child(
           Weatherman.SessionsDynamicSupervisor,
           {SessionSupervisor, session_id: session_id}
         ) do
      {:ok, _pid} ->
        # Start download in background task
        Task.start(fn ->
          Coordinator.download(session_id, start_date, end_date)
          stop_session(session_id)
        end)

        {:ok, session_id}

      {:error, {:already_started, _pid}} ->
        {:error, :session_already_exists}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Stop a download session.
  """
  def stop_session(session_id) do
    case Registry.lookup(Weatherman.Registry, {SessionSupervisor, session_id}) do
      [{pid, _}] ->
        DynamicSupervisor.terminate_child(Weatherman.SessionsDynamicSupervisor, pid)

      [] ->
        {:error, :session_not_found}
    end
  end

  @doc """
  List all active download sessions.
  """
  def list_sessions do
    Registry.select(Weatherman.Registry, [
      {{{SessionSupervisor, :"$1"}, :_, :_}, [], [:"$1"]}
    ])
  end

  # Private functions

  defp generate_session_id do
    :os.system_time(:millisecond) |> to_string()
  end
end
