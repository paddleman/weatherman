defmodule Weatherman.Coordinator do
  @moduledoc """
  Coordinates the download process across multiple stations and dates.
  Manages concurrent downloads and tracks progress for resumability.
  Each session runs independently with its own session_id.
  """
  use GenServer
  require Logger

  alias Weatherman.{Stations, DownloadState, Downloader, DownloaderSupervisor}

  @data_dir "/home/dj/climate/swob_data"
  @concurrent_workers 5

  # Client API

  def start_link(opts) do
    session_id = Keyword.fetch!(opts, :session_id)
    GenServer.start_link(__MODULE__, opts, name: via_tuple(session_id))
  end

  @doc """
  Start downloading weather data for the given date range.
  Dates should be Date structs or strings in "YYYY-MM-DD" format.
  """
  def download(session_id, start_date, end_date) do
    GenServer.call(via_tuple(session_id), {:download, start_date, end_date}, :infinity)
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    session_id = Keyword.fetch!(opts, :session_id)

    # Create base data directory
    File.mkdir_p!(@data_dir)

    # Create directories for all stations
    Enum.each(Stations.all(), fn station ->
      station_dir = Path.join(@data_dir, station)
      File.mkdir_p!(station_dir)
    end)

    {:ok, %{session_id: session_id}}
  end

  @impl true
  def handle_call({:download, start_date, end_date}, _from, state) do
    session_id = state.session_id
    start_date = parse_date(start_date)
    end_date = parse_date(end_date)

    Logger.info("[#{session_id}] Starting download from #{start_date} to #{end_date}")

    # Get all station-date combinations
    tasks = build_task_list(start_date, end_date)

    # Check if we should resume from a previous state
    {tasks_to_process, resume_info} = maybe_resume(session_id, tasks)

    if resume_info do
      Logger.info("[#{session_id}] Resuming download from station #{elem(resume_info, 0)}, date #{elem(resume_info, 1)}")
    end

    # Process downloads concurrently in chunks
    result = process_downloads(session_id, tasks_to_process)

    # Clear state when complete
    DownloadState.clear_state(session_id)

    {:reply, result, state}
  end

  # Private Functions

  defp via_tuple(session_id) do
    {:via, Registry, {Weatherman.Registry, {__MODULE__, session_id}}}
  end

  defp parse_date(%Date{} = date), do: date

  defp parse_date(date_string) when is_binary(date_string) do
    Date.from_iso8601!(date_string)
  end

  defp build_task_list(start_date, end_date) do
    stations = Stations.all()
    dates = Date.range(start_date, end_date) |> Enum.to_list()

    for station <- stations, date <- dates do
      {station, date}
    end
  end

  defp maybe_resume(session_id, tasks) do
    case DownloadState.get_state(session_id) do
      nil ->
        {tasks, nil}

      {resume_station, resume_date} ->
        # Find the position to resume from
        resume_index =
          Enum.find_index(tasks, fn {station, date} ->
            station == resume_station and date == resume_date
          end)

        case resume_index do
          nil ->
            {tasks, nil}

          index ->
            # Resume from the next task
            {Enum.drop(tasks, index + 1), {resume_station, resume_date}}
        end
    end
  end

  defp process_downloads(session_id, tasks) do
    total = length(tasks)
    Logger.info("[#{session_id}] Processing #{total} downloads with #{@concurrent_workers} concurrent workers")

    # Start worker pool
    workers = start_workers(session_id, @concurrent_workers)

    # Process tasks in chunks
    tasks
    |> Enum.chunk_every(@concurrent_workers)
    |> Enum.with_index()
    |> Enum.reduce({:ok, 0}, fn {chunk, chunk_index}, {:ok, completed} ->
      Logger.info("[#{session_id}] Processing chunk #{chunk_index + 1}, completed: #{completed}/#{total}")

      # Distribute work across workers
      chunk_results =
        Enum.zip(chunk, Enum.take(Stream.cycle(workers), length(chunk)))
        |> Enum.map(fn {{station, date}, worker} ->
          Task.async(fn ->
            # Update state before processing
            DownloadState.update_state(session_id, station, date)
            result = Downloader.download(worker, station, date)
            {station, date, result}
          end)
        end)
        |> Enum.map(&Task.await(&1, :infinity))

      # Check for errors
      errors =
        Enum.filter(chunk_results, fn {_station, _date, result} ->
          match?({:error, _}, result)
        end)

      if Enum.empty?(errors) do
        {:ok, completed + length(chunk)}
      else
        Logger.error("[#{session_id}] Errors encountered: #{inspect(errors)}")
        {:ok, completed + length(chunk)}
      end
    end)
    |> case do
      {:ok, completed} ->
        Logger.info("[#{session_id}] Download complete! Processed #{completed} station-date combinations")
        {:ok, completed}
    end
  end

  defp start_workers(session_id, count) do
    Enum.map(1..count, fn _ ->
      {:ok, pid} = DownloaderSupervisor.start_worker(session_id)
      pid
    end)
  end
end
