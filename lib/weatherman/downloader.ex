defmodule Weatherman.Downloader do
  @moduledoc """
  GenServer worker that downloads weather data files for a specific station and date.
  """
  use GenServer
  require Logger

  @base_url "https://dd.weather.gc.ca/"
  @data_dir "/home/dj/climate/swob_data"

  # Client API

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  @doc """
  Download files for a specific station and date.
  """
  def download(pid, station, date) do
    GenServer.call(pid, {:download, station, date}, :infinity)
  end

  # Server Callbacks

  @impl true
  def init(_opts) do
    {:ok, %{}}
  end

  @impl true
  def handle_call({:download, station, date}, _from, state) do
    result = do_download(station, date)
    {:reply, result, state}
  end

  # Private Functions

  defp do_download(station, date) do
    Logger.info("Downloading data for station #{station} on #{date}")

    station_dir = Path.join(@data_dir, station)
    date_dir = Path.join(station_dir, Date.to_string(date))

    # Create directories if they don't exist
    File.mkdir_p!(date_dir)

    # Construct the URL for the station and date
    # Format: https://dd.weather.gc.ca/{date}/WXO-DD/observations/swob-ml/{date}/{station}/
    date_str = Date.to_string(date) |> String.replace("-", "")
    url = "#{@base_url}#{date_str}/WXO-DD/observations/swob-ml/#{date_str}/#{station}/"

    case fetch_file_list(url) do
      {:ok, files} ->
        download_files(files, url, date_dir)
        {:ok, length(files)}

      {:error, reason} ->
        Logger.warning("Failed to fetch file list for #{station} on #{date}: #{inspect(reason)}")
        {:error, reason}
    end
  end

  defp fetch_file_list(url) do
    # Environment Canada datamart provides directory listings
    # We'll parse the HTML to get the XML file links
    case HTTPoison.get(url) do
      {:ok, %HTTPoison.Response{status_code: 200, body: body}} ->
        files = parse_directory_listing(body)
        {:ok, files}

      {:ok, %HTTPoison.Response{status_code: status_code}} ->
        {:error, {:http_error, status_code}}

      {:error, %HTTPoison.Error{reason: reason}} ->
        {:error, reason}
    end
  end

  defp parse_directory_listing(html) do
    # Extract XML file links from the HTML directory listing
    # This is a simple regex-based approach
    Regex.scan(~r/href="([^"]+\.xml)"/, html)
    |> Enum.map(fn [_, filename] -> filename end)
  end

  defp download_files(files, base_url, dest_dir) do
    Enum.each(files, fn filename ->
      file_url = base_url <> filename
      dest_path = Path.join(dest_dir, filename)

      # Skip if file already exists
      unless File.exists?(dest_path) do
        download_file(file_url, dest_path)
      end
    end)
  end

  defp download_file(url, dest_path) do
    case HTTPoison.get(url) do
      {:ok, %HTTPoison.Response{status_code: 200, body: body}} ->
        File.write!(dest_path, body)
        Logger.debug("Downloaded: #{dest_path}")
        :ok

      {:ok, %HTTPoison.Response{status_code: status_code}} ->
        Logger.warning("Failed to download #{url}: HTTP #{status_code}")
        {:error, {:http_error, status_code}}

      {:error, %HTTPoison.Error{reason: reason}} ->
        Logger.warning("Failed to download #{url}: #{inspect(reason)}")
        {:error, reason}
    end
  end
end
