#!/usr/bin/env elixir

# Example usage script for Weatherman
# This demonstrates how to use the weather data downloader

Mix.install([{:weatherman, path: "."}])

defmodule WeathermanExample do
  @moduledoc """
  Example usage of the Weatherman application.
  """

  def run do
    IO.puts("=" <> String.duplicate("=", 70))
    IO.puts("Weatherman - Environment Canada Weather Data Downloader")
    IO.puts("=" <> String.duplicate("=", 70))
    IO.puts("")

    # Get date range from command line arguments or use defaults
    {start_date, end_date} = get_dates()

    IO.puts("Download Configuration:")
    IO.puts("  Start Date: #{start_date}")
    IO.puts("  End Date: #{end_date}")
    IO.puts("  Stations: #{Enum.join(Weatherman.Stations.all(), ", ")}")
    IO.puts("  Data Directory: /home/dj/climate/swob_data")
    IO.puts("")

    IO.puts("Starting download...")
    IO.puts("Note: Downloads will be saved to /home/dj/climate/swob_data/{station}/{date}/")
    IO.puts("      If interrupted, simply run again to resume from where it left off.")
    IO.puts("")

    case Weatherman.download(start_date, end_date) do
      {:ok, count} ->
        IO.puts("")
        IO.puts("✓ Download complete! Processed #{count} station-date combinations.")

      {:error, reason} ->
        IO.puts("")
        IO.puts("✗ Download failed: #{inspect(reason)}")
    end
  end

  defp get_dates do
    case System.argv() do
      [start_date, end_date] ->
        {start_date, end_date}

      _ ->
        # Default to a small date range for testing
        today = Date.utc_today()
        yesterday = Date.add(today, -1)
        {Date.to_string(yesterday), Date.to_string(today)}
    end
  end
end

WeathermanExample.run()
