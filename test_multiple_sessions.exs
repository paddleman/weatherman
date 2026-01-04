#!/usr/bin/env elixir

# Example of running multiple download sessions concurrently

IO.puts("=" <> String.duplicate("=", 70))
IO.puts("Weatherman - Multiple Concurrent Download Sessions Example")
IO.puts("=" <> String.duplicate("=", 70))
IO.puts("")

# Start three downloads for different dates in parallel
dates = [
  {"2025-12-07", "2025-12-07", "session_dec07"},
  {"2025-12-08", "2025-12-08", "session_dec08"},
  {"2025-12-09", "2025-12-09", "session_dec09"}
]

IO.puts("Starting #{length(dates)} concurrent download sessions...")
IO.puts("")

tasks =
  Enum.map(dates, fn {start_date, end_date, session_id} ->
    Task.async(fn ->
      IO.puts("[#{session_id}] Starting download for #{start_date}")
      result = Weatherman.download(start_date, end_date, session_id: session_id)
      IO.puts("[#{session_id}] Completed: #{inspect(result)}")
      {session_id, result}
    end)
  end)

# Wait for all downloads to complete
results = Task.await_many(tasks, :infinity)

IO.puts("")
IO.puts("All downloads completed!")
IO.puts("Results:")
Enum.each(results, fn {session_id, result} ->
  IO.puts("  #{session_id}: #{inspect(result)}")
end)

IO.puts("")
IO.puts("Active sessions: #{inspect(Weatherman.list_sessions())}")
