# Test script to download data for December 7, 2025
IO.puts("Starting weather data download test...")
IO.puts("Date: 2025-12-07")
IO.puts("")

result = Weatherman.download("2025-12-07", "2025-12-07")

IO.puts("")
IO.puts("Result: #{inspect(result)}")
IO.puts("")

# List any remaining sessions (should be none after download completes)
sessions = Weatherman.list_sessions()
IO.puts("Active sessions: #{inspect(sessions)}")
