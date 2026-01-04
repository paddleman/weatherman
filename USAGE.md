# Weatherman Usage Guide

## Quick Start

### Method 1: Interactive Shell (IEx)

Start the application in an interactive shell:

```bash
cd /home/dj/code/projects/apps/climate_apps/weatherman
iex -S mix
```

Then run downloads:

```elixir
# Download data for a specific date range
Weatherman.download("2026-01-01", "2026-01-05")

# Or use Date structs
start_date = ~D[2026-01-01]
end_date = ~D[2026-01-05]
Weatherman.download(start_date, end_date)
```

### Method 2: Command Line Script

Run the example script with custom dates:

```bash
cd /home/dj/code/projects/apps/climate_apps/weatherman
elixir example.exs 2026-01-01 2026-01-05
```

Or run without arguments to download data for yesterday and today:

```bash
elixir example.exs
```

## How It Works

### Station List

The application downloads data for these weather stations (edit `lib/weatherman/stations.ex` to customize):

- CYOW (Ottawa)
- CYUL (Montreal)
- CYYZ (Toronto)
- CYVR (Vancouver)
- CYYC (Calgary)
- CYWG (Winnipeg)
- CYQB (Quebec City)
- CYHZ (Halifax)
- CYEG (Edmonton)
- CYYT (St. John's)

### File Organization

Downloaded files are organized as:

```
/home/dj/climate/swob_data/
├── CYOW/
│   ├── 2026-01-01/
│   │   ├── file1.xml
│   │   ├── file2.xml
│   │   └── ...
│   ├── 2026-01-02/
│   └── ...
├── CYUL/
│   ├── 2026-01-01/
│   └── ...
└── ...
```

### Concurrent Processing

The application uses 5 concurrent workers by default to download data in parallel. This speeds up the download process significantly.

### Progress Tracking & Resumability

- Download progress is automatically saved to `/tmp/weatherman_state.dat`
- If the download is interrupted (Ctrl+C, network error, etc.), simply run the same command again
- The system will automatically resume from where it left off
- When complete, the progress state is cleared

## Monitoring Progress

In IEx, you can check the current state:

```elixir
# Check if there's a saved state (nil means no ongoing download)
Weatherman.DownloadState.get_state()
```

## Advanced Usage

### Adjusting Concurrent Workers

Edit `lib/weatherman/coordinator.ex` and change the `@concurrent_workers` attribute:

```elixir
@concurrent_workers 10  # Increase for faster downloads (if network allows)
```

### Adding/Removing Stations

Edit `lib/weatherman/stations.ex`:

```elixir
@stations [
  "CYOW",
  "CYUL",
  # Add more station codes here
  "CXXX"
]
```

### Changing Data Directory

Edit both `lib/weatherman/coordinator.ex` and `lib/weatherman/downloader.ex`, changing the `@data_dir` attribute:

```elixir
@data_dir "/your/custom/path"
```

## Troubleshooting

### Download Keeps Failing

Check the logs in IEx for error messages. Common issues:
- Network connectivity
- Invalid station codes
- Date format issues

### Files Not Downloading

The Environment Canada datamart structure may have changed. Check the URL pattern in `lib/weatherman/downloader.ex`.

### State File Issues

If you need to reset the state and start fresh:

```elixir
Weatherman.DownloadState.clear_state()
```

Or manually delete the state file:

```bash
rm /tmp/weatherman_state.dat
```

## Data Source

Data is downloaded from Environment Canada's datamart:
- Base URL: https://dd.weather.gc.ca/observations/swob-ml/
- Format: SWOB-ML (Standard Weather Observation - Markup Language) XML files
- Update frequency: Hourly observations

## Architecture

The application uses Elixir/OTP best practices:

1. **Application**: Starts the supervision tree on application boot
2. **Supervisor**: Manages child processes with restart strategies
3. **GenServers**: 
   - `DownloadState`: Tracks progress for resumability
   - `Downloader`: Worker processes that perform actual downloads
   - `Coordinator`: Orchestrates the download process
4. **Dynamic Supervisor**: Manages a pool of downloader workers
5. **Tasks**: Used for concurrent async operations

This architecture ensures fault tolerance - if a worker crashes, the supervisor will restart it automatically.
