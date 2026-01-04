# Weatherman

A robust, concurrent weather data downloader for Environment Canada's SWOB-ML observation data.

## Features

- **Concurrent Downloads**: Downloads data for multiple stations and dates in parallel using GenServer workers
- **Resumable Downloads**: Automatically tracks progress and can resume from interruptions
- **Supervision Tree**: Uses OTP supervision for fault tolerance and automatic recovery
- **Directory Management**: Automatically creates and organizes files by station and date

## Installation

1. Clone the repository
2. Install dependencies:

```bash
mix deps.get
```

## Usage

Start the application and initiate a download:

```elixir
# Start the application
iex -S mix

# Download data for a date range
Weatherman.download("2026-01-01", "2026-01-05")
```

The downloaded files will be stored in `/home/dj/climate/swob_data/{station_code}/{date}/`

## Architecture

The application consists of several key components:

- **Weatherman.Stations**: Contains the list of weather station codes
- **Weatherman.DownloadState**: GenServer that tracks download progress for resumability
- **Weatherman.Downloader**: GenServer worker that downloads files for a specific station/date
- **Weatherman.DownloaderSupervisor**: Dynamic supervisor managing downloader workers
- **Weatherman.Coordinator**: Coordinates the entire download process with concurrent workers

## Resuming Interrupted Downloads

If the download is interrupted, simply run the same command again. The system will automatically detect where it left off and resume from that point.

## Configuration

- **Stations**: Edit `lib/weatherman/stations.ex` to add or remove weather stations
- **Concurrent Workers**: Adjust `@concurrent_workers` in `lib/weatherman/coordinator.ex` (default: 5)
- **Data Directory**: Modify `@data_dir` in `lib/weatherman/coordinator.ex` and `lib/weatherman/downloader.ex`

## License

This project is licensed under the MIT License.

