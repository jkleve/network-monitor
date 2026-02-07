# network-monitor

Monitors network connectivity and speed, logging outages and speed test results to CSV.

## Usage

```bash
python monitor.py
```

### Options

| Flag | Default | Description |
|------|---------|-------------|
| `--ping-interval` | 5 | Seconds between ping checks |
| `--speedtest-interval` | 300 | Seconds between speed tests |
| `--degraded-interval` | 60 | Seconds between speed tests when degraded |
| `--min-download` | 250 | Minimum download Mbps before flagging degraded |
| `--min-upload` | 50 | Minimum upload Mbps before flagging degraded |
| `--output-dir` | `.` | Directory for CSV output files |
| `--log-level` | `INFO` | Logging level |

## Running as a macOS service (launchd)

1. Edit [com.jesse.network-monitor.plist.example](com.jesse.network-monitor.plist.example), replacing `/path/to/network-monitor` with the absolute path to this repo.

2. Copy it into `~/Library/LaunchAgents/`:
   ```bash
   cp com.jesse.network-monitor.plist.example ~/Library/LaunchAgents/com.jesse.network-monitor.plist
   ```

3. Load the service:
   ```bash
   launchctl load ~/Library/LaunchAgents/com.jesse.network-monitor.plist
   ```

4. To stop:
   ```bash
   launchctl unload ~/Library/LaunchAgents/com.jesse.network-monitor.plist
   ```

The `network-monitor` wrapper script ensures the service shows up by name (instead of "python") in System Settings > Login Items.
