#!/usr/bin/env python3
"""Network monitor that logs connection outages and speed test results to CSV."""

import argparse
import csv
import logging
import os
import platform
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta

logger = logging.getLogger("network-monitor")

PING_HOSTS = ["8.8.8.8", "1.1.1.1", "google.com"]


def ping(host, timeout=3):
    """Ping a host. Returns True if reachable."""
    param = "-n" if platform.system().lower() == "windows" else "-c"
    timeout_param = "-w" if platform.system().lower() == "windows" else "-W"
    try:
        result = subprocess.run(
            ["ping", param, "1", timeout_param, str(timeout), host],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout + 2,
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, FileNotFoundError):
        return False


def check_connection():
    """Check connection by pinging multiple hosts. Returns True if ANY host responds."""
    for host in PING_HOSTS:
        if ping(host):
            return True
    return False


def run_speed_test():
    """Run a speed test. Returns (download_mbps, upload_mbps, ping_ms) or None on failure."""
    try:
        import speedtest

        st = speedtest.Speedtest()
        st.get_best_server()
        st.download()
        st.upload()
        results = st.results.dict()
        download_mbps = results["download"] / 1_000_000
        upload_mbps = results["upload"] / 1_000_000
        ping_ms = results["ping"]
        return download_mbps, upload_mbps, ping_ms
    except Exception as e:
        logger.error("Speed test failed: %s", e)
        return None


def ensure_csv(filepath, headers):
    """Create CSV file with headers if it doesn't exist."""
    if not os.path.exists(filepath):
        with open(filepath, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(headers)


def log_outage(filepath, time_down, time_up, duration_seconds):
    """Append an outage record to the CSV."""
    with open(filepath, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            time_down.isoformat(),
            time_up.isoformat(),
            f"{duration_seconds:.1f}",
        ])


def log_speedtest(filepath, timestamp, download, upload, ping_ms, status):
    """Append a speed test record to the CSV."""
    with open(filepath, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            timestamp.isoformat(),
            f"{download:.2f}",
            f"{upload:.2f}",
            f"{ping_ms:.1f}",
            status,
        ])


def format_duration(seconds):
    """Format seconds into a human-readable string."""
    if seconds < 60:
        return f"{seconds:.0f}s"
    elif seconds < 3600:
        m, s = divmod(seconds, 60)
        return f"{int(m)}m {int(s)}s"
    else:
        h, rem = divmod(seconds, 3600)
        m, s = divmod(rem, 60)
        return f"{int(h)}h {int(m)}m {int(s)}s"


def main():
    parser = argparse.ArgumentParser(description="Monitor network connectivity and speed")
    parser.add_argument("--ping-interval", type=int, default=5,
                        help="Seconds between ping checks (default: 5)")
    parser.add_argument("--speedtest-interval", type=int, default=300,
                        help="Seconds between speed tests (default: 300 = 5min)")
    parser.add_argument("--degraded-interval", type=int, default=60,
                        help="Seconds between speed tests when degraded (default: 60)")
    parser.add_argument("--min-download", type=float, default=250.0,
                        help="Minimum download Mbps before flagging degraded (default: 250)")
    parser.add_argument("--min-upload", type=float, default=50.0,
                        help="Minimum upload Mbps before flagging degraded (default: 50)")
    parser.add_argument("--output-dir", type=str, default=".",
                        help="Directory for CSV output files (default: current directory)")
    parser.add_argument("--log-level", type=str, default="INFO",
                        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
                        help="Logging level (default: INFO)")
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="[%(asctime)s] %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )

    outage_file = os.path.join(args.output_dir, "outages.csv")
    speedtest_file = os.path.join(args.output_dir, "speedtests.csv")

    ensure_csv(outage_file, ["time_down", "time_up", "duration_seconds"])
    ensure_csv(speedtest_file, ["timestamp", "download_mbps", "upload_mbps", "ping_ms", "status"])

    # Session stats
    session_start = datetime.now()
    total_outages = 0
    total_downtime = 0.0
    total_speedtests = 0
    total_degraded = 0

    # State
    is_down = False
    is_degraded = False
    outage_start = None
    last_speedtest = 0  # epoch, so first speed test runs immediately
    running = True
    speedtest_lock = threading.Lock()

    def handle_signal(sig, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    logger.info("Network Monitor started")
    logger.info("Ping interval: %ds | Speed test interval: %ds", args.ping_interval, args.speedtest_interval)
    logger.info("Min download: %s Mbps | Min upload: %s Mbps", args.min_download, args.min_upload)
    logger.info("Logging to: %s", os.path.abspath(args.output_dir))
    logger.info("Press Ctrl+C to stop")

    def do_speedtest():
        nonlocal total_speedtests, total_degraded, is_degraded
        now = datetime.now()
        logger.info("Running speed test...")
        result = run_speed_test()
        if result:
            dl, ul, pg = result
            status = "ok"
            if dl < args.min_download or ul < args.min_upload:
                status = "degraded"
                with speedtest_lock:
                    total_degraded += 1
            log_speedtest(speedtest_file, now, dl, ul, pg, status)
            with speedtest_lock:
                total_speedtests += 1
            msg = "Speed: %.1f Mbps down / %.1f Mbps up / %.0fms ping"
            if status == "degraded":
                if not is_degraded:
                    logger.warning(msg + " *** DEGRADED - increasing test frequency ***", dl, ul, pg)
                else:
                    logger.warning(msg + " *** DEGRADED ***", dl, ul, pg)
                is_degraded = True
            else:
                if is_degraded:
                    logger.info(msg + " (recovered, resuming normal test frequency)", dl, ul, pg)
                    is_degraded = False
                else:
                    logger.info(msg, dl, ul, pg)

    while running:
        now = datetime.now()
        connected = check_connection()

        if connected and is_down:
            # Connection restored
            outage_end = now
            duration = (outage_end - outage_start).total_seconds()
            log_outage(outage_file, outage_start, outage_end, duration)
            total_outages += 1
            total_downtime += duration
            logger.info("CONNECTION RESTORED (was down for %s)", format_duration(duration))
            is_down = False
            outage_start = None

        elif not connected and not is_down:
            # Connection dropped
            outage_start = now
            is_down = True
            logger.warning("*** CONNECTION DOWN ***")

        elif connected and not is_down:
            logger.debug("OK")

        # Speed test (only when connected, run in a thread to not block ping checks)
        if connected and not is_down:
            interval = args.degraded_interval if is_degraded else args.speedtest_interval
            if time.time() - last_speedtest >= interval:
                last_speedtest = time.time()
                thread = threading.Thread(target=do_speedtest, daemon=True)
                thread.start()

        # Wait for next check
        for _ in range(args.ping_interval * 10):
            if not running:
                break
            time.sleep(0.1)

    # If we're still in an outage when stopping, log it
    if is_down and outage_start:
        outage_end = datetime.now()
        duration = (outage_end - outage_start).total_seconds()
        log_outage(outage_file, outage_start, outage_end, duration)
        total_outages += 1
        total_downtime += duration

    # Print summary
    session_duration = (datetime.now() - session_start).total_seconds()
    summary = [
        "",
        "=" * 50,
        "Session Summary",
        "=" * 50,
        f"  Duration:        {format_duration(session_duration)}",
        f"  Total outages:   {total_outages}",
        f"  Total downtime:  {format_duration(total_downtime)}",
    ]
    if session_duration > 0:
        uptime_pct = ((session_duration - total_downtime) / session_duration) * 100
        summary.append(f"  Uptime:          {uptime_pct:.2f}%")
    summary.extend([
        f"  Speed tests:     {total_speedtests}",
        f"  Degraded tests:  {total_degraded}",
        "=" * 50,
        f"  Logs: {os.path.abspath(outage_file)}",
        f"        {os.path.abspath(speedtest_file)}",
    ])
    logger.info("\n".join(summary))


if __name__ == "__main__":
    main()
