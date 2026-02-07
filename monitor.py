#!/usr/bin/env python3
"""Network monitor that logs connection outages and speed test results to CSV."""

import argparse
import asyncio
import csv
import enum
import logging
import os
import platform
import signal
import subprocess
import sys
from datetime import datetime

logger = logging.getLogger("network-monitor")

PING_HOSTS = ["8.8.8.8", "1.1.1.1", "google.com"]


class NetworkState(enum.Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    DOWN = "down"


# ---------------------------------------------------------------------------
# Blocking I/O helpers (run in thread pool via executor)
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# CSV helpers
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Core monitor
# ---------------------------------------------------------------------------


class NetworkMonitor:
    """Manages network monitoring tasks based on current network state.

    Acts as the high-level manager: it owns a set of asyncio tasks and
    creates, cancels, or reschedules them whenever the network state changes.
    All coordination happens on the single event-loop thread; blocking I/O
    (ping, speedtest) is pushed to a thread-pool executor.
    """

    def __init__(self, args):
        self.args = args
        self.state = NetworkState.HEALTHY
        self.outage_start = None
        self.session_start = datetime.now()

        # Stats
        self.total_outages = 0
        self.total_downtime = 0.0
        self.total_speedtests = 0
        self.total_degraded = 0

        # File paths
        self.outage_file = os.path.join(args.output_dir, "outages.csv")
        self.speedtest_file = os.path.join(args.output_dir, "speedtests.csv")

        # Task references
        self._ping_task = None
        self._speedtest_scheduler = None
        self._current_speedtest = None

    # -- lifecycle -----------------------------------------------------------

    async def run(self):
        """Start monitoring tasks and wait for a shutdown signal."""
        ensure_csv(self.outage_file, ["time_down", "time_up", "duration_seconds"])
        ensure_csv(self.speedtest_file, ["timestamp", "download_mbps", "upload_mbps", "ping_ms", "status"])

        logger.info("Network Monitor started")
        logger.info("Ping interval: %ds | Speed test interval: %ds",
                     self.args.ping_interval, self.args.speedtest_interval)
        logger.info("Min download: %s Mbps | Min upload: %s Mbps",
                     self.args.min_download, self.args.min_upload)
        logger.info("Logging to: %s", os.path.abspath(self.args.output_dir))
        logger.info("Press Ctrl+C to stop")

        loop = asyncio.get_running_loop()
        stop = loop.create_future()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda: stop.done() or stop.set_result(None))

        # Launch recurring tasks
        self._ping_task = asyncio.create_task(self._ping_loop())
        self._schedule_speedtests(self.args.speedtest_interval)
        # Run first speed test immediately
        self._current_speedtest = asyncio.create_task(self._do_speedtest())

        await stop
        await self._shutdown()

    async def _shutdown(self):
        """Cancel all tasks and finalize any in-progress outage."""
        tasks = [self._ping_task, self._speedtest_scheduler, self._current_speedtest]
        for task in tasks:
            if task and not task.done():
                task.cancel()
        await asyncio.gather(*[t for t in tasks if t], return_exceptions=True)

        if self.state == NetworkState.DOWN and self.outage_start:
            outage_end = datetime.now()
            duration = (outage_end - self.outage_start).total_seconds()
            log_outage(self.outage_file, self.outage_start, outage_end, duration)
            self.total_outages += 1
            self.total_downtime += duration

        self._print_summary()

    # -- task management -----------------------------------------------------

    def _schedule_speedtests(self, interval):
        """(Re)start the speed test scheduler with *interval* seconds."""
        if self._speedtest_scheduler and not self._speedtest_scheduler.done():
            self._speedtest_scheduler.cancel()
        self._speedtest_scheduler = asyncio.create_task(self._speedtest_loop(interval))

    def _on_state_change(self, old, new):
        """React to state transitions by adjusting scheduled tasks."""
        logger.debug("State: %s -> %s", old.value, new.value)

        if new == NetworkState.DOWN:
            # Suspend speed tests while the connection is down
            if self._speedtest_scheduler and not self._speedtest_scheduler.done():
                self._speedtest_scheduler.cancel()
                self._speedtest_scheduler = None

        elif old == NetworkState.DOWN:
            # Back online — restart scheduler and run an immediate test
            interval = (self.args.degraded_interval
                        if new == NetworkState.DEGRADED
                        else self.args.speedtest_interval)
            self._schedule_speedtests(interval)
            self._current_speedtest = asyncio.create_task(self._do_speedtest())

        elif new == NetworkState.DEGRADED:
            self._schedule_speedtests(self.args.degraded_interval)

        elif new == NetworkState.HEALTHY:
            self._schedule_speedtests(self.args.speedtest_interval)

    # -- recurring tasks -----------------------------------------------------

    async def _ping_loop(self):
        """Check connectivity every *ping_interval* seconds."""
        while True:
            connected = await self._check_connection()
            old_state = self.state

            if connected and self.state == NetworkState.DOWN:
                self._handle_restore()
            elif not connected and self.state != NetworkState.DOWN:
                self._handle_down()
            elif connected:
                logger.debug("OK")

            if old_state != self.state:
                self._on_state_change(old_state, self.state)

            await asyncio.sleep(self.args.ping_interval)

    async def _speedtest_loop(self, interval):
        """Spawn a speed test task every *interval* seconds."""
        while True:
            await asyncio.sleep(interval)
            if self.state == NetworkState.DOWN:
                continue
            if self._current_speedtest and not self._current_speedtest.done():
                logger.debug("Speed test still running, skipping")
                continue
            self._current_speedtest = asyncio.create_task(self._do_speedtest())

    # -- one-shot tasks ------------------------------------------------------

    async def _check_connection(self):
        """Ping hosts via the thread-pool executor. Returns True if any respond."""
        loop = asyncio.get_running_loop()
        for host in PING_HOSTS:
            if await loop.run_in_executor(None, ping, host):
                return True
        return False

    async def _do_speedtest(self):
        """Run a speed test in the executor and process the result."""
        now = datetime.now()
        logger.info("Running speed test...")
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(None, run_speed_test)
        if result is None:
            return

        dl, ul, pg = result
        degraded = dl < self.args.min_download or ul < self.args.min_upload
        status = "degraded" if degraded else "ok"

        log_speedtest(self.speedtest_file, now, dl, ul, pg, status)
        self.total_speedtests += 1

        msg = "Speed: %.1f Mbps down / %.1f Mbps up / %.0fms ping"
        old_state = self.state

        if degraded:
            self.total_degraded += 1
            if self.state != NetworkState.DEGRADED:
                logger.warning(msg + " *** DEGRADED - increasing test frequency ***", dl, ul, pg)
            else:
                logger.warning(msg + " *** DEGRADED ***", dl, ul, pg)
            if self.state != NetworkState.DOWN:
                self.state = NetworkState.DEGRADED
        else:
            if self.state == NetworkState.DEGRADED:
                logger.info(msg + " (recovered, resuming normal test frequency)", dl, ul, pg)
            else:
                logger.info(msg, dl, ul, pg)
            if self.state != NetworkState.DOWN:
                self.state = NetworkState.HEALTHY

        if old_state != self.state:
            self._on_state_change(old_state, self.state)

    # -- state transitions ---------------------------------------------------

    def _handle_down(self):
        """Record the start of a connection outage."""
        self.outage_start = datetime.now()
        self.state = NetworkState.DOWN
        logger.warning("*** CONNECTION DOWN ***")

    def _handle_restore(self):
        """Log a completed outage and return to HEALTHY state."""
        outage_end = datetime.now()
        duration = (outage_end - self.outage_start).total_seconds()
        log_outage(self.outage_file, self.outage_start, outage_end, duration)
        self.total_outages += 1
        self.total_downtime += duration
        logger.info("CONNECTION RESTORED (was down for %s)", format_duration(duration))
        self.state = NetworkState.HEALTHY
        self.outage_start = None

    # -- reporting -----------------------------------------------------------

    def _print_summary(self):
        """Print session statistics."""
        session_duration = (datetime.now() - self.session_start).total_seconds()
        summary = [
            "",
            "=" * 50,
            "Session Summary",
            "=" * 50,
            f"  Duration:        {format_duration(session_duration)}",
            f"  Total outages:   {self.total_outages}",
            f"  Total downtime:  {format_duration(self.total_downtime)}",
        ]
        if session_duration > 0:
            uptime_pct = ((session_duration - self.total_downtime) / session_duration) * 100
            summary.append(f"  Uptime:          {uptime_pct:.2f}%")
        summary.extend([
            f"  Speed tests:     {self.total_speedtests}",
            f"  Degraded tests:  {self.total_degraded}",
            "=" * 50,
            f"  Logs: {os.path.abspath(self.outage_file)}",
            f"        {os.path.abspath(self.speedtest_file)}",
        ])
        logger.info("\n".join(summary))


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

    monitor = NetworkMonitor(args)
    asyncio.run(monitor.run())


if __name__ == "__main__":
    main()
