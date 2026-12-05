import subprocess
import sys

from conftest import rows

from ghcn_revisions.cli import main
from ghcn_revisions.partitions import Partition


def test_partitions_command_prints_one_line_per_partition(capsys):
    assert main(["partitions", "--years", "2024-2025", "--elements", "TMAX,PRCP"]) == 0
    out, err = capsys.readouterr()
    lines = out.strip().splitlines()
    assert len(lines) == 4
    assert lines[0] == "2024/PRCP\ts3://noaa-ghcn-pds/parquet/by_year/YEAR=2024/ELEMENT=PRCP/"
    assert "4 partitions" in err


def test_bad_input_exits_2_with_a_message(capsys):
    assert main(["partitions", "--elements", "SNOW"]) == 2
    assert "elements must be among" in capsys.readouterr().err


def test_capture_then_status(noaa, tmp_path, capsys):
    noaa.publish(Partition(2024, "TMAX"), rows(2024))
    args = [
        "--years",
        "2024",
        "--elements",
        "TMAX,TMIN",
        "--data-dir",
        str(tmp_path),
        "--retry-wait",
        "0",
        "--settle-minutes",
        "0",
    ]

    assert main(["capture", *args]) == 0
    out, err = capsys.readouterr()
    assert "2024/TMAX  baseline" in out
    assert "2024/TMIN  missing" in out
    assert "1 baseline, 1 missing" in err

    assert main(["status", "--data-dir", str(tmp_path)]) == 0
    status = capsys.readouterr().out
    assert "all checks: 1 baseline, 1 missing" in status or "all checks: 1 missing, 1 baseline" in status
    assert "2024/TMAX  baseline" in status


def test_capture_refuses_zero_retries(capsys, tmp_path):
    assert main(["capture", "--retries", "0", "--data-dir", str(tmp_path)]) == 2


def test_a_run_that_captured_nothing_exits_1(noaa, tmp_path, capsys):
    # No partitions exist at all: every check is 'missing', nothing was captured.
    args = ["--years", "2024", "--elements", "TMAX", "--data-dir", str(tmp_path), "--settle-minutes", "0"]

    assert main(["capture", *args]) == 1


def test_status_while_a_capture_holds_the_database(noaa, tmp_path, capsys):
    noaa.publish(Partition(2024, "TMAX"), rows(2024))
    main(
        [
            "capture",
            "--years",
            "2024",
            "--elements",
            "TMAX",
            "--data-dir",
            str(tmp_path),
            "--settle-minutes",
            "0",
        ]
    )
    capsys.readouterr()
    # A capture in another process holds the state database open for writing.
    holder = subprocess.Popen(
        [sys.executable, "-c", HOLD_DB, str(tmp_path / "state.duckdb")], stdout=subprocess.PIPE, text=True
    )
    try:
        assert holder.stdout.readline().strip() == "holding"
        assert main(["status", "--data-dir", str(tmp_path)]) == 0
        assert "a capture is running" in capsys.readouterr().out
    finally:
        holder.kill()
        holder.wait()


HOLD_DB = """
import sys, time, duckdb
db = duckdb.connect(sys.argv[1])
print("holding", flush=True)
time.sleep(60)
"""


def test_nightly_captures_publishes_and_reports(noaa, tmp_path, capsys):
    from conftest import put_stations, stations_for

    records = rows(2024)
    noaa.publish(Partition(2024, "TMAX"), records)
    put_stations(noaa.client, stations_for(records))
    args = ["--years", "2024", "--elements", "TMAX", "--data-dir", str(tmp_path), "--settle-minutes", "0"]

    assert main(["nightly", *args]) == 0
    out, err = capsys.readouterr()
    assert "2024/TMAX  baseline" in out
    assert "published v000001" in err

    assert main(["nightly", *args]) == 0  # nothing changed at NOAA: capture is a no-op and so is publish
    assert "nothing new to publish" in capsys.readouterr().err

    assert main(["changes", "--data-dir", str(tmp_path)]) == 0
    assert "v000001" in capsys.readouterr().out
    assert main(["status", "--data-dir", str(tmp_path)]) == 0
    assert "published: v000001" in capsys.readouterr().out
