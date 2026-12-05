from ghcn_revisions.cli import main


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
