from ingestion import load_to_duckdb


def test_get_latest_csv_picks_newest_file(tmp_path, monkeypatch):
    # tmp_path: an empty temporary folder pytest makes for this test
    # monkeypatch: temporarily changes a variable, then puts it back after the test
    monkeypatch.setattr(load_to_duckdb, "RAW_DIR", str(tmp_path))

    # two fake ingestion runs, an older one and a newer one
    (tmp_path / "census_state_20260101_120000.csv").write_text("a,b\n1,2\n")
    (tmp_path / "census_state_20260301_090000.csv").write_text("a,b\n1,2\n")

    latest = load_to_duckdb.get_latest_csv("census_state")

    assert latest.endswith("census_state_20260301_090000.csv")


def test_get_latest_csv_returns_none_when_folder_is_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(load_to_duckdb, "RAW_DIR", str(tmp_path))
    assert load_to_duckdb.get_latest_csv("census_state") is None


def test_get_latest_csv_ignores_other_prefixes(tmp_path, monkeypatch):
    monkeypatch.setattr(load_to_duckdb, "RAW_DIR", str(tmp_path))
    (tmp_path / "census_county_20260301_090000.csv").write_text("a,b\n1,2\n")
    # only a county file exists, so asking for state should find nothing
    assert load_to_duckdb.get_latest_csv("census_state") is None