from ingest.download_data import EXPECTED_FILES, missing_files


def test_all_missing_when_dir_does_not_exist(tmp_path):
    assert missing_files(tmp_path / "nope") == EXPECTED_FILES


def test_nothing_missing_when_all_present(tmp_path):
    for name in EXPECTED_FILES:
        (tmp_path / name).write_text("id\n1\n")
    assert missing_files(tmp_path) == set()


def test_reports_only_the_absent_file(tmp_path):
    for name in EXPECTED_FILES - {"olist_orders_dataset.csv"}:
        (tmp_path / name).write_text("id\n1\n")
    (tmp_path / "unrelated.csv").write_text("x\n")
    assert missing_files(tmp_path) == {"olist_orders_dataset.csv"}
