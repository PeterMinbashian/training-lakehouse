from common.bronze_utils import clean_column_name, sanitize_columns, with_ingest_metadata


def test_clean_column_name():
    assert clean_column_name("Avg HR") == "avg_hr"
    assert clean_column_name("Max Run Cadence (spm)") == "max_run_cadence_spm"
    assert clean_column_name("_rescued_data") == "_rescued_data"


def test_csv_bronze_end_to_end(spark, tmp_path):
    csv = tmp_path / "Activities.csv"
    csv.write_text('Activity Type,Date,Distance,Avg HR\nRunning,2024-05-01 06:30:00,"12.01",141\n')

    df = with_ingest_metadata(spark.read.option("header", "true").csv(str(csv)), run_id="test")
    df = sanitize_columns(df)

    assert set(df.columns) >= {"activity_type", "avg_hr", "_source_file", "_ingested_at", "_ingest_run_id"}
    row = df.collect()[0]
    assert row.distance == "12.01"  # bronze keeps strings as received
    assert row._source_file.endswith("Activities.csv")

    # round-trips through Delta (proves column names are Delta-legal)
    out = str(tmp_path / "delta")
    df.write.format("delta").save(out)
    assert spark.read.format("delta").load(out).count() == 1
