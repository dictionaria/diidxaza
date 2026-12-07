
def test_valid(cldf_dataset, cldf_sqlite_database, cldf_logger):
    assert cldf_dataset.validate(log=cldf_logger)
    assert cldf_sqlite_database.query('select count(*) from mediatable')[0][0] == 8194
    assert cldf_sqlite_database.query('select count(*) from mediatable where cldf_id not in (select mediatable_cldf_id from sensetable_mediatable)')[0][0] == 190
    assert cldf_sqlite_database.query('select count(*) from mediatable where cldf_id not in (select mediatable_cldf_id from exampletable_mediatable)')[0][0] == 8004
