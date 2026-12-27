import contextlib
import pathlib
import sqlite3


def test_valid(cldf_dataset, cldf_sqlite_database, cldf_logger):
    assert cldf_dataset.validate(log=cldf_logger)
    assert cldf_sqlite_database.query('select count(*) from mediatable')[0][0] == 8194
    assert cldf_sqlite_database.query('select count(*) from mediatable where cldf_id not in (select mediatable_cldf_id from sensetable_mediatable)')[0][0] == 190
    assert cldf_sqlite_database.query('select count(*) from mediatable where cldf_id not in (select mediatable_cldf_id from exampletable_mediatable)')[0][0] == 8004


def test_example_translations(cldf_dataset):
    source = pathlib.Path(__file__).resolve().parent / 'raw' / 'plantsdb-dictionaria-20190904.sqlite'
    with contextlib.closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as db:
        rows = db.execute(
            'SELECT ExampleID, SpaText, ZapPDLMAText FROM examples WHERE ZapAPText IS NOT NULL')
        expected = {eid: (spanish, diidxaza) for eid, spanish, diidxaza in rows}

    for row in cldf_dataset['ExampleTable']:
        eid = row['ID']
        spanish, diidxaza = expected.pop(eid)
        assert (row['alt_translation1'] or '').strip() == (spanish or '').strip(), eid
        assert (row['alt_translation2'] or '').strip() == (diidxaza or '').strip(), eid
    assert not expected
