"""Reader parts that run without Spark. Reading is tested in tests/spark/test_file_reader.py."""

import pytest

from dpf.readers import FileReader, Reader, spark_read_path


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("file:/landing/a.csv", "file:/landing/a.csv"),
        ("file:/landing%20zone/a%20b.csv", "file:/landing zone/a b.csv"),
        ("file:/landing/x%25y.csv", "file:/landing/x%y.csv"),
        ("file:/landing/p+q%23r.csv", "file:/landing/p+q#r.csv"),
        ("file:/landing/a[1].csv", "file:/landing/a\\[1\\].csv"),
        ("file:/landing/b*.csv", "file:/landing/b\\*.csv"),
        ("file:/landing/c%7Bx%7D?.csv", "file:/landing/c\\{x\\}\\?.csv"),
        ("abfss://c@account.host/Files/ação.csv", "abfss://c@account.host/Files/ação.csv"),
    ],
)
def test_spark_read_path_decodes_and_escapes_glob_characters(path, expected):
    assert spark_read_path(path) == expected


def test_reader_is_extensible():
    assert issubclass(FileReader, Reader)
    with pytest.raises(TypeError):
        Reader()
