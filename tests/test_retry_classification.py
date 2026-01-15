import psycopg2

from processor.retry import is_transient_db_error


def test_transient_db_error_true():
    assert is_transient_db_error(psycopg2.OperationalError("boom"))


def test_transient_db_error_false():
    assert not is_transient_db_error(ValueError("nope"))
