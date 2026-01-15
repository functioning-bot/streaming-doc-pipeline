import psycopg2

BACKOFF_SCHEDULE = [0.2, 0.5, 1.0, 2.0, 3.0]


def backoff_for_attempt(attempt: int) -> float:
    if attempt <= 0:
        return BACKOFF_SCHEDULE[0]
    if attempt > len(BACKOFF_SCHEDULE):
        return BACKOFF_SCHEDULE[-1]
    return BACKOFF_SCHEDULE[attempt - 1]


def is_transient_db_error(exc: Exception) -> bool:
    return isinstance(
        exc,
        (
            psycopg2.OperationalError,
            psycopg2.InterfaceError,
            psycopg2.errors.SerializationFailure,
            psycopg2.errors.DeadlockDetected,
            psycopg2.errors.ConnectionException,
        ),
    )
