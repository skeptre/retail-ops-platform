"""Errors the pipeline raises on purpose.

Database and library errors can carry hosts, IP addresses, SQL and even
passwords. Anything that is stored in the database, printed on the public run
page or sent over the API goes through safe_error(), which only lets our own
messages through.
"""


class PipelineError(ValueError):
    """An error we raise ourselves. Its message is written to be shown."""


def safe_error(exc: BaseException) -> str:
    """The text that is safe to store or show: our message, or just the type."""
    if isinstance(exc, PipelineError):
        return str(exc)
    return type(exc).__name__
