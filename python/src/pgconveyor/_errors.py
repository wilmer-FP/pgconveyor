"""Exceptions raised by the client."""


class InvalidJob(ValueError):
    """The job was rejected before it reached the database."""


class MigrationError(RuntimeError):
    """The database does not match the migrations packaged with this version."""
