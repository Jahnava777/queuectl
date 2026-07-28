"""Domain-specific exceptions for QueueCTL."""


class QueueCtlError(Exception):
    """Base exception for expected QueueCTL errors."""


class ValidationError(QueueCtlError):
    """Raised when user-provided data is invalid."""


class ConflictError(QueueCtlError):
    """Raised when an operation conflicts with existing state."""


class NotFoundError(QueueCtlError):
    """Raised when a requested resource does not exist."""
