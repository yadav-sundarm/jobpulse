class MissingCredentialsError(RuntimeError):
    """A source needs API credentials that are not configured."""


class RetryableHTTPError(RuntimeError):
    """Transient HTTP failure (429 / 5xx) that is worth retrying."""
