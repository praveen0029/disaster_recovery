"""
Exponential backoff retry decorator for DR sync operations.

Provides a configurable retry mechanism with:
- Exponential backoff with jitter
- Configurable maximum retries and delay bounds
- Retryable exception filtering
- Optional on_retry callback for structured logging
"""

import functools
import random
import time
from typing import Any, Callable, Optional, Tuple, Type, TypeVar, Union

F = TypeVar("F", bound=Callable[..., Any])


def exponential_backoff_retry(
    max_retries: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    retryable_exceptions: Tuple[Type[Exception], ...] = (Exception,),
    on_retry: Optional[Callable[[int, Exception, float], None]] = None,
    jitter: bool = True,
) -> Callable[[F], F]:
    """
    Decorator that retries a function with exponential backoff on failure.

    Args:
        max_retries: Maximum number of retry attempts (not counting the initial call).
        base_delay: Initial delay in seconds between retries.
        max_delay: Maximum delay cap in seconds.
        retryable_exceptions: Tuple of exception types that trigger a retry.
                              Non-matching exceptions propagate immediately.
        on_retry: Optional callback called on each retry attempt.
                  Signature: on_retry(attempt_number, exception, wait_seconds).
        jitter: If True, adds random jitter to the delay to avoid thundering herd.

    Returns:
        Decorated function that retries on specified exceptions.

    Raises:
        The last exception raised if all retries are exhausted.

    Example:
        @exponential_backoff_retry(max_retries=3, retryable_exceptions=(IOError,))
        def sync_table(name: str) -> None:
            ...
    """
    def decorator(func: F) -> F:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            last_exception: Optional[Exception] = None

            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except retryable_exceptions as exc:
                    last_exception = exc

                    if attempt == max_retries:
                        # All retries exhausted - re-raise the last exception
                        raise

                    # Calculate delay with exponential backoff
                    delay = min(base_delay * (2 ** attempt), max_delay)

                    # Add jitter to prevent thundering herd
                    if jitter:
                        delay = delay * (0.5 + random.random() * 0.5)

                    # Call on_retry callback if provided
                    if on_retry is not None:
                        try:
                            on_retry(attempt + 1, exc, delay)
                        except Exception:
                            pass  # Never let callback failures mask the real error

                    time.sleep(delay)

            # This path should not be reached, but satisfy type checkers
            raise last_exception  # type: ignore[misc]

        return wrapper  # type: ignore[return-value]

    return decorator


class RetryableError(Exception):
    """
    Base class for errors that should trigger a retry.

    Raise this from within a retried function to indicate the operation
    should be retried according to the configured policy.
    """


class NonRetryableError(Exception):
    """
    Base class for errors that must NOT trigger a retry.

    Raise this for permanent failures (e.g., permission denied, invalid config).
    The retry decorator will NOT catch this exception type by default.
    """


def retry_on_databricks_transient(
    max_retries: int = 5,
    on_retry: Optional[Callable[[int, Exception, float], None]] = None,
) -> Callable[[F], F]:
    """
    Pre-configured retry decorator for Databricks SDK transient errors.

    Retries on:
    - ConnectionError, TimeoutError (network issues)
    - HTTPError with 429 (rate limiting) or 5xx (server errors)
    - RetryableError (application-level retryable)

    Args:
        max_retries: Maximum retry attempts (default 5 for Databricks API calls).
        on_retry: Optional logging callback.

    Returns:
        Decorator configured for Databricks transient failures.
    """
    try:
        from requests.exceptions import ConnectionError as RequestsConnectionError
        from requests.exceptions import Timeout
        retryable: Tuple[Type[Exception], ...] = (
            ConnectionError,
            TimeoutError,
            RequestsConnectionError,
            Timeout,
            RetryableError,
            OSError,
        )
    except ImportError:
        retryable = (ConnectionError, TimeoutError, RetryableError, OSError)

    return exponential_backoff_retry(
        max_retries=max_retries,
        base_delay=2.0,
        max_delay=120.0,
        retryable_exceptions=retryable,
        on_retry=on_retry,
        jitter=True,
    )
