import json
import logging
import random
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, Optional, Tuple

logger = logging.getLogger(__name__)

IDEMPOTENT_METHODS = frozenset({"GET", "HEAD"})
RETRYABLE_STATUS_CODES = frozenset({502, 503, 504})


class CircuitBreakerOpenException(Exception):
    pass


class CircuitBreaker:
    STATE_CLOSED = "CLOSED"
    STATE_OPEN = "OPEN"
    STATE_HALF_OPEN = "HALF_OPEN"

    def __init__(self, name: str, failure_threshold: int = 3, cooldown_seconds: float = 10.0):
        self.name = name
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.state = self.STATE_CLOSED
        self.failure_count = 0
        self.last_failure_time = 0.0
        self._probe_in_flight = False
        self.lock = threading.Lock()

    def acquire(self) -> Tuple[bool, bool]:
        """Return (allowed, is_half_open_probe)."""
        with self.lock:
            if self.state == self.STATE_CLOSED:
                return True, False
            if self.state == self.STATE_OPEN:
                if time.monotonic() - self.last_failure_time >= self.cooldown_seconds:
                    logger.info("CircuitBreaker [%s] OPEN -> HALF_OPEN", self.name)
                    self.state = self.STATE_HALF_OPEN
                    self._probe_in_flight = True
                    return True, True
                return False, False
            if self._probe_in_flight:
                return False, False
            self._probe_in_flight = True
            return True, True

    def allow_request(self) -> bool:
        allowed, _ = self.acquire()
        return allowed

    def record_success(self) -> None:
        with self.lock:
            if self.state != self.STATE_CLOSED:
                logger.info("CircuitBreaker [%s] %s -> CLOSED", self.name, self.state)
            self.state = self.STATE_CLOSED
            self.failure_count = 0
            self._probe_in_flight = False

    def record_failure(self) -> None:
        with self.lock:
            now = time.monotonic()
            self.failure_count += 1
            self.last_failure_time = now
            self._probe_in_flight = False
            if self.state == self.STATE_HALF_OPEN or self.failure_count >= self.failure_threshold:
                if self.state != self.STATE_OPEN:
                    logger.warning(
                        "CircuitBreaker [%s] %s -> OPEN (failures=%d)",
                        self.name,
                        self.state,
                        self.failure_count,
                    )
                self.state = self.STATE_OPEN

    def get_status(self) -> Dict[str, Any]:
        with self.lock:
            elapsed = (
                round(time.monotonic() - self.last_failure_time, 2)
                if self.last_failure_time > 0
                else None
            )
            return {
                "name": self.name,
                "state": self.state,
                "failure_count": self.failure_count,
                "threshold": self.failure_threshold,
                "last_failure_seconds_ago": elapsed,
            }


class ResilientHttpClient:
    def __init__(
        self,
        target_service_name: str,
        default_timeout_seconds: float = 3.0,
        max_retries: int = 2,
        retry_base_seconds: float = 0.05,
        retry_max_seconds: float = 0.5,
        sleep_fn: Callable[[float], None] = time.sleep,
        rand_fn: Callable[[float, float], float] = random.uniform,
        on_retry: Optional[Callable[[str, int, float, int], None]] = None,
    ):
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        if retry_base_seconds < 0:
            raise ValueError("retry_base_seconds must be non-negative")
        if retry_max_seconds < retry_base_seconds:
            raise ValueError("retry_max_seconds must be >= retry_base_seconds")

        self.service_name = target_service_name
        self.timeout = default_timeout_seconds
        self.max_retries = max_retries
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds
        self._sleep_fn = sleep_fn
        self._rand_fn = rand_fn
        self._on_retry = on_retry
        self._retry_lock = threading.Lock()
        self.retries_total = 0
        self.circuit_breaker = CircuitBreaker(target_service_name, failure_threshold=3, cooldown_seconds=8.0)

    def _compute_backoff(self, attempt: int) -> float:
        # Full jitter: sample uniformly in [0, min(max_delay, base * 2^attempt)].
        cap = min(self.retry_max_seconds, self.retry_base_seconds * (2 ** attempt))
        if cap <= 0:
            return 0.0
        return max(0.0, self._rand_fn(0.0, cap))

    def _record_retry(self, attempt: int, delay: float, status_code: int) -> None:
        with self._retry_lock:
            self.retries_total += 1
        if self._on_retry is not None:
            self._on_retry(self.service_name, attempt, delay, status_code)

    def _execute_once(
        self,
        req: urllib.request.Request,
        url: str,
        effective_timeout: float,
    ) -> Tuple[int, Dict[str, Any], bool, bool]:
        """Return (status, body, is_transient_failure, counts_as_breaker_failure)."""
        try:
            with urllib.request.urlopen(req, timeout=effective_timeout) as response:
                status = response.status
                body = response.read().decode("utf-8")
                try:
                    data = json.loads(body) if body else {}
                except json.JSONDecodeError:
                    data = {"raw_response": body}
                return status, data, False, False
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8")
            try:
                data = json.loads(body)
            except Exception:
                data = {"error": f"HTTP {e.code}: {e.reason}", "raw": body}
            return e.code, data, e.code in RETRYABLE_STATUS_CODES, e.code >= 500
        except urllib.error.URLError as e:
            logger.error("Connection failed to [%s] at %s: %s", self.service_name, url, str(e.reason))
            return 503, {
                "error": f"Cannot connect to downstream service '{self.service_name}'",
                "service": self.service_name,
                "reason": str(e.reason),
                "url": url,
                "transient": True,
            }, True, True
        except TimeoutError:
            logger.error("Timeout (%.2fs) calling [%s] at %s", effective_timeout, self.service_name, url)
            return 504, {
                "error": f"Timeout waiting for downstream service '{self.service_name}' after {effective_timeout}s",
                "service": self.service_name,
                "timeout_seconds": effective_timeout,
                "url": url,
                "transient": True,
            }, True, True
        except Exception as e:
            logger.exception("Unexpected error calling [%s]: %s", self.service_name, str(e))
            return 500, {
                "error": f"Internal communication error with '{self.service_name}'",
                "service": self.service_name,
                "details": str(e),
                "transient": True,
            }, False, True

    def request(
        self,
        method: str,
        url: str,
        payload: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
        max_retries: Optional[int] = None,
    ) -> Tuple[int, Dict[str, Any]]:
        upper_method = method.upper()
        effective_timeout = timeout if timeout is not None else self.timeout
        req_headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if headers:
            req_headers.update(headers)

        allowed, is_probe = self.circuit_breaker.acquire()
        if not allowed:
            logger.warning("Circuit breaker blocked call to [%s]", self.service_name)
            return 503, {
                "error": f"Circuit breaker OPEN for downstream service '{self.service_name}'",
                "service": self.service_name,
                "circuit_breaker": self.circuit_breaker.get_status(),
                "transient": True,
            }

        configured_retries = self.max_retries if max_retries is None else max(0, max_retries)
        # Never retry non-idempotent methods or a single HALF_OPEN recovery probe.
        retry_budget = configured_retries if (upper_method in IDEMPOTENT_METHODS and not is_probe) else 0

        data_bytes = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(url, data=data_bytes, headers=req_headers, method=upper_method)

        status = 500
        data: Dict[str, Any] = {}
        breaker_failed = False

        for attempt in range(retry_budget + 1):
            status, data, is_transient, breaker_failed = self._execute_once(req, url, effective_timeout)
            if not is_transient or attempt >= retry_budget:
                break

            delay = self._compute_backoff(attempt)
            self._record_retry(attempt + 1, delay, status)
            logger.warning(
                "Retrying %s [%s] attempt %d/%d after %.3fs (status=%d)",
                upper_method,
                self.service_name,
                attempt + 1,
                retry_budget,
                delay,
                status,
            )
            if delay > 0:
                self._sleep_fn(delay)

        # Record a single circuit-breaker outcome per logical request.
        if breaker_failed:
            self.circuit_breaker.record_failure()
        else:
            self.circuit_breaker.record_success()
        return status, data
