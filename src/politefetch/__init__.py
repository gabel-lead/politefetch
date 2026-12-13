"""Polite, stdlib-only HTTP client: rate limits, retries, robots.txt, conditional-GET cache."""
from .client import (
    USER_AGENT,
    BudgetExceeded,
    FetchError,
    FixtureHttp,
    HostPolicy,
    Http,
    Response,
    RobotsDisallowed,
)

__all__ = ["Http", "HostPolicy", "Response", "FixtureHttp", "FetchError",
           "RobotsDisallowed", "BudgetExceeded", "USER_AGENT"]
__version__ = "0.1.0"
