from __future__ import annotations

import hmac


def verify_bearer_token(authorization: str | None, expected_token: str) -> bool:
    """Validate an HTTP Authorization header containing a Bearer token in constant time."""
    if not authorization or not expected_token:
        return False
    parts = authorization.split(" ", 1)
    if len(parts) != 2:
        return False
    scheme, presented = parts
    if scheme.lower() != "bearer" or not presented:
        return False
    return hmac.compare_digest(presented, expected_token)
