"""QueueCTL configuration validation."""

from __future__ import annotations

from queuectl.exceptions import ValidationError

CONFIG_LIMITS: dict[str, tuple[int, int]] = {
    "max-retries": (1, 100),
    "backoff-base": (1, 60),
}


def validate_config_value(
    key: str,
    value: int,
) -> None:
    """Validate a supported integer configuration value."""
    minimum, maximum = CONFIG_LIMITS[key]

    if not minimum <= value <= maximum:
        raise ValidationError(f"{key} must be between {minimum} and {maximum}; received {value}")
