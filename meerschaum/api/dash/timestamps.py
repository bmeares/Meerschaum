"""Read ISO timestamps from pipe statistics and engine history without assuming a time zone."""

from datetime import datetime
from typing import Optional


def parse_timestamp(text: Optional[str]) -> Optional[datetime]:
    if not text:
        return None
    try:
        return datetime.fromisoformat(str(text).replace('Z', '+00:00'))
    except ValueError:
        return None
