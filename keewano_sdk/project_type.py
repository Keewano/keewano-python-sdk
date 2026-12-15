"""Public enum for the kind of Keewano project an app reports to."""

from __future__ import annotations

from enum import Enum
from typing import Optional


class ProjectType(str, Enum):
    """The kind of Keewano project the API key belongs to. It selects how the SDK treats the identity of the data's
    subject at initialization and never reaches the wire.

    The values are the platform's own spellings, the project type a Keewano project is stored with. A plain string
    is matched case-insensitively, ignoring surrounding whitespace, so ``ProjectType("generic")`` is
    :attr:`GENERIC`."""

    #: A project whose data is about an entity the app names (a user, a device, a tenant), given as
    #: ``KeewanoConfig.entity_id``.
    GENERIC = "Generic"

    #: An analytics project: the SDK assigns the identity and the app does not name an entity at initialization.
    ANALYTICS = "Analytics"

    #: A game analytics project: the SDK assigns the identity and the app does not name an entity at initialization.
    GAME_ANALYTICS = "GameAnalytics"

    @classmethod
    def _missing_(cls, value: object) -> Optional[ProjectType]:
        """Returns the member whose value matches ``value`` case-insensitively, or None (``ValueError``) for any
        other value."""
        if not isinstance(value, str):
            return None
        spelling = value.strip().casefold()
        for member in cls:
            if member.value.casefold() == spelling:
                return member
        return None
