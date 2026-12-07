"""The PV technologies a playlist selects from, by key or alias."""

import logging
import re

from .agri import AGRI
from .alpine import ALPINE
from .open_field import OPEN_FIELD
from .profile import TechnologyProfile
from .rooftop import ROOFTOP

logger = logging.getLogger(__name__)

# The technology a run processes when the playlist names none.
DEFAULT_TECHNOLOGY = "rooftop"

# Keyed by each profile's own key, so the two cannot disagree. A technology
# is added by defining its profile and listing it here.
TECHNOLOGIES: dict[str, TechnologyProfile] = {
    technology.key: technology for technology in (ROOFTOP, OPEN_FIELD, AGRI, ALPINE)
}


def _normalise_label(label: str) -> str:
    """Return a label as it is compared: lower case, punctuation and spaces as '-'.

    So 'Rooftop PV', 'rooftop_pv' and 'ROOFTOP-PV' are one label. An unknown
    label is refused, never matched to the nearest.
    """
    return re.sub(r'[^a-z0-9]+', '-', label.strip().lower()).strip('-')


def _get_technology_labels() -> dict[str, str]:
    """Return every accepted spelling of every registered technology, to its key.

    A key not in normal form, or a spelling that names two technologies, raises.
    """
    labels: dict[str, str] = {}
    for key, technology in TECHNOLOGIES.items():
        if _normalise_label(key) != key:
            raise ValueError(
                f"technology key {key!r} is not in normal form; register it "
                f"as {_normalise_label(key)!r}"
            )
        for label in (key, *technology.aliases):
            normalised = _normalise_label(label)
            if labels.setdefault(normalised, key) != key:
                raise ValueError(
                    f"{label!r} would name both {labels[normalised]!r} and "
                    f"{key!r}"
                )
    return labels


def get_technology_key(label: str) -> str:
    """Return the registry key a playlist label names, refusing an unknown label.

    A label other than the key is logged with the key it was read as.
    """
    if not isinstance(label, str):
        raise TypeError(f"a technology is named by text, got {label!r}")
    labels = _get_technology_labels()
    key = labels.get(_normalise_label(label))
    if key is None:
        raise ValueError(
            f"Unknown technology {label!r}; accepted: {', '.join(sorted(labels))}"
        )
    if label != key:
        logger.info("Technology %r read as %r", label, key)
    return key
