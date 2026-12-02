"""The radio of the microwave links, as its datasheet states it: for each modulation profile, the capacity of
the channel and the received level the profile needs (the sensitivity at a bit error ratio of 10^-6). The
logic plans with it, and the twin simulates the links with it."""

PROFILES = ("qpsk", "qam-16", "qam-64", "qam-256", "qam-1024")
"""The profiles in the order of the action type's enumeration, from the most robust."""

CAPACITY_MBPS = {"qpsk": 170.0, "qam-16": 340.0, "qam-64": 510.0, "qam-256": 680.0, "qam-1024": 850.0}
SENSITIVITY_DBM = {"qpsk": -80.0, "qam-16": -74.0, "qam-64": -68.0, "qam-256": -62.0, "qam-1024": -55.0}


def up(rsl_dbm: float, profile: str) -> bool:
    """Whether the link carries traffic at the received level with the profile."""
    return rsl_dbm >= SENSITIVITY_DBM[profile]


def margin_db(rsl_dbm: float, profile: str) -> float:
    """The fade margin: how far the received level lies above the profile's sensitivity."""
    return rsl_dbm - SENSITIVITY_DBM[profile]
