"""The fault proxy, u6g-faultproxy: in front of a controller's northbound interface, it rejects, times out,
falls silent, announces another interface version or acknowledges without forwarding, on demand, so that every
path of the Actuator's transaction engine is exercised against the real controller (the specification's lab of
the transport domain, and item 0.7)."""

from u6g_faultproxy.app import VERSION_PATH, Dispatch, Proxy, acknowledgement, admin_app
from u6g_faultproxy.buildinfo import BuildInfo, BuildInfoError, read_build_info
from u6g_faultproxy.faults import BEHAVIORS, Fault, FaultError, FaultTable, parse_fault
from u6g_faultproxy.settings import Binding, Settings, load_settings, read_binding

__all__ = [
    "BEHAVIORS",
    "VERSION_PATH",
    "Binding",
    "BuildInfo",
    "BuildInfoError",
    "Dispatch",
    "Fault",
    "FaultError",
    "FaultTable",
    "Proxy",
    "Settings",
    "acknowledgement",
    "admin_app",
    "load_settings",
    "parse_fault",
    "read_binding",
    "read_build_info",
]
