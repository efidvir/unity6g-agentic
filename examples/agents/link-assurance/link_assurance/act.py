"""Translate: an intent on a link into the configuration rules of the SDN controller's device service.

Each parameter of the intent becomes the rule its catalog entry names (transport/param/<name>: teraflowsdn),
set on the interface of each end of the link in one device.config.set command; the adapter of the binding
replaces <if> with each end's interface. The modulation profile is /interface[name=<if>]/acm, the profile as
minimum and maximum with adaptive modulation off; the transmit power is /interface[name=<if>]/radio. The
Actuator runs one transaction per target and names its target in the target state; a rollback arrives as an
intent with the snapshot's values and is translated the same way."""

import json
from typing import Any

from u6g.logic.v1 import logic_pb2
from u6g.sdk import command

OPERATION = "device.config.set"
SET = "CONFIGACTION_SET"


def rule(name: str, value: Any) -> dict[str, Any]:
    """The configuration rule of one parameter of the action types."""
    if name == "profile":
        key, fields = "acm", {"min_modulation": value, "max_modulation": value, "adaptive_enabled": False}
    elif name == "powerDbm":
        key, fields = "radio", {"tx_power_dbm": value}
    else:
        raise KeyError(f"no rule for the parameter {name}")
    return {
        "action": SET,
        "custom": {"resource_key": f"/interface[name=<if>]/{key}", "resource_value": fields},
    }


class Translator:
    async def translate(self, request: logic_pb2.TranslateRequest) -> logic_pb2.TranslateResponse:
        intent = json.loads(request.intent_envelope)
        answer = logic_pb2.TranslateResponse()
        if OPERATION not in request.permitted_operations:
            return answer
        target = request.target_state[0].object if request.target_state else intent["targets"][0]
        rules = [rule(name, value) for name, value in sorted(intent["parameters"].items())]
        answer.commands.append(command(OPERATION, target, {"config_rules": rules}))
        return answer


__all__ = ["Translator", "rule"]
