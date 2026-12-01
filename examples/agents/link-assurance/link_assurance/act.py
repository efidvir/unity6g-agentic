"""Translate: an intent on a link into the configuration rule of the SDN controller's device service.

Each parameter of the intent becomes one rule on the link's interface, set in one device.config.set
command: the modulation profile on /interface[<link>]/modulation, the transmit power on
/interface[<link>]/tx-power. The Actuator runs one transaction per target and names its target in the target
state; a rollback arrives as an intent with the snapshot's values and is translated the same way."""

import json

from u6g.logic.v1 import logic_pb2
from u6g.sdk import command

OPERATION = "device.config.set"
RESOURCES = {"profile": ("modulation", "profile"), "powerDbm": ("tx-power", "dbm")}
"""For each parameter of the action types, the resource of the interface and the key of its value."""


class Translator:
    async def translate(self, request: logic_pb2.TranslateRequest) -> logic_pb2.TranslateResponse:
        intent = json.loads(request.intent_envelope)
        answer = logic_pb2.TranslateResponse()
        if OPERATION not in request.permitted_operations:
            return answer
        target = request.target_state[0].object if request.target_state else intent["targets"][0]
        rules = []
        for name, value in sorted(intent["parameters"].items()):
            resource, key = RESOURCES[name]
            rules.append(
                {
                    "action": "CONFIGACTION_SET",
                    "custom": {
                        "resource_key": f"/interface[{target}]/{resource}",
                        "resource_value": {key: value},
                    },
                }
            )
        answer.commands.append(command(OPERATION, target, {"config_rules": rules}))
        return answer


__all__ = ["Translator"]
