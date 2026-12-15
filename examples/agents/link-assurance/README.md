# The reference link-assurance agent

The logic of the specification's example agent (`examples/contracts/descriptor/link-assurance.yaml`), written
with the development kit (`docs/design/development-kit.md`), with the twin of its replay and ten minutes of
recorded data.

| File | What |
| --- | --- |
| `u6g-agent.yaml` | the agent file: the descriptor, the runtime configurations, the logic of each capability, the twin, the replay |
| `link_assurance/ms.py` | Collect: the samples of TeraFlowSDN's monitoring component (the lab) or of the replay, and the device state of each end of each link, shaped into the catalog's metrics |
| `link_assurance/ae.py` | Analyze: the probability of each link's outage within 15 minutes, from the trend of its received level over the last three minutes, by the embedded model or its fallback |
| `link_assurance/de.py` | Decide: one step of modulation ahead of a forecast fade, and back once the risk and the hold have passed |
| `link_assurance/act.py` | Translate: the configuration rules the catalog names, on the interface of each end of the link |
| `link_assurance/radio.py` | the radio's datasheet: the capacity and the sensitivity of each modulation profile |
| `link_assurance/twin.py` | the twin: the controller's device service and the radio links behind it, closing the loop |
| `replay/fade.jsonl` | the recorded data: a rain cell crossing link-0041, written by `replay/make_fade.py` |

In this directory:

```text
uv run u6g run --replay replay/fade.jsonl     the agent under the real runtime on the recorded fade
uv run u6g test --conformance                 local conformance
```

`u6g run` needs a server of the Redis protocol on the machine (valkey-server or redis-server), which it starts
for the run, or the address of one with `--state`.

What the run shows: the Analytics Engine forecasts each link at the close of each 10 s window; the forecast for
link-0041 crosses the risk threshold at 10:03:10, the Decision Engine steps the link from qam-256 to qam-64
(DEC-PREEMPT-FADE), the reference mediator allows it, the Actuator executes it and verifies it through the
Monitoring System at the device state's next poll, and the link stays up through the fade, which the recording
shows down for nearly three minutes at qam-256. The light shower over link-0057 moves its trend too little for a
step.
