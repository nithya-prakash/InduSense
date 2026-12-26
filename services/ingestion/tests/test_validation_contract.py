"""The shared validation cases (shared/contracts/ingestion_validation_cases.json), checked
against this service's parser and validator. The .NET monitor (monitor-dotnet) runs the
same file, so a rule or message changed on one side only fails one of the two suites."""
import json
from pathlib import Path

import pytest

from shared.events import MachineEvent, TelemetryEvent
from validate import validate_machine_event, validate_telemetry

CASES = json.loads((Path(__file__).resolve().parents[3] / "shared/contracts/ingestion_validation_cases.json").read_text())["cases"]
MODELS = {"telemetry": (TelemetryEvent, validate_telemetry), "machine": (MachineEvent, validate_machine_event)}


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_case(case):
    model, validate = MODELS[case["kind"]]
    payload = case["raw"] if "raw" in case else json.dumps(case["payload"])
    try:
        event = model.model_validate_json(payload)
    except Exception:  # noqa: BLE001 - any parse failure counts as malformed, as in main.py
        assert case["outcome"] == "malformed"
        return
    assert case["outcome"] != "malformed", "parsed, but the case expects a parse failure"
    try:
        validate(event)
    except ValueError as exc:
        assert (case["outcome"], str(exc)) == ("invalid", case["error"])
    else:
        assert case["outcome"] == "valid"
