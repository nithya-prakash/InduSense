# .NET MQTT monitor

A small C# (.NET 10) console tool that subscribes to the same MQTT topics as the ingestion service, checks every message with **the same rules and the same error messages** as `services/ingestion/validate.py`, and reports counts per topic kind, metric and machine. It only reads: it never publishes, and ingestion still gets every message, because each MQTT subscriber receives its own copy.

```bash
docker build -t indusense-monitor monitor-dotnet
docker run --rm --network indusense_indusense-net indusense-monitor --host mosquitto --duration 60
```

Options: `--host`, `--port` (default `MQTT_BROKER_HOST` / `MQTT_BROKER_PORT`, else `localhost:1883`), `--duration SECONDS` (otherwise until Ctrl-C), `--interval SECONDS` for progress lines, `--json`. `MQTT_USERNAME`, `MQTT_PASSWORD` and `MQTT_QOS` come from the environment. Exit code 0 = every message valid, 1 = invalid or malformed messages seen, 2 = usage or connection error.

## Same rules as the Python service

`shared/contracts/ingestion_validation_cases.json` holds 33 cases: valid messages, every rule, rule order, malformed payloads, and Python details such as UUIDs in braces or as URNs and `repr()` quoting in messages. Both sides test against this one file: the C# tests here and `services/ingestion/tests/test_validation_contract.py`. A rule or message changed on only one side fails CI.

## Result

**Tests:** 69 pass (`dotnet test monitor-dotnet/Indusense.Monitor.sln`, CI job `dotnet-monitor`):
- the 9 Python validation tests, ported;
- the 33 shared cases;
- topic parsing, counts and command-line options;
- a real MQTT round trip against an in-process broker (MQTTnet.Server).

**Live check** against the real stack: Postgres, Mosquitto, Kafka, ingestion, the seed data (200 machines, 1,000 sensors) and the simulator at its default 1,000 messages/s for 45 s. The monitor's counts were compared with the simulator's own final count and with ingestion's `messages_received_total`:

| Run | Simulator published | Monitor received | Invalid / malformed | Ingestion received |
|---|---|---|---|---|
| 1 | 42,332 | **42,332** (41,923 telemetry, 399 events, 10 status) | 0 / 0 | 41,150 (1,182 fewer, 2.8%) |
| 2, with Jaeger running | 41,024 | **41,024** | 0 / 0 | 35,992 (5,032 fewer, 12.3%) |

Both times Mosquitto logged `Outgoing messages are being dropped for client indusense-ingestion`. At this rate the broker's queue for the slower ingestion client filled up, so those messages never reached ingestion; the monitor, which only counts, kept up. These were two runs on one laptop with only the services above running; the drop rate at other rates or with other broker limits was not measured here. The cause and the fix are measured in [docs/verification.md](../docs/verification.md#ingestion-throughput-compose-one-laptop): ingestion now keeps up at 1,500 messages/s.

## Limits

- It mirrors the Python parsing for the shapes in the shared cases. Rarer type coercions may differ, and Python's `int()` would also accept a sign, `0x` or underscores inside a 32-character UUID; this port rejects them.
- It counts and validates only: no Kafka, no storage, no alerts.
- No TLS. Credentials come only from the environment and are never printed.
