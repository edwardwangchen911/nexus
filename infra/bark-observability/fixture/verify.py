"""Exercise the real Bark route and NEXUS publisher inside an egress-free fixture."""

import asyncio
import json
import queue
import socket
import subprocess
import sys
import threading
from datetime import UTC, datetime
from uuid import uuid4

import httpx
from nexus.notifications.bark import BarkPublisher, BarkPublishError
from nexus.notifications.diagnostic import DIAGNOSTIC_EVENT
from nexus.outbox.models import OutboxMessage

EVENTS = ("bark_push_received", "bark_apns_result")


class BarkFixture:
    def __init__(self, binary: str):
        self.binary = binary
        self.ready: queue.Queue[str] = queue.Queue()
        self.lines: list[str] = []

    def __enter__(self):
        self.process = subprocess.Popen(
            [self.binary, "-test.run=^TestNexusBarkFixture$"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self.reader = threading.Thread(target=self._drain, daemon=True)
        self.reader.start()
        try:
            self.config = json.loads(self.ready.get(timeout=10))
        except queue.Empty:
            self.__exit__()
            raise RuntimeError("isolated Bark fixture did not become ready") from None
        return self

    def __exit__(self, *_):
        self.process.terminate()
        self.process.wait(timeout=5)
        self.reader.join(timeout=2)

    def _drain(self):
        assert self.process.stdout is not None
        with self.process.stdout:
            for line in self.process.stdout:
                if line.startswith("NEXUS_BARK_FIXTURE_READY "):
                    self.ready.put(line.split(" ", 1)[1])
                else:
                    self.lines.append(line.rstrip("\n"))

    def rows(self, event_id):
        rows = []
        for line in list(self.lines):
            if not line.startswith("{"):
                continue
            row = json.loads(line)
            if row.get("event_id") == event_id:
                rows.append(row)
        return rows

    async def wait_for_rows(self, event_id, count):
        async with asyncio.timeout(8):
            while len(rows := self.rows(event_id)) < count:
                await asyncio.sleep(0.02)
        return rows


def original():
    event_id = uuid4()
    event_type, schema = DIAGNOSTIC_EVENT
    return OutboxMessage(
        event_id,
        event_type,
        event_id,
        schema,
        {
            "schema_version": schema,
            "test_id": str(event_id),
            "occurred_at": datetime.now(UTC).isoformat(),
        },
    )


async def publish_once(client, origin, key, message):
    try:
        await BarkPublisher(client, origin, key, bytes(16)).publish(message)
    except BarkPublishError as error:
        return error.reason.value
    return "provider_accepted"


def validate_rows(rows, event_id, expectation, status):
    received, returned = rows
    assert received == {
        "event": EVENTS[0],
        "event_id": event_id,
        "at": received["at"],
    }
    expected_keys = {"event", "event_id", "at", "outcome", "elapsed_ms", "transport"}
    assert set(returned) == (expected_keys | {"apns_status"} if status else expected_keys)
    assert returned["event"] == EVENTS[1] and returned["event_id"] == event_id
    transport = returned["transport"]
    assert transport["connection"] in {"new", "reused"}
    assert transport == {
        "connection": transport["connection"],
        "written": True,
        "first_byte": status is not None,
    }
    assert returned["outcome"] == expectation and returned.get("apns_status") == status
    assert (
        datetime.fromisoformat(received["at"]) <= datetime.fromisoformat(returned["at"])
        and returned["elapsed_ms"] >= 0
    )


async def verify(fixture):
    config = fixture.config
    safe = {
        "accepted": ("provider_accepted", "apns_accepted", 200),
        "rejected": ("HTTP_REJECTED", "apns_rejected", 429),
        "late": ("READ_TIMEOUT", "apns_accepted", 200),
        "timeout": ("READ_TIMEOUT", "no_confirmed_response_timeout", None),
    }
    result = {}
    async with httpx.AsyncClient(timeout=3, trust_env=False, follow_redirects=False) as client:
        for name, (sender_outcome, outcome, status) in safe.items():
            message = original()
            event_id = str(message.event_id)
            sender_result = await publish_once(
                client,
                config["bark"],
                config["fixture_only_keys"][name],
                message,
            )
            assert sender_result == sender_outcome, (name, sender_result)
            if name == "late":
                assert [row["event"] for row in fixture.rows(event_id)] == [EVENTS[0]]
            rows = await fixture.wait_for_rows(event_id, 2)
            validate_rows(rows, event_id, outcome, status)
            result[name] = {"sender_status": sender_result, "rows": rows}

        message = original()
        with socket.socket() as unopened:
            unopened.bind(("127.0.0.1", 0))
            origin = f"http://127.0.0.1:{unopened.getsockname()[1]}"
            result["no_arrival"] = {
                "sender_status": await publish_once(client, origin, "fixture-key", message),
                "rows": fixture.rows(str(message.event_id)),
            }
        assert result["no_arrival"] == {"sender_status": "TRANSPORT_ERROR", "rows": []}
        message = original()
        event_id = str(message.event_id)
        missing_key = await publish_once(
            client, config["bark"], "fixture-missing-key-do-not-log", message
        )
        rows = await fixture.wait_for_rows(event_id, 1)
        assert missing_key == "HTTP_REJECTED"
        assert [row["event"] for row in rows] == [EVENTS[0]]
        result["bark_received_without_apns"] = {"sender_status": missing_key, "rows": rows}
        counts = (await client.get(config["apple"] + "/fixture-counts")).json()
        assert counts == dict.fromkeys(safe, 1)
        combined = "\n".join(fixture.lines)
        for value in (
            *config["fixture_only_keys"].values(),
            "fixture-token-",
            "ciphertext",
            "device_key",
            "fixture-raw-response-must-not-appear",
            "fixture-missing-key-do-not-log",
            "非投资预警",
        ):
            assert value not in combined
        return {"cases": result, "loopback_posts_per_case": counts, "external_requests": 0}


if __name__ == "__main__":
    with BarkFixture(sys.argv[1]) as fixture:
        print(json.dumps(asyncio.run(verify(fixture)), indent=2))
