import assert from "node:assert/strict";
import test from "node:test";
import { AnomalyAlert } from "../types/telemetry";
import { isActiveAlert, upsertAlert } from "../lib/alerts";

function makeAlert(
  overrides: Partial<AnomalyAlert> & { alertId: string }
): AnomalyAlert {
  return {
    serviceId: "auth-service",
    metricName: "cpu_usage",
    value: 92.0,
    peakValue: 92.0,
    threshold: 90.0,
    severity: "WARNING",
    message: "breach",
    timestamp: 1000,
    lastSeenTimestamp: 1000,
    occurrences: 1,
    status: "OPEN",
    acknowledgedAt: null,
    resolvedAt: null,
    ...overrides,
  };
}

test("isActiveAlert treats OPEN and ACKNOWLEDGED as active and RESOLVED as inactive", () => {
  assert.equal(isActiveAlert(makeAlert({ alertId: "a1", status: "OPEN" })), true);
  assert.equal(
    isActiveAlert(makeAlert({ alertId: "a2", status: "ACKNOWLEDGED" })),
    true
  );
  assert.equal(
    isActiveAlert(makeAlert({ alertId: "a3", status: "RESOLVED" })),
    false
  );
});

test("upsertAlert prepends new alerts, replaces existing alerts by alertId, and enforces max cap", () => {
  const a1 = makeAlert({ alertId: "a1", occurrences: 1 });
  const a2 = makeAlert({ alertId: "a2", occurrences: 1 });
  const a3 = makeAlert({ alertId: "a3", occurrences: 1 });

  let list = upsertAlert([], a1, 2);
  list = upsertAlert(list, a2, 2);
  assert.deepEqual(
    list.map((a) => a.alertId),
    ["a2", "a1"]
  );

  // Updating a1 moves it to the front without duplicating
  const a1Updated = makeAlert({
    alertId: "a1",
    occurrences: 4,
    status: "ACKNOWLEDGED",
  });
  list = upsertAlert(list, a1Updated, 2);
  assert.deepEqual(
    list.map((a) => a.alertId),
    ["a1", "a2"]
  );
  assert.equal(list[0].occurrences, 4);
  assert.equal(list[0].status, "ACKNOWLEDGED");

  // Adding a3 enforces maxAlerts = 2
  list = upsertAlert(list, a3, 2);
  assert.deepEqual(
    list.map((a) => a.alertId),
    ["a3", "a1"]
  );
});
