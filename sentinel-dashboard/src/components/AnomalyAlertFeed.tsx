"use client";

import React, { useMemo, useState } from "react";
import {
  Badge,
  Button,
  Card,
  Code,
  Group,
  Paper,
  ScrollArea,
  SegmentedControl,
  Stack,
  Tabs,
  Text,
  ThemeIcon,
} from "@mantine/core";
import {
  AlertOctagon,
  AlertTriangle,
  Bell,
  Check,
  Inbox,
  ShieldCheck,
} from "lucide-react";
import {
  AnomalyAlert,
  DlqMetricRecord,
  METRIC_CATALOG,
} from "@/types/telemetry";
import { isActiveAlert } from "@/lib/alerts";

interface AnomalyAlertFeedProps {
  alerts: AnomalyAlert[];
  dlqRecords: DlqMetricRecord[];
  onAcknowledge: (alertId: string) => void;
  acknowledgingAlertId?: string | null;
}

export function AnomalyAlertFeed({
  alerts,
  dlqRecords,
  onAcknowledge,
  acknowledgingAlertId = null,
}: AnomalyAlertFeedProps) {
  const [severityFilter, setSeverityFilter] = useState<string>("ALL");
  const [statusFilter, setStatusFilter] = useState<string>("ACTIVE");

  const activeAlertCount = useMemo(
    () => alerts.filter(isActiveAlert).length,
    [alerts]
  );

  const filteredAlerts = useMemo(() => {
    return alerts.filter((alert) => {
      if (statusFilter === "ACTIVE" && !isActiveAlert(alert)) {
        return false;
      }
      if (statusFilter === "RESOLVED" && alert.status !== "RESOLVED") {
        return false;
      }
      if (severityFilter !== "ALL" && alert.severity !== severityFilter) {
        return false;
      }
      return true;
    });
  }, [alerts, statusFilter, severityFilter]);

  const emptyStateTitle =
    statusFilter === "ACTIVE"
      ? "No active anomaly alerts"
      : statusFilter === "RESOLVED"
      ? "No resolved alerts yet"
      : "No anomaly threshold breaches recorded";

  const emptyStateSubtitle =
    statusFilter === "ACTIVE"
      ? "All services are currently within healthy thresholds, or active alerts have been resolved."
      : statusFilter === "RESOLVED"
      ? "Alerts resolve automatically after consecutive healthy readings."
      : "Trigger a 1-Click Chaos Injector to test real-time alerting.";

  return (
    <Card withBorder padding="lg" radius="md" bg="dark.7">
      <Tabs defaultValue="alerts" variant="pills" radius="md">
        <Group justify="space-between" mb="md" wrap="wrap" gap="xs">
          <Tabs.List>
            <Tabs.Tab
              value="alerts"
              color="red"
              leftSection={<Bell size={14} />}
            >
              Anomaly Alerts ({activeAlertCount})
            </Tabs.Tab>
            <Tabs.Tab
              value="dlq"
              color="yellow"
              leftSection={<Inbox size={14} />}
            >
              DLQ Inspector ({dlqRecords.length})
            </Tabs.Tab>
          </Tabs.List>

          <Group gap="xs" wrap="wrap">
            <SegmentedControl
              size="xs"
              value={statusFilter}
              onChange={setStatusFilter}
              data={[
                { label: "Active", value: "ACTIVE" },
                { label: "Resolved", value: "RESOLVED" },
                { label: "All", value: "ALL" },
              ]}
            />
            <SegmentedControl
              size="xs"
              value={severityFilter}
              onChange={setSeverityFilter}
              data={[
                { label: "ALL", value: "ALL" },
                { label: "CRITICAL", value: "CRITICAL" },
                { label: "WARNING", value: "WARNING" },
              ]}
            />
          </Group>
        </Group>

        <Tabs.Panel value="alerts">
          <ScrollArea.Autosize mah={540} offsetScrollbars>
            {filteredAlerts.length === 0 ? (
              <Stack align="center" gap="xs" py="xl">
                <ThemeIcon size="xl" radius="xl" variant="light" color="teal">
                  <ShieldCheck size={22} />
                </ThemeIcon>
                <Text size="sm" fw={600}>
                  {emptyStateTitle}
                </Text>
                <Text size="xs" c="dimmed" ff="monospace" ta="center">
                  {emptyStateSubtitle}
                </Text>
              </Stack>
            ) : (
              <Stack gap="xs">
                {filteredAlerts.map((alert) => {
                  const isCrit = alert.severity === "CRITICAL";
                  const isResolved = alert.status === "RESOLVED";
                  const isAcknowledged = alert.status === "ACKNOWLEDGED";
                  const isOpen = !isResolved && !isAcknowledged;
                  const unit =
                    METRIC_CATALOG[alert.metricName]?.shortUnit || "";
                  const statusColor = isResolved
                    ? "teal"
                    : isAcknowledged
                    ? "blue"
                    : isCrit
                    ? "red"
                    : "yellow";
                  const peakValue =
                    typeof alert.peakValue === "number"
                      ? alert.peakValue
                      : alert.value;
                  const lastSeen = alert.lastSeenTimestamp || alert.timestamp;

                  return (
                    <Paper
                      key={
                        alert.alertId ||
                        `${alert.serviceId}-${alert.metricName}-${alert.timestamp}`
                      }
                      withBorder
                      p="sm"
                      radius="md"
                      bg="dark.8"
                      style={{
                        opacity: isResolved ? 0.6 : 1,
                        borderColor: isResolved
                          ? "rgba(32, 201, 151, 0.25)"
                          : isCrit
                          ? "rgba(250, 82, 82, 0.4)"
                          : "rgba(250, 176, 5, 0.35)",
                      }}
                    >
                      <Stack gap={6}>
                        <Group justify="space-between" wrap="wrap" gap="xs">
                          <Group gap="xs" wrap="wrap">
                            <ThemeIcon
                              size="sm"
                              radius="sm"
                              variant="light"
                              color={isResolved ? "teal" : isCrit ? "red" : "yellow"}
                            >
                              {isCrit ? (
                                <AlertOctagon size={13} />
                              ) : (
                                <AlertTriangle size={13} />
                              )}
                            </ThemeIcon>
                            <Text size="xs" fw={700} ff="monospace">
                              {alert.serviceId}
                            </Text>
                            <Badge
                              size="xs"
                              variant="light"
                              color={isCrit ? "red" : "yellow"}
                              ff="monospace"
                            >
                              {alert.severity}
                            </Badge>
                            <Badge
                              size="xs"
                              variant="light"
                              color={statusColor}
                              ff="monospace"
                            >
                              {alert.status || "OPEN"}
                            </Badge>
                            {alert.occurrences > 1 && (
                              <Badge
                                size="xs"
                                variant="outline"
                                color="gray"
                                ff="monospace"
                              >
                                &times;{alert.occurrences}
                              </Badge>
                            )}
                          </Group>

                          {isOpen && (
                            <Button
                              size="compact-xs"
                              variant="light"
                              color="blue"
                              leftSection={<Check size={12} />}
                              loading={acknowledgingAlertId === alert.alertId}
                              onClick={() => onAcknowledge(alert.alertId)}
                            >
                              Acknowledge
                            </Button>
                          )}
                        </Group>

                        <Text size="xs" ff="monospace">
                          {alert.message}
                        </Text>

                        <Group gap="md" wrap="wrap">
                          <Text size="xs" c="dimmed" ff="monospace">
                            Metric:{" "}
                            <Text span fw={700} c="gray.2">
                              {alert.metricName}
                            </Text>
                          </Text>
                          <Text size="xs" c="dimmed" ff="monospace">
                            Observed:{" "}
                            <Text
                              span
                              fw={700}
                              c={isCrit ? "red.3" : "yellow.3"}
                            >
                              {alert.value.toFixed(2)}
                              {unit}
                            </Text>
                          </Text>
                          <Text size="xs" c="dimmed" ff="monospace">
                            Peak:{" "}
                            <Text span fw={700} c="gray.2">
                              {peakValue.toFixed(2)}
                              {unit}
                            </Text>
                          </Text>
                          <Text size="xs" c="dimmed" ff="monospace">
                            Threshold:{" "}
                            <Text span fw={700} c="gray.3">
                              {alert.threshold.toFixed(2)}
                              {unit}
                            </Text>
                          </Text>
                        </Group>

                        <Group gap="md" wrap="wrap">
                          <Text size="xs" c="dimmed" ff="monospace">
                            First: {new Date(alert.timestamp).toLocaleTimeString()}
                          </Text>
                          <Text size="xs" c="dimmed" ff="monospace">
                            Last: {new Date(lastSeen).toLocaleTimeString()}
                          </Text>
                        </Group>
                      </Stack>
                    </Paper>
                  );
                })}
              </Stack>
            )}
          </ScrollArea.Autosize>
        </Tabs.Panel>

        <Tabs.Panel value="dlq">
          <ScrollArea.Autosize mah={540} offsetScrollbars>
            {dlqRecords.length === 0 ? (
              <Stack align="center" gap="xs" py="xl">
                <ThemeIcon size="xl" radius="xl" variant="light" color="gray">
                  <Inbox size={22} />
                </ThemeIcon>
                <Text size="sm" fw={600}>
                  Dead-Letter Queue is empty
                </Text>
                <Text size="xs" c="dimmed" ff="monospace" ta="center">
                  Failed primary Kafka sends are routed to{" "}
                  <Code>service-metrics-dlq</Code> and captured here.
                </Text>
              </Stack>
            ) : (
              <Stack gap="xs">
                {dlqRecords.map((rec, idx) => (
                  <Paper
                    key={`${rec.serviceId}-${rec.metricName}-${rec.receivedAtTimestamp}-${idx}`}
                    withBorder
                    p="sm"
                    radius="md"
                    bg="dark.8"
                  >
                    <Group justify="space-between">
                      <Text size="xs" fw={700} c="yellow.4" ff="monospace">
                        {rec.serviceId} &bull; {rec.metricName}
                      </Text>
                      <Text size="xs" c="dimmed" ff="monospace">
                        {new Date(rec.receivedAtTimestamp).toLocaleTimeString()}
                      </Text>
                    </Group>
                    <Text size="xs" ff="monospace" mt={4}>
                      Value: <strong>{rec.value}</strong> (Metric timestamp:{" "}
                      {new Date(rec.metricTimestamp).toLocaleTimeString()})
                    </Text>
                  </Paper>
                ))}
              </Stack>
            )}
          </ScrollArea.Autosize>
        </Tabs.Panel>
      </Tabs>
    </Card>
  );
}
