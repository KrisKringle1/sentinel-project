import { AnomalyAlert } from "../types/telemetry";

export function isActiveAlert(alert: AnomalyAlert): boolean {
  return alert.status !== "RESOLVED";
}

export function upsertAlert(
  alerts: AnomalyAlert[],
  incoming: AnomalyAlert,
  maxAlerts: number
): AnomalyAlert[] {
  const limit = Math.max(1, maxAlerts);
  const filtered = alerts.filter((a) => a.alertId !== incoming.alertId);
  return [incoming, ...filtered].slice(0, limit);
}
