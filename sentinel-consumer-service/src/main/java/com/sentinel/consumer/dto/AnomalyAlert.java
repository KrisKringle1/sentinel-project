package com.sentinel.consumer.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Builder;

@JsonIgnoreProperties(ignoreUnknown = true)
@Builder(toBuilder = true)
public record AnomalyAlert(
    String alertId,
    String serviceId,
    String metricName,
    double value,
    double peakValue,
    double threshold,
    String severity,
    String message,
    long timestamp,
    long lastSeenTimestamp,
    long occurrences,
    AlertStatus status,
    Long acknowledgedAt,
    Long resolvedAt) {}
