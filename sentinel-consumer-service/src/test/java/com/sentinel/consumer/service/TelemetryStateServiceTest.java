package com.sentinel.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinel.common.avro.SentinelMetric;
import com.sentinel.consumer.config.SentinelConsumerProperties;
import com.sentinel.consumer.dto.AlertStatus;
import com.sentinel.consumer.dto.AnomalyAlert;
import com.sentinel.consumer.dto.DlqMetricRecord;
import com.sentinel.consumer.dto.MetricSummary;
import com.sentinel.consumer.dto.ServiceTelemetrySummary;
import com.sentinel.consumer.dto.TelemetryStreamEvent;
import com.sentinel.consumer.exception.AlertAlreadyResolvedException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

class TelemetryStateServiceTest {

  private SentinelConsumerProperties properties;
  private ObjectMapper objectMapper;
  private TelemetryStateService stateService;

  @BeforeEach
  void setUp() {
    properties = new SentinelConsumerProperties();
    properties.setWindowSize(3);
    properties.setMaxAlerts(5);
    objectMapper = new ObjectMapper();
    stateService = new TelemetryStateService(properties, null, objectMapper);
  }

  @Test
  void shouldAggregateRollingWindowMetricsAccurately() {
    stateService.recordMetric(buildMetric("auth-service", "cpu_usage", 20.0, 1000L));
    stateService.recordMetric(buildMetric("auth-service", "cpu_usage", 40.0, 2000L));
    stateService.recordMetric(buildMetric("auth-service", "cpu_usage", 60.0, 3000L));
    // Window size is 3, so adding 80.0 evicts 20.0 from moving average (40 + 60 + 80) / 3 = 60.0
    TelemetryStreamEvent event =
        stateService.recordMetric(buildMetric("auth-service", "cpu_usage", 80.0, 4000L));

    assertThat(event.eventType()).isEqualTo("METRIC");
    assertThat(event.alert()).isNull();

    ServiceTelemetrySummary summary = event.serviceSummary();
    assertThat(summary.serviceId()).isEqualTo("auth-service");
    assertThat(summary.status()).isEqualTo("HEALTHY");
    assertThat(summary.totalEvents()).isEqualTo(4);
    assertThat(summary.anomalyCount()).isZero();
    assertThat(summary.lastSeenTimestamp()).isEqualTo(4000L);

    MetricSummary cpuSummary = summary.metrics().get("cpu_usage");
    assertThat(cpuSummary).isNotNull();
    assertThat(cpuSummary.count()).isEqualTo(4);
    assertThat(cpuSummary.min()).isEqualTo(20.0);
    assertThat(cpuSummary.max()).isEqualTo(80.0);
    assertThat(cpuSummary.movingAverage()).isEqualTo(60.0);
    assertThat(cpuSummary.lastValue()).isEqualTo(80.0);
    assertThat(cpuSummary.lastUpdated()).isEqualTo(4000L);
  }

  @Test
  void shouldDetectAnomaliesAndRecoverServiceStatusWhenMetricsNormalize() {
    // 1. Trigger WARNING anomaly (cpu_usage = 92.0 > 90.0, < 95.0)
    TelemetryStreamEvent warningEvent =
        stateService.recordMetric(buildMetric("payment-service", "cpu_usage", 92.0, 1000L));

    assertThat(warningEvent.eventType()).isEqualTo("ALERT");
    assertThat(warningEvent.alert()).isNotNull();
    assertThat(warningEvent.alert().severity()).isEqualTo("WARNING");
    assertThat(warningEvent.serviceSummary().status()).isEqualTo("WARNING");

    // 2. Trigger CRITICAL anomaly (latency_ms = 650.0 >= 500.0 * 1.15)
    TelemetryStreamEvent criticalEvent =
        stateService.recordMetric(buildMetric("payment-service", "latency_ms", 650.0, 2000L));

    assertThat(criticalEvent.eventType()).isEqualTo("ALERT");
    assertThat(criticalEvent.alert()).isNotNull();
    assertThat(criticalEvent.alert().severity()).isEqualTo("CRITICAL");
    assertThat(criticalEvent.serviceSummary().status()).isEqualTo("CRITICAL");
    assertThat(criticalEvent.serviceSummary().anomalyCount()).isEqualTo(2);

    // 3. Normalize both metrics and verify status returns to HEALTHY
    stateService.recordMetric(buildMetric("payment-service", "cpu_usage", 45.0, 3000L));
    TelemetryStreamEvent recoveredEvent =
        stateService.recordMetric(buildMetric("payment-service", "latency_ms", 120.0, 4000L));

    assertThat(recoveredEvent.serviceSummary().status()).isEqualTo("HEALTHY");
    assertThat(stateService.getAlerts("payment-service", 10)).hasSize(2);
  }

  @Test
  void shouldPersistToRedisAndFallbackGracefullyOnFailure() {
    StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    @SuppressWarnings("unchecked")
    ListOperations<String, String> listOps = mock(ListOperations.class);

    when(redisTemplate.opsForHash()).thenReturn(hashOps);
    when(redisTemplate.opsForList()).thenReturn(listOps);

    TelemetryStateService redisBackedService =
        new TelemetryStateService(properties, redisTemplate, objectMapper);

    redisBackedService.recordMetric(buildMetric("orders-service", "cpu_usage", 96.5, 5000L));

    verify(hashOps)
        .put(eq(TelemetryStateService.REDIS_SERVICES_HASH_KEY), eq("orders-service"), anyString());
    verify(hashOps).put(eq(TelemetryStateService.REDIS_ALERTS_HASH_KEY), anyString(), anyString());

    // Simulate Redis failure and verify in-memory state continues working
    when(redisTemplate.opsForHash()).thenThrow(new RedisConnectionFailureException("Redis down"));
    TelemetryStreamEvent fallbackEvent =
        redisBackedService.recordMetric(buildMetric("orders-service", "cpu_usage", 50.0, 6000L));

    assertThat(fallbackEvent.serviceSummary().totalEvents()).isEqualTo(2);
    assertThat(redisBackedService.getAllServices()).hasSize(1);
    List<AnomalyAlert> alerts = redisBackedService.getAlerts("orders-service", 10);
    assertThat(alerts).hasSize(1);
    assertThat(alerts.get(0).status()).isEqualTo(AlertStatus.OPEN);
  }

  @Test
  void shouldRecordDlqMetricsAndRejectNullMetric() {
    DlqMetricRecord dlqRecord =
        stateService.recordDlqMetric(buildMetric("search-service", "error_rate", 12.5, 7000L));

    assertThat(dlqRecord.serviceId()).isEqualTo("search-service");
    assertThat(stateService.getDlqRecords()).hasSize(1);

    assertThatThrownBy(() -> stateService.recordMetric(null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void shouldHydratePersistedAggregateStateAfterRestart() {
    StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    @SuppressWarnings("unchecked")
    ListOperations<String, String> listOps = mock(ListOperations.class);
    when(redisTemplate.opsForHash()).thenReturn(hashOps);
    when(redisTemplate.opsForList()).thenReturn(listOps);

    TelemetryStateService firstInstance =
        new TelemetryStateService(properties, redisTemplate, objectMapper);
    firstInstance.recordMetric(buildMetric("auth-service", "cpu_usage", 40.0, 1000L));
    firstInstance.recordMetric(buildMetric("auth-service", "cpu_usage", 80.0, 2000L));

    org.mockito.ArgumentCaptor<String> persistedStateCaptor =
        org.mockito.ArgumentCaptor.forClass(String.class);
    verify(hashOps, atLeast(1))
        .put(
            eq(TelemetryStateService.REDIS_SERVICES_HASH_KEY),
            eq("auth-service"),
            persistedStateCaptor.capture());

    String persistedStateJson =
        persistedStateCaptor.getAllValues().get(persistedStateCaptor.getAllValues().size() - 1);
    when(hashOps.get(TelemetryStateService.REDIS_SERVICES_HASH_KEY, "auth-service"))
        .thenReturn(persistedStateJson);

    TelemetryStateService restartedInstance =
        new TelemetryStateService(properties, redisTemplate, objectMapper);
    TelemetryStreamEvent event =
        restartedInstance.recordMetric(buildMetric("auth-service", "cpu_usage", 60.0, 3000L));

    ServiceTelemetrySummary summary = event.serviceSummary();
    assertThat(summary.totalEvents()).isEqualTo(3);
    assertThat(summary.metrics().get("cpu_usage").count()).isEqualTo(3);
    assertThat(summary.metrics().get("cpu_usage").min()).isEqualTo(40.0);
    assertThat(summary.metrics().get("cpu_usage").max()).isEqualTo(80.0);
  }

  @Test
  void shouldMergeLocalAndRedisServiceSnapshots() throws Exception {
    StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    @SuppressWarnings("unchecked")
    ListOperations<String, String> listOps = mock(ListOperations.class);
    when(redisTemplate.opsForHash()).thenReturn(hashOps);
    when(redisTemplate.opsForList()).thenReturn(listOps);

    TelemetryStateService redisBackedService =
        new TelemetryStateService(properties, redisTemplate, objectMapper);
    redisBackedService.recordMetric(buildMetric("local-service", "cpu_usage", 40.0, 1000L));

    ServiceTelemetrySummary redisOnlySummary =
        ServiceTelemetrySummary.builder()
            .serviceId("redis-only")
            .status("HEALTHY")
            .totalEvents(2)
            .anomalyCount(0)
            .lastSeenTimestamp(900L)
            .metrics(Map.of())
            .build();

    when(hashOps.entries(TelemetryStateService.REDIS_SERVICES_HASH_KEY))
        .thenReturn(
            Map.of(
                "redis-only", objectMapper.writeValueAsString(redisOnlySummary),
                "local-service", objectMapper.writeValueAsString(redisOnlySummary)));

    List<ServiceTelemetrySummary> services = redisBackedService.getAllServices();

    assertThat(services)
        .extracting(ServiceTelemetrySummary::serviceId)
        .contains("local-service", "redis-only");
  }

  @Test
  void shouldHydrateAlertsFromRedisHashAndDeduplicateOnRestart() throws Exception {
    StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    when(redisTemplate.opsForHash()).thenReturn(hashOps);
    when(hashOps.get(eq(TelemetryStateService.REDIS_SERVICES_HASH_KEY), anyString()))
        .thenReturn(null);

    AnomalyAlert existingOpenAlert =
        AnomalyAlert.builder()
            .alertId("persisted-alert-1")
            .serviceId("auth-service")
            .metricName("cpu_usage")
            .value(92.0)
            .peakValue(93.5)
            .threshold(90.0)
            .severity("WARNING")
            .message("Service 'auth-service' reported cpu_usage=92.00 (threshold: 90.00)")
            .timestamp(1000L)
            .lastSeenTimestamp(1500L)
            .occurrences(2L)
            .status(AlertStatus.OPEN)
            .build();

    when(hashOps.entries(TelemetryStateService.REDIS_ALERTS_HASH_KEY))
        .thenReturn(
            Map.of(
                "persisted-alert-1",
                objectMapper.writeValueAsString(existingOpenAlert),
                "corrupted",
                "{not-json"));

    TelemetryStateService restartedService =
        new TelemetryStateService(properties, redisTemplate, objectMapper);

    TelemetryStreamEvent updatedEvent =
        restartedService.recordMetric(buildMetric("auth-service", "cpu_usage", 96.0, 2000L));

    assertThat(updatedEvent.eventType()).isEqualTo("ALERT_UPDATED");
    assertThat(updatedEvent.alert()).isNotNull();
    assertThat(updatedEvent.alert().alertId()).isEqualTo("persisted-alert-1");
    assertThat(updatedEvent.alert().occurrences()).isEqualTo(3L);
    assertThat(updatedEvent.alert().peakValue()).isEqualTo(96.0);
    assertThat(updatedEvent.alert().severity()).isEqualTo("CRITICAL");

    verify(hashOps)
        .put(eq(TelemetryStateService.REDIS_ALERTS_HASH_KEY), eq("persisted-alert-1"), anyString());
  }

  @Test
  void shouldMigrateLegacyAlertListIntoHashAndPreserveActiveAlertIdentity() throws Exception {
    StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    @SuppressWarnings("unchecked")
    ListOperations<String, String> listOps = mock(ListOperations.class);
    when(redisTemplate.opsForHash()).thenReturn(hashOps);
    when(redisTemplate.opsForList()).thenReturn(listOps);
    when(hashOps.entries(TelemetryStateService.REDIS_ALERTS_HASH_KEY)).thenReturn(Map.of());
    when(hashOps.get(eq(TelemetryStateService.REDIS_SERVICES_HASH_KEY), anyString()))
        .thenReturn(null);

    AnomalyAlert legacyAlert =
        AnomalyAlert.builder()
            .alertId("legacy-alert-1")
            .serviceId("auth-service")
            .metricName("cpu_usage")
            .value(92.0)
            .peakValue(92.0)
            .threshold(90.0)
            .severity("WARNING")
            .message("Service 'auth-service' reported cpu_usage=92.00 (threshold: 90.00)")
            .timestamp(1000L)
            .lastSeenTimestamp(1000L)
            .occurrences(1L)
            .status(AlertStatus.OPEN)
            .build();
    when(listOps.range(
            TelemetryStateService.REDIS_LEGACY_ALERTS_LIST_KEY, 0, properties.getMaxAlerts() - 1L))
        .thenReturn(List.of(objectMapper.writeValueAsString(legacyAlert)));

    TelemetryStateService restartedService =
        new TelemetryStateService(properties, redisTemplate, objectMapper);
    TelemetryStreamEvent updatedEvent =
        restartedService.recordMetric(buildMetric("auth-service", "cpu_usage", 96.0, 2000L));

    assertThat(updatedEvent.eventType()).isEqualTo("ALERT_UPDATED");
    assertThat(updatedEvent.alert().alertId()).isEqualTo("legacy-alert-1");
    verify(hashOps, org.mockito.Mockito.times(2))
        .put(eq(TelemetryStateService.REDIS_ALERTS_HASH_KEY), eq("legacy-alert-1"), anyString());
  }

  @Test
  void shouldRetryHydratingAlertsAfterRedisReadFailure() throws Exception {
    StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    when(redisTemplate.opsForHash()).thenReturn(hashOps);

    AnomalyAlert existingOpenAlert =
        AnomalyAlert.builder()
            .alertId("persisted-alert-1")
            .serviceId("auth-service")
            .metricName("cpu_usage")
            .value(92.0)
            .peakValue(92.0)
            .threshold(90.0)
            .severity("WARNING")
            .message("Existing alert")
            .timestamp(1000L)
            .lastSeenTimestamp(1000L)
            .occurrences(1L)
            .status(AlertStatus.OPEN)
            .build();
    when(hashOps.entries(TelemetryStateService.REDIS_ALERTS_HASH_KEY))
        .thenThrow(new RedisConnectionFailureException("Redis down"))
        .thenReturn(
            Map.of("persisted-alert-1", objectMapper.writeValueAsString(existingOpenAlert)));

    TelemetryStateService redisBackedService =
        new TelemetryStateService(properties, redisTemplate, objectMapper);

    assertThat(redisBackedService.getAlerts(null, 10)).isEmpty();

    TelemetryStreamEvent updatedEvent =
        redisBackedService.recordMetric(buildMetric("auth-service", "cpu_usage", 96.0, 2000L));

    assertThat(updatedEvent.eventType()).isEqualTo("ALERT_UPDATED");
    assertThat(updatedEvent.alert().alertId()).isEqualTo("persisted-alert-1");
    assertThat(updatedEvent.alert().occurrences()).isEqualTo(2L);
  }

  @Test
  void shouldDeduplicateActiveAlertsAndTrackPeakAndOccurrences() {
    TelemetryStreamEvent first =
        stateService.recordMetric(buildMetric("auth-service", "cpu_usage", 91.0, 1000L));
    TelemetryStreamEvent second =
        stateService.recordMetric(buildMetric("auth-service", "cpu_usage", 97.5, 2000L));
    TelemetryStreamEvent third =
        stateService.recordMetric(buildMetric("auth-service", "cpu_usage", 93.0, 3000L));

    assertThat(first.eventType()).isEqualTo("ALERT");
    assertThat(second.eventType()).isEqualTo("ALERT_UPDATED");
    assertThat(third.eventType()).isEqualTo("ALERT_UPDATED");

    String alertId = first.alert().alertId();
    assertThat(second.alert().alertId()).isEqualTo(alertId);
    assertThat(third.alert().alertId()).isEqualTo(alertId);
    assertThat(third.alert().occurrences()).isEqualTo(3L);
    assertThat(third.alert().value()).isEqualTo(93.0);
    assertThat(third.alert().peakValue()).isEqualTo(97.5);
    assertThat(third.alert().timestamp()).isEqualTo(1000L);
    assertThat(third.alert().lastSeenTimestamp()).isEqualTo(3000L);
    assertThat(stateService.getAlerts("auth-service", 10)).hasSize(1);
  }

  @Test
  void shouldEscalateWithoutDowngradingAndReopenAcknowledgedOnEscalation() {
    TelemetryStreamEvent warning =
        stateService.recordMetric(buildMetric("billing-service", "cpu_usage", 91.5, 1000L));
    String alertId = warning.alert().alertId();
    assertThat(warning.alert().severity()).isEqualTo("WARNING");

    Optional<AnomalyAlert> acked = stateService.acknowledgeAlert(alertId);
    assertThat(acked).isPresent();
    assertThat(acked.get().status()).isEqualTo(AlertStatus.ACKNOWLEDGED);
    assertThat(acked.get().acknowledgedAt()).isNotNull();

    // Another WARNING-level breach keeps ACKNOWLEDGED
    TelemetryStreamEvent stillAcked =
        stateService.recordMetric(buildMetric("billing-service", "cpu_usage", 92.0, 2000L));
    assertThat(stillAcked.alert().status()).isEqualTo(AlertStatus.ACKNOWLEDGED);

    // Escalating to CRITICAL reopens the alert and clears acknowledgedAt
    TelemetryStreamEvent escalated =
        stateService.recordMetric(buildMetric("billing-service", "cpu_usage", 96.0, 3000L));
    assertThat(escalated.alert().severity()).isEqualTo("CRITICAL");
    assertThat(escalated.alert().status()).isEqualTo(AlertStatus.OPEN);
    assertThat(escalated.alert().acknowledgedAt()).isNull();

    // Lower WARNING-level breach does NOT downgrade severity from CRITICAL
    TelemetryStreamEvent noDowngrade =
        stateService.recordMetric(buildMetric("billing-service", "cpu_usage", 91.0, 4000L));
    assertThat(noDowngrade.alert().severity()).isEqualTo("CRITICAL");
  }

  @Test
  void shouldAutoResolveAfterHealthyReadingsResetStreakOnBreachAndOpenNewAlertAfter() {
    TelemetryStreamEvent opened =
        stateService.recordMetric(buildMetric("checkout-service", "latency_ms", 600.0, 1000L));
    String firstAlertId = opened.alert().alertId();

    // 2 healthy readings (< 3 default) keep it OPEN
    TelemetryStreamEvent h1 =
        stateService.recordMetric(buildMetric("checkout-service", "latency_ms", 100.0, 2000L));
    TelemetryStreamEvent h2 =
        stateService.recordMetric(buildMetric("checkout-service", "latency_ms", 120.0, 3000L));
    assertThat(h1.eventType()).isEqualTo("METRIC");
    assertThat(h2.eventType()).isEqualTo("METRIC");
    assertThat(stateService.getAlerts("checkout-service", "active", 10)).hasSize(1);

    // A breach resets the healthy streak
    TelemetryStreamEvent relapsed =
        stateService.recordMetric(buildMetric("checkout-service", "latency_ms", 550.0, 4000L));
    assertThat(relapsed.eventType()).isEqualTo("ALERT_UPDATED");
    assertThat(relapsed.alert().alertId()).isEqualTo(firstAlertId);

    // Now 3 consecutive healthy readings resolve it
    assertThat(
            stateService
                .recordMetric(buildMetric("checkout-service", "latency_ms", 110.0, 5000L))
                .eventType())
        .isEqualTo("METRIC");
    assertThat(
            stateService
                .recordMetric(buildMetric("checkout-service", "latency_ms", 115.0, 6000L))
                .eventType())
        .isEqualTo("METRIC");
    TelemetryStreamEvent resolved =
        stateService.recordMetric(buildMetric("checkout-service", "latency_ms", 120.0, 7000L));

    assertThat(resolved.eventType()).isEqualTo("ALERT_RESOLVED");
    assertThat(resolved.alert()).isNotNull();
    assertThat(resolved.alert().alertId()).isEqualTo(firstAlertId);
    assertThat(resolved.alert().status()).isEqualTo(AlertStatus.RESOLVED);
    assertThat(resolved.alert().resolvedAt()).isEqualTo(7000L);

    // Subsequent breach creates a brand new alert
    TelemetryStreamEvent reopened =
        stateService.recordMetric(buildMetric("checkout-service", "latency_ms", 620.0, 8000L));
    assertThat(reopened.eventType()).isEqualTo("ALERT");
    assertThat(reopened.alert().alertId()).isNotEqualTo(firstAlertId);
    assertThat(reopened.alert().occurrences()).isEqualTo(1L);
    assertThat(stateService.getAlerts("checkout-service", "all", 10)).hasSize(2);
  }

  @Test
  void shouldAcknowledgeIdempotentlyAndRejectUnknownOrResolvedAlerts() {
    TelemetryStreamEvent event =
        stateService.recordMetric(buildMetric("gateway", "error_rate", 8.0, 1000L));
    String alertId = event.alert().alertId();

    assertThat(stateService.acknowledgeAlert("missing-id")).isEmpty();

    AnomalyAlert firstAck = stateService.acknowledgeAlert(alertId).orElseThrow();
    assertThat(firstAck.status()).isEqualTo(AlertStatus.ACKNOWLEDGED);

    AnomalyAlert secondAck = stateService.acknowledgeAlert(alertId).orElseThrow();
    assertThat(secondAck.acknowledgedAt()).isEqualTo(firstAck.acknowledgedAt());

    // Resolve via 3 healthy readings
    stateService.recordMetric(buildMetric("gateway", "error_rate", 1.0, 2000L));
    stateService.recordMetric(buildMetric("gateway", "error_rate", 1.0, 3000L));
    stateService.recordMetric(buildMetric("gateway", "error_rate", 1.0, 4000L));

    assertThatThrownBy(() -> stateService.acknowledgeAlert(alertId))
        .isInstanceOf(AlertAlreadyResolvedException.class);
  }

  @Test
  void shouldFilterByStatusAndPreserveActiveAlertsWhenTrimming() {
    // maxAlerts = 5 in setUp()
    // Create and resolve 4 alerts on svc-r1..svc-r4
    for (int i = 1; i <= 4; i++) {
      String svc = "svc-r" + i;
      stateService.recordMetric(buildMetric(svc, "cpu_usage", 95.0, i * 100L));
      stateService.recordMetric(buildMetric(svc, "cpu_usage", 30.0, i * 100L + 1));
      stateService.recordMetric(buildMetric(svc, "cpu_usage", 30.0, i * 100L + 2));
      stateService.recordMetric(buildMetric(svc, "cpu_usage", 30.0, i * 100L + 3));
    }

    // Create 3 active alerts (total created = 7 > maxAlerts 5; 2 oldest resolved should be trimmed)
    for (int i = 1; i <= 3; i++) {
      stateService.recordMetric(buildMetric("svc-a" + i, "cpu_usage", 95.0, 1000L + i));
    }

    assertThat(stateService.getAlerts(null, "active", 20)).hasSize(3);
    assertThat(stateService.getAlerts(null, "OPEN", 20)).hasSize(3);
    assertThat(stateService.getAlerts(null, "RESOLVED", 20)).hasSize(2);
    assertThat(stateService.getAlerts(null, "all", 20)).hasSize(5);

    assertThatThrownBy(() -> stateService.getAlerts(null, "invalid_status", 10))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void shouldPersistAndMergeDlqHistoryFromRedis() throws Exception {
    StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
    @SuppressWarnings("unchecked")
    ListOperations<String, String> listOps = mock(ListOperations.class);
    when(redisTemplate.opsForHash()).thenReturn(hashOps);
    when(redisTemplate.opsForList()).thenReturn(listOps);

    TelemetryStateService redisBackedService =
        new TelemetryStateService(properties, redisTemplate, objectMapper);
    redisBackedService.recordDlqMetric(buildMetric("local-dlq", "error_rate", 4.0, 2000L));

    DlqMetricRecord redisRecord =
        DlqMetricRecord.builder()
            .serviceId("redis-dlq")
            .metricName("error_rate")
            .value(5.0)
            .metricTimestamp(1000L)
            .receivedAtTimestamp(1001L)
            .build();

    when(listOps.range(TelemetryStateService.REDIS_DLQ_LIST_KEY, 0, properties.getMaxAlerts() - 1L))
        .thenReturn(List.of(objectMapper.writeValueAsString(redisRecord)));

    List<DlqMetricRecord> records = redisBackedService.getDlqRecords();
    assertThat(records).extracting(DlqMetricRecord::serviceId).contains("local-dlq", "redis-dlq");
    verify(listOps).leftPush(eq(TelemetryStateService.REDIS_DLQ_LIST_KEY), anyString());
  }

  private static SentinelMetric buildMetric(
      String serviceId, String metricName, double value, long timestamp) {
    return SentinelMetric.newBuilder()
        .setServiceId(serviceId)
        .setMetricName(metricName)
        .setValue(value)
        .setTimestamp(timestamp)
        .build();
  }
}
