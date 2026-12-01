package cl.duoc.pedidos360.bff.streaming.consumer;

import cl.duoc.pedidos360.bff.streaming.dto.AnalyticsMetricEventDTO;
import cl.duoc.pedidos360.bff.streaming.dto.OrderStreamEventDTO;
import cl.duoc.pedidos360.bff.streaming.service.StreamingAnalyticsService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumidor Kafka para Analítica en Tiempo Real (Consumer Group: cg-analytics-engine).
 * - Valida payloads con JSR-380 (@Valid).
 * - Usa MDC con X-Correlation-Id para logging contextual distribuido.
 * - Mantiene la lógica de negocio desacoplada en StreamingAnalyticsService.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class AnalyticsKafkaConsumer {

    private final StreamingAnalyticsService analyticsService;

    @KafkaListener(
            topics = "${app.kafka.topics.orders-events}",
            groupId = "cg-analytics-engine",
            containerFactory = "orderKafkaListenerContainerFactory"
    )
    public void onOrderStreamEvent(
            @Valid @Payload OrderStreamEventDTO event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
            @Header(name = "X-Correlation-Id", required = false) byte[] correlationBytes,
            Acknowledgment acknowledgment) {

        String correlationId = resolveCorrelationId(
                correlationBytes,
                "evt-",
                event != null ? event.getEventId() : null
        );

        MDC.put("correlationId", correlationId);
        try {
            log.info("[KAFKA-ANALYTICS] [{}] Consumiendo evento de órdenes: partition={}, offset={}, key='{}', eventType='{}'",
                    correlationId, partition, offset, key, event.getEventType());

            analyticsService.processOrderStreamEvent(event, partition, offset);
            acknowledgment.acknowledge();
        } finally {
            MDC.clear();
        }
    }

    @KafkaListener(
            topics = "${app.kafka.topics.analytics-metrics}",
            groupId = "cg-analytics-engine",
            containerFactory = "analyticsKafkaListenerContainerFactory"
    )
    public void onAnalyticsMetricEvent(
            @Valid @Payload AnalyticsMetricEventDTO metric,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
            @Header(name = "X-Correlation-Id", required = false) byte[] correlationBytes,
            Acknowledgment acknowledgment) {

        String correlationId = resolveCorrelationId(
                correlationBytes,
                "met-",
                metric != null ? metric.getMetricId() : null
        );

        MDC.put("correlationId", correlationId);
        try {
            log.info("[KAFKA-ANALYTICS] [{}] Consumiendo métrica: partition={}, offset={}, key='{}', category='{}'",
                    correlationId, partition, offset, key, metric.getCategory());

            analyticsService.processAnalyticsMetric(metric, partition, offset);
            acknowledgment.acknowledge();
        } finally {
            MDC.clear();
        }
    }

    @KafkaListener(
            topics = "${app.kafka.topics.orders-dlt}",
            groupId = "cg-dlt-monitor",
            containerFactory = "dltKafkaListenerContainerFactory"
    )
    public void onDltEvent(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment) {

        String detail = "Mensaje defectuoso capturado en DLT tras agotar reintentos. Payload=" + record.value();
        log.error("[KAFKA-DLT-LISTENER] DLT recibido -> topic='{}', partition={}, offset={}, key='{}', payload={}",
                record.topic(), record.partition(), record.offset(), record.key(), record.value());

        analyticsService.registerDltEvent(record.topic(), record.partition(), record.offset(), record.key(), record.value(), detail);
        acknowledgment.acknowledge();
    }

    private String resolveCorrelationId(byte[] correlationBytes, String prefix, String fallbackId) {
        if (correlationBytes != null && correlationBytes.length > 0) {
            return new String(correlationBytes, StandardCharsets.UTF_8);
        }
        if (fallbackId != null && !fallbackId.isBlank()) {
            return prefix + fallbackId.substring(0, Math.min(8, fallbackId.length()));
        }
        return "sin-corr";
    }
}
