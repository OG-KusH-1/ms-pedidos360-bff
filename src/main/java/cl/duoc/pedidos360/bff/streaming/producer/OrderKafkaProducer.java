package cl.duoc.pedidos360.bff.streaming.producer;

import cl.duoc.pedidos360.bff.entity.Order;
import cl.duoc.pedidos360.bff.streaming.dto.AnalyticsMetricEventDTO;
import cl.duoc.pedidos360.bff.streaming.dto.OrderStreamEventDTO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/**
 * Productor Kafka para eventos de streaming de órdenes y métricas en tiempo real.
 * Adjunta X-Correlation-Id en Headers para observabilidad distribuida (MDC).
 * Complementa la arquitectura RabbitMQ existente sin afectarla.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderKafkaProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.orders-events}")
    private String ordersEventsTopic;

    @Value("${app.kafka.topics.analytics-metrics}")
    private String analyticsMetricsTopic;

    /**
     * Publica un evento de ciclo de vida de pedido en el tópico pedidos360.orders.events.
     * Usa orderId como key para garantizar orden cronológico dentro de la misma partición.
     */
    public void publishOrderEvent(Order order, String eventType, String estadoAnterior, String usuario, boolean simulateError) {
        String key = order.getId() != null ? String.valueOf(order.getId()) : null;
        String eventId = UUID.randomUUID().toString();
        String correlationId = "corr-" + eventId.substring(0, 8);

        OrderStreamEventDTO event = OrderStreamEventDTO.builder()
                .eventId(eventId)
                .eventType(eventType)
                .orderId(order.getId())
                .descripcion(order.getDescripcion())
                .estadoAnterior(estadoAnterior)
                .estadoNuevo(order.getEstado())
                .usuario(usuario != null ? usuario : "sistema")
                .timestamp(Instant.now())
                .simulateError(simulateError)
                .build();

        ProducerRecord<String, Object> record = new ProducerRecord<>(ordersEventsTopic, key, event);
        record.headers().add(new RecordHeader("X-Correlation-Id", correlationId.getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[KAFKA-PRODUCER] [{}] Error enviando evento {} para orden #{}: {}",
                        correlationId, eventType, order.getId(), ex.getMessage());
            } else {
                log.info("[KAFKA-PRODUCER] [{}] Evento {} publicado en topic='{}', partition={}, offset={}, key='{}'",
                        correlationId,
                        eventType,
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        key);
            }
        });
    }

    /**
     * Envío rápido de carga (batching con batch.size=32KB y linger.ms=20) para pruebas de throughput y Consumer Lag.
     */
    public void publishFastLoadEvent(String key, Long orderId, String descripcion) {
        OrderStreamEventDTO event = OrderStreamEventDTO.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("LOAD_TEST_EVENT")
                .orderId(orderId)
                .descripcion(descripcion)
                .estadoAnterior("CREADO")
                .estadoNuevo("ACEPTADO")
                .usuario("load-tester")
                .timestamp(Instant.now())
                .simulateError(false)
                .build();

        kafkaTemplate.send(ordersEventsTopic, key, event);
    }

    /**
     * Publica una métrica de analítica al tópico pedidos360.analytics.metrics.
     */
    public void publishAnalyticsMetric(String category, Long entityId, String entityName, BigDecimal amount, Integer delta, String details) {
        String key = entityId != null ? "order-" + entityId : UUID.randomUUID().toString();
        String metricId = UUID.randomUUID().toString();
        String correlationId = "corr-" + metricId.substring(0, 8);

        AnalyticsMetricEventDTO metric = AnalyticsMetricEventDTO.builder()
                .metricId(metricId)
                .sourceService("ms-pedidos360-bff")
                .category(category)
                .entityId(entityId)
                .entityName(entityName)
                .amount(amount != null ? amount : BigDecimal.ZERO)
                .quantityDelta(delta != null ? delta : 1)
                .details(details)
                .timestamp(Instant.now())
                .build();

        ProducerRecord<String, Object> record = new ProducerRecord<>(analyticsMetricsTopic, key, metric);
        record.headers().add(new RecordHeader("X-Correlation-Id", correlationId.getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[KAFKA-PRODUCER] [{}] Error enviando métrica {}: {}", correlationId, category, ex.getMessage());
            } else {
                log.info("[KAFKA-PRODUCER] [{}] Métrica '{}' publicada en topic='{}', partition={}, offset={}",
                        correlationId,
                        category,
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
