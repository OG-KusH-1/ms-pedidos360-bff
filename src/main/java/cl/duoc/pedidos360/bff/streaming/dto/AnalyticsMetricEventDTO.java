package cl.duoc.pedidos360.bff.streaming.dto;

import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * DTO tipado con validación JSR-380 para eventos de analítica y telemetría en Kafka.
 * Tópico: pedidos360.analytics.metrics
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AnalyticsMetricEventDTO {

    @NotBlank(message = "El metricId es obligatorio para idempotencia")
    private String metricId;

    private String sourceService; // ms-pedidos360-bff | ms-productos360

    @NotBlank(message = "La categoría de métrica es obligatoria")
    private String category;      // ORDER_METRIC | PRODUCT_CREATED | STOCK_UPDATED

    private Long entityId;
    private String entityName;
    private BigDecimal amount;
    private Integer quantityDelta;
    private String details;
    private Instant timestamp;
}
