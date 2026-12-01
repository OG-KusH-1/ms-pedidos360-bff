package cl.duoc.pedidos360.bff.streaming.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * DTO tipado con validación JSR-380 para eventos de streaming de órdenes en Apache Kafka.
 * Tópico: pedidos360.orders.events
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderStreamEventDTO {

    @NotBlank(message = "El eventId es obligatorio para idempotencia")
    private String eventId;

    @NotBlank(message = "El eventType es obligatorio")
    private String eventType; // ORDER_CREATED, ORDER_ACCEPTED, ORDER_STATUS_CHANGED

    @NotNull(message = "El orderId no puede ser nulo")
    private Long orderId;

    private String descripcion;
    private String estadoAnterior;
    private String estadoNuevo;
    private String usuario;
    private Instant timestamp;
    private boolean simulateError; // Para demostrar reintentos exponenciales y envío a DLT
}
