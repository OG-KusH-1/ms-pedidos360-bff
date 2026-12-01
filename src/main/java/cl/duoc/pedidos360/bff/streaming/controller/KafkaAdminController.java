package cl.duoc.pedidos360.bff.streaming.controller;

import cl.duoc.pedidos360.bff.entity.Order;
import cl.duoc.pedidos360.bff.streaming.dto.KafkaTopicRequestDTO;
import cl.duoc.pedidos360.bff.streaming.producer.OrderKafkaProducer;
import cl.duoc.pedidos360.bff.streaming.service.KafkaAdminService;
import cl.duoc.pedidos360.bff.streaming.service.StreamingAnalyticsService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/**
 * REST Controller Administrador de Apache Kafka y Streaming Analytics.
 * Expone operaciones para administrar tópicos/configuraciones, inspeccionar Consumer Groups + Lag,
 * ejecutar pruebas de carga (Tuning) y reprocesar mensajes desde la DLT.
 */
@RestController
@RequestMapping("/api/admin/kafka")
@RequiredArgsConstructor
@Slf4j
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;
    private final StreamingAnalyticsService analyticsService;
    private final OrderKafkaProducer orderKafkaProducer;

    @GetMapping("/topics")
    public ResponseEntity<?> listTopics() {
        try {
            List<Map<String, Object>> topics = kafkaAdminService.listTopics();
            return ResponseEntity.ok(topics);
        } catch (Exception e) {
            log.error("[KAFKA-ADMIN-API] Error listando tópicos: {}", e.getMessage());
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", "No se pudo conectar al clúster Kafka: " + e.getMessage()));
        }
    }

    @PostMapping("/topics")
    public ResponseEntity<?> createTopic(@Valid @RequestBody KafkaTopicRequestDTO req) {
        try {
            kafkaAdminService.createTopic(req);
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                    "message", "Tópico '" + req.getName() + "' creado exitosamente",
                    "partitions", req.getPartitions(),
                    "replicationFactor", req.getReplicationFactor(),
                    "retentionMs", req.getRetentionMs(),
                    "retentionBytes", req.getRetentionBytes(),
                    "cleanupPolicy", req.getCleanupPolicy()
            ));
        } catch (Exception e) {
            log.error("[KAFKA-ADMIN-API] Error creando tópico '{}': {}", req.getName(), e.getMessage());
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @PutMapping("/topics/{name}/config")
    public ResponseEntity<?> updateTopicConfig(
            @PathVariable String name,
            @RequestBody Map<String, String> body) {
        try {
            String retentionMs = body.get("retentionMs");
            String retentionBytes = body.get("retentionBytes");
            String cleanupPolicy = body.get("cleanupPolicy");
            kafkaAdminService.updateTopicConfig(name, retentionMs, retentionBytes, cleanupPolicy);
            return ResponseEntity.ok(Map.of(
                    "message", "Configuración actualizada para '" + name + "'",
                    "retentionMs", retentionMs != null ? retentionMs : "sin cambio",
                    "retentionBytes", retentionBytes != null ? retentionBytes : "sin cambio",
                    "cleanupPolicy", cleanupPolicy != null ? cleanupPolicy : "sin cambio"
            ));
        } catch (Exception e) {
            log.error("[KAFKA-ADMIN-API] Error modificando tópico '{}': {}", name, e.getMessage());
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @DeleteMapping("/topics/{name}")
    public ResponseEntity<?> deleteTopic(@PathVariable String name) {
        try {
            kafkaAdminService.deleteTopic(name);
            return ResponseEntity.ok(Map.of("message", "Tópico '" + name + "' eliminado exitosamente"));
        } catch (Exception e) {
            log.error("[KAFKA-ADMIN-API] Error eliminando tópico '{}': {}", name, e.getMessage());
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/consumer-groups")
    public ResponseEntity<?> listConsumerGroups() {
        try {
            return ResponseEntity.ok(kafkaAdminService.listConsumerGroups());
        } catch (Exception e) {
            log.error("[KAFKA-ADMIN-API] Error listando consumer groups: {}", e.getMessage());
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/analytics")
    public ResponseEntity<Map<String, Object>> getStreamingAnalytics() {
        return ResponseEntity.ok(analyticsService.getAnalyticsSnapshot());
    }

    /**
     * Emite un evento válido o simula un error para demostrar ExponentialBackOff y DLT.
     */
    @PostMapping("/simulate")
    public ResponseEntity<?> simulateStreamEvent(@RequestBody Map<String, Object> body) {
        boolean simulateError = Boolean.TRUE.equals(body.get("simulateError"));
        Long orderId = body.get("orderId") != null ? Long.valueOf(body.get("orderId").toString()) : 777L;
        String descripcion = body.get("descripcion") != null
                ? body.get("descripcion").toString()
                : (simulateError ? "Payload defectuoso de prueba (ExponentialBackOff -> DLT)" : "Evento de streaming simulado desde Consola Kafka");

        Order demoOrder = Order.builder()
                .id(orderId)
                .descripcion(descripcion)
                .estado(simulateError ? "ERROR_SIMULADO" : "ACEPTADO")
                .build();

        String eventType = simulateError ? "ORDER_SIMULATED_ERROR" : "ORDER_STREAM_TEST";
        orderKafkaProducer.publishOrderEvent(demoOrder, eventType, "CREADO", "admin-console", simulateError);
        if (!simulateError) {
            orderKafkaProducer.publishAnalyticsMetric("STREAM_TEST_METRIC", orderId, "Simulación #" + orderId, null, 1, descripcion);
        }

        return ResponseEntity.accepted().body(Map.of(
                "message", simulateError
                        ? "Evento con error simulado publicado. Ejecutará ExponentialBackOff (1s -> 2s) y aterrizará en pedidos360.orders.events.dlt"
                        : "Evento de streaming publicado correctamente en pedidos360.orders.events",
                "simulateError", simulateError,
                "orderId", orderId
        ));
    }

    /**
     * Generador de carga (Guía 3.3.2): mide throughput usando batch.size=32KB, linger.ms=20 y snappy,
     * permitiendo observar particionamiento y Consumer Lag en tiempo real.
     */
    @PostMapping("/load-test")
    public ResponseEntity<?> runLoadTest(@RequestBody(required = false) Map<String, Object> body) {
        int count = (body != null && body.get("count") != null)
                ? Math.min(Integer.parseInt(body.get("count").toString()), 5000)
                : 500;
        boolean useFixedKey = body != null && Boolean.TRUE.equals(body.get("fixedKey"));

        long startTime = System.currentTimeMillis();
        IntStream.range(0, count).parallel().forEach(i -> {
            String key = useFixedKey ? "orden-fija-555" : "load-" + (i % 6);
            orderKafkaProducer.publishFastLoadEvent(key, (long) (1000 + i), "Carga streaming #" + i);
        });
        long duration = Math.max(1L, System.currentTimeMillis() - startTime);
        double throughput = count / (duration / 1000.0);

        log.info("[KAFKA-LOAD-TEST] Completados {} eventos en {} ms (Throughput: {} msg/sec)",
                count, duration, String.format("%.2f", throughput));

        return ResponseEntity.ok(Map.of(
                "count", count,
                "durationMs", duration,
                "throughputMsgSec", Math.round(throughput * 100.0) / 100.0,
                "message", String.format("Carga completada: %d mensajes en %d ms (%.2f msg/sec)", count, duration, throughput)
        ));
    }

    /**
     * Lista eventos capturados en la DLT pendientes de reprocesamiento.
     */
    @GetMapping("/dlt")
    public ResponseEntity<List<Map<String, Object>>> listCapturedDlt() {
        return ResponseEntity.ok(analyticsService.getCapturedDltEvents());
    }

    /**
     * Herramienta de Reprocesamiento desde DLT (PPT 3.3.3 pág. 8):
     * Reinyecta mensajes fallidos corregidos hacia pedidos360.orders.events.
     */
    @PostMapping("/dlt/reprocess")
    public ResponseEntity<?> reprocessDltEvents() {
        List<Map<String, Object>> toReprocess = analyticsService.drainCapturedDltEvents();
        if (toReprocess.isEmpty()) {
            return ResponseEntity.ok(Map.of(
                    "reprocessedCount", 0,
                    "message", "No hay mensajes pendientes en la DLT para reprocesar."
            ));
        }

        int count = 0;
        for (Map<String, Object> entry : toReprocess) {
            long orderId = 800L + count;
            Order recoveredOrder = Order.builder()
                    .id(orderId)
                    .descripcion("Evento recuperado y reprocesado desde DLT (origen offset " + entry.get("offset") + ")")
                    .estado("ACEPTADO")
                    .build();
            orderKafkaProducer.publishOrderEvent(recoveredOrder, "ORDER_DLT_REPROCESSED", "DLT", "dlt-reprocessor", false);
            count++;
        }

        return ResponseEntity.ok(Map.of(
                "reprocessedCount", count,
                "message", "Se reprocesaron " + count + " mensajes desde la DLT hacia pedidos360.orders.events"
        ));
    }
}
