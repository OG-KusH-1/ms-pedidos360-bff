package cl.duoc.pedidos360.bff.streaming.topology;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.Map;

/**
 * Topología de Apache Kafka Streams (Guía 3.2.2 + PPT 3.1.2).
 * Procesa el flujo continuo de pedidos en tiempo real sin clúster externo (Spark/Flink):
 * - Stateless: filter() de eventos válidos + peek() trazabilidad + mapValues() alertas.
 * - Stateful + Windowing: groupByKey() + windowedBy(Tumbling Window 5 min) + count() en RocksDB State Store.
 */
@Configuration
@RequiredArgsConstructor
@Slf4j
public class OrderStreamTopology {

    private final ObjectMapper objectMapper;

    @Value("${app.kafka.topics.orders-events}")
    private String ordersEventsTopic;

    @Value("${app.kafka.topics.orders-alerts}")
    private String ordersAlertsTopic;

    @Bean
    public KStream<String, String> buildOrderProcessingTopology(StreamsBuilder streamsBuilder) {
        KStream<String, String> sourceStream = streamsBuilder.stream(
                ordersEventsTopic,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // 1. Operación Stateless: filter() para descartar mensajes nulos o errores simulados
        KStream<String, String> validOrdersStream = sourceStream
                .filter((key, value) -> {
                    if (value == null || value.isBlank()) return false;
                    try {
                        JsonNode node = objectMapper.readTree(value);
                        return !node.path("simulateError").asBoolean(false);
                    } catch (Exception e) {
                        return false;
                    }
                })
                .peek((key, value) -> log.debug("[KAFKA-STREAMS] Procesando evento en topología key='{}'", key));

        // 2. Rama de Alertas Operacionales (mapValues -> tópico pedidos360.orders.alerts)
        validOrdersStream
                .filter((key, value) -> value.contains("ORDER_ACCEPTED") || value.contains("ACEPTADO") || value.contains("LOAD_TEST_EVENT"))
                .mapValues(value -> {
                    try {
                        JsonNode node = objectMapper.readTree(value);
                        String type = node.path("eventType").asText("ORDER_EVENT");
                        String orderId = node.path("orderId").asText("N/A");
                        return objectMapper.writeValueAsString(Map.of(
                                "alerta", "EVENTO_RELEVANTE",
                                "orderId", orderId,
                                "tipo", type,
                                "estado", "PROCESANDO_EN_COCINA"
                        ));
                    } catch (Exception e) {
                        return "{\"alerta\":\"EVENTO_RELEVANTE\"}";
                    }
                })
                .to(ordersAlertsTopic, Produced.with(Serdes.String(), Serdes.String()));

        // 3. Operación Stateful con Tumbling Window (Ventana fija de 5 minutos usando State Store interno RocksDB)
        validOrdersStream
                .groupBy((key, value) -> key != null ? key : "sin-key", Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
                .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as("orders-window-count-store")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long()))
                .toStream()
                .peek((windowedKey, count) -> log.debug(
                        "[KAFKA-STREAMS-WINDOW] Key='{}' Ventana=[{} - {}] -> Eventos acumulados={}",
                        windowedKey.key(),
                        windowedKey.window().startTime(),
                        windowedKey.window().endTime(),
                        count
                ));

        return sourceStream;
    }
}
