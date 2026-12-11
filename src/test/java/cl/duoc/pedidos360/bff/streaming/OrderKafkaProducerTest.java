package cl.duoc.pedidos360.bff.streaming;

import cl.duoc.pedidos360.bff.entity.Order;
import cl.duoc.pedidos360.bff.streaming.dto.AnalyticsMetricEventDTO;
import cl.duoc.pedidos360.bff.streaming.dto.OrderStreamEventDTO;
import cl.duoc.pedidos360.bff.streaming.producer.OrderKafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class OrderKafkaProducerTest {

    @Mock KafkaTemplate<String, Object> kafkaTemplate;
    OrderKafkaProducer producer;

    @BeforeEach
    void setUp() {
        producer = new OrderKafkaProducer(kafkaTemplate);
        ReflectionTestUtils.setField(producer, "ordersEventsTopic", "pedidos360.orders.events");
        ReflectionTestUtils.setField(producer, "analyticsMetricsTopic", "pedidos360.analytics.metrics");
        // El future nunca se completa: no se ejecuta el callback de logging
        lenient().when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(new CompletableFuture<SendResult<String, Object>>());
    }

    @SuppressWarnings("unchecked")
    private ProducerRecord<String, Object> captureSentRecord() {
        ArgumentCaptor<ProducerRecord<String, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        return captor.getValue();
    }

    @Test
    void publishOrderEvent_usaOrderIdComoKeyYTopicDeEventos() {
        Order order = Order.builder().id(42L).descripcion("Pedido").estado("ACEPTADO").build();

        producer.publishOrderEvent(order, "ORDER_ACCEPTED", "CREADO", "user@duoc.cl", false);

        ProducerRecord<String, Object> record = captureSentRecord();
        assertEquals("pedidos360.orders.events", record.topic());
        assertEquals("42", record.key());
    }

    @Test
    void publishOrderEvent_incluyeHeaderCorrelationId() {
        producer.publishOrderEvent(Order.builder().id(1L).estado("CREADO").descripcion("x").build(),
                "ORDER_CREATED", null, "u", false);

        Header header = captureSentRecord().headers().lastHeader("X-Correlation-Id");
        assertNotNull(header);
        assertTrue(new String(header.value(), StandardCharsets.UTF_8).startsWith("corr-"));
    }

    @Test
    void publishOrderEvent_construyeDtoConDatosDelPedido() {
        producer.publishOrderEvent(Order.builder().id(3L).descripcion("Desc").estado("ACEPTADO").build(),
                "ORDER_ACCEPTED", "CREADO", null, true);

        OrderStreamEventDTO dto = (OrderStreamEventDTO) captureSentRecord().value();
        assertEquals(3L, dto.getOrderId());
        assertEquals("ORDER_ACCEPTED", dto.getEventType());
        assertEquals("CREADO", dto.getEstadoAnterior());
        assertEquals("ACEPTADO", dto.getEstadoNuevo());
        assertEquals("sistema", dto.getUsuario(), "usuario nulo debe caer a 'sistema'");
        assertTrue(dto.isSimulateError());
        assertNotNull(dto.getEventId());
        assertNotNull(dto.getTimestamp());
    }

    @Test
    void publishAnalyticsMetric_usaTopicDeMetricasYKeyPorEntidad() {
        producer.publishAnalyticsMetric("ORDER_CREATED_METRIC", 9L, "Orden #9", null, null, "detalle");

        ProducerRecord<String, Object> record = captureSentRecord();
        assertEquals("pedidos360.analytics.metrics", record.topic());
        assertEquals("order-9", record.key());
        AnalyticsMetricEventDTO metric = (AnalyticsMetricEventDTO) record.value();
        assertEquals("ORDER_CREATED_METRIC", metric.getCategory());
        assertEquals(1, metric.getQuantityDelta());
        assertEquals(BigDecimal.ZERO, metric.getAmount());
        assertNotNull(record.headers().lastHeader("X-Correlation-Id"));
    }

    @Test
    void publishFastLoadEvent_enviaConKeyIndicada() {
        producer.publishFastLoadEvent("load-1", 1001L, "Carga");

        verify(kafkaTemplate).send(eq("pedidos360.orders.events"), eq("load-1"), any(OrderStreamEventDTO.class));
    }
}
