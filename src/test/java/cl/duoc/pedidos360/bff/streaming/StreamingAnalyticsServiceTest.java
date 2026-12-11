package cl.duoc.pedidos360.bff.streaming;

import cl.duoc.pedidos360.bff.streaming.dto.AnalyticsMetricEventDTO;
import cl.duoc.pedidos360.bff.streaming.dto.OrderStreamEventDTO;
import cl.duoc.pedidos360.bff.streaming.service.StreamingAnalyticsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StreamingAnalyticsServiceTest {

    StreamingAnalyticsService service;

    @BeforeEach
    void setUp() {
        service = new StreamingAnalyticsService();
    }

    private OrderStreamEventDTO event(String eventId, boolean simulateError) {
        return OrderStreamEventDTO.builder()
                .eventId(eventId).eventType("ORDER_CREATED").orderId(1L)
                .descripcion("d").estadoNuevo("CREADO").timestamp(Instant.now())
                .simulateError(simulateError).build();
    }

    @Test
    void processOrderStreamEvent_actualizaContadores() {
        service.processOrderStreamEvent(event("e1", false), 0, 10L);

        Map<String, Object> snap = service.getAnalyticsSnapshot();
        assertEquals(1L, snap.get("totalOrderEventsProcessed"));
        assertEquals(Map.of("ORDER_CREATED", 1L), snap.get("eventsByType"));
        assertEquals(Map.of("CREADO", 1L), snap.get("eventsByStatus"));
        assertEquals(1, ((List<?>) snap.get("recentEvents")).size());
    }

    @Test
    void processOrderStreamEvent_idempotencia_ignoraEventIdDuplicado() {
        service.processOrderStreamEvent(event("dup", false), 0, 1L);
        service.processOrderStreamEvent(event("dup", false), 0, 2L);

        Map<String, Object> snap = service.getAnalyticsSnapshot();
        assertEquals(1L, snap.get("totalOrderEventsProcessed"));
        assertEquals(1L, snap.get("totalDuplicatesIgnored"));
    }

    @Test
    void processOrderStreamEvent_simulateError_lanzaExcepcion() {
        assertThrows(IllegalStateException.class, () -> service.processOrderStreamEvent(event("e2", true), 0, 1L));
        assertEquals(0L, service.getAnalyticsSnapshot().get("totalOrderEventsProcessed"));
    }

    @Test
    void processOrderStreamEvent_payloadInvalido_lanzaIllegalArgument() {
        OrderStreamEventDTO sinOrderId = OrderStreamEventDTO.builder().eventId("x").eventType("T").build();
        assertThrows(IllegalArgumentException.class, () -> service.processOrderStreamEvent(sinOrderId, 0, 1L));
        assertThrows(IllegalArgumentException.class, () -> service.processOrderStreamEvent(null, 0, 1L));
    }

    @Test
    void processAnalyticsMetric_cuentaYDeduplicaPorMetricId() {
        AnalyticsMetricEventDTO metric = AnalyticsMetricEventDTO.builder()
                .metricId("m1").category("ORDER_CREATED_METRIC").sourceService("bff").build();

        service.processAnalyticsMetric(metric, 0, 1L);
        service.processAnalyticsMetric(metric, 0, 2L);

        Map<String, Object> snap = service.getAnalyticsSnapshot();
        assertEquals(1L, snap.get("totalMetricEventsProcessed"));
        assertEquals(1L, snap.get("totalDuplicatesIgnored"));
    }

    @Test
    void processAnalyticsMetric_sinCategoria_lanzaIllegalArgument() {
        AnalyticsMetricEventDTO metric = AnalyticsMetricEventDTO.builder().metricId("m2").build();
        assertThrows(IllegalArgumentException.class, () -> service.processAnalyticsMetric(metric, 0, 1L));
    }

    @Test
    void registerDltEvent_seCapturaYSePuedeDrenar() {
        service.registerDltEvent("pedidos360.orders.events.dlt", 1, 5L, "42", "payload", "fallo");

        assertEquals(1, service.getCapturedDltEvents().size());
        assertEquals(1L, service.getAnalyticsSnapshot().get("totalDltEvents"));

        List<Map<String, Object>> drained = service.drainCapturedDltEvents();
        assertEquals(1, drained.size());
        assertEquals("42", drained.get(0).get("key"));
        assertTrue(service.getCapturedDltEvents().isEmpty());
    }

    @Test
    void recentEvents_estaAcotadoA25() {
        for (int i = 0; i < 40; i++) {
            service.processOrderStreamEvent(event("id-" + i, false), 0, i);
        }
        assertEquals(25, ((List<?>) service.getAnalyticsSnapshot().get("recentEvents")).size());
        assertEquals(40L, service.getAnalyticsSnapshot().get("totalOrderEventsProcessed"));
    }
}
