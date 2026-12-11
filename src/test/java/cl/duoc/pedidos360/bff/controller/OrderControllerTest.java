package cl.duoc.pedidos360.bff.controller;

import cl.duoc.pedidos360.bff.entity.Order;
import cl.duoc.pedidos360.bff.messaging.publisher.OrderEventPublisher;
import cl.duoc.pedidos360.bff.repository.OrderRepository;
import cl.duoc.pedidos360.bff.streaming.producer.OrderKafkaProducer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.oauth2.jwt.Jwt;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Pruebas unitarias de OrderController (sin contexto Spring, sin Oracle/Kafka/RabbitMQ). */
@ExtendWith(MockitoExtension.class)
class OrderControllerTest {

    @Mock OrderRepository orderRepository;
    @Mock OrderEventPublisher orderEventPublisher;
    @Mock OrderKafkaProducer orderKafkaProducer;

    OrderController controller;
    Jwt jwt;

    @BeforeEach
    void setUp() {
        controller = new OrderController(orderRepository, orderEventPublisher, orderKafkaProducer);
        jwt = Jwt.withTokenValue("token")
                .header("alg", "none")
                .claim("preferred_username", "operador@duoc.cl")
                .claim("oid", "oid-123")
                .issuedAt(Instant.now())
                .expiresAt(Instant.now().plusSeconds(3600))
                .build();
    }

    private Order order(Long id, String estado) {
        return Order.builder().id(id).descripcion("Pedido " + id).estado(estado).build();
    }

    @Test
    void getAllOrders_devuelveListaDelRepositorio() {
        when(orderRepository.findAll()).thenReturn(List.of(order(1L, "CREADO"), order(2L, "ACEPTADO")));

        ResponseEntity<List<Order>> response = controller.getAllOrders(jwt);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(2, response.getBody().size());
    }

    @Test
    void getOrderById_existente_devuelve200() {
        when(orderRepository.findById(1L)).thenReturn(Optional.of(order(1L, "CREADO")));

        ResponseEntity<Order> response = controller.getOrderById(1L, jwt);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(1L, response.getBody().getId());
    }

    @Test
    void getOrderById_inexistente_devuelve404() {
        when(orderRepository.findById(99L)).thenReturn(Optional.empty());

        assertEquals(HttpStatus.NOT_FOUND, controller.getOrderById(99L, jwt).getStatusCode());
    }

    @Test
    void createOrder_guardaYPublicaEventoKafka() {
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> {
            Order o = inv.getArgument(0);
            o.setId(10L);
            return o;
        });

        ResponseEntity<Order> response = controller.createOrder(Map.of("descripcion", "Pizza"), jwt);

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        assertEquals("CREADO", response.getBody().getEstado());
        assertEquals("Pizza", response.getBody().getDescripcion());
        verify(orderKafkaProducer).publishOrderEvent(any(Order.class), eq("ORDER_CREATED"), isNull(),
                eq("operador@duoc.cl"), eq(false));
        verify(orderKafkaProducer).publishAnalyticsMetric(eq("ORDER_CREATED_METRIC"), eq(10L), anyString(),
                isNull(), eq(1), anyString());
        verifyNoInteractions(orderEventPublisher);
    }

    @Test
    void createOrder_sinJwt_usaUsuarioAnonimo() {
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        controller.createOrder(Map.of(), null);

        verify(orderKafkaProducer).publishOrderEvent(any(Order.class), eq("ORDER_CREATED"), isNull(),
                eq("anonimo"), eq(false));
    }

    @Test
    void updateStatus_aceptado_disparaPublisherRabbitYKafka() {
        Order existing = order(5L, "CREADO");
        when(orderRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(orderRepository.save(existing)).thenReturn(existing);

        ResponseEntity<?> response = controller.updateOrderStatus(5L, Map.of("estado", "aceptado"), jwt);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(orderEventPublisher).publishOrderAccepted(existing);
        verify(orderKafkaProducer).publishOrderEvent(existing, "ORDER_ACCEPTED", "CREADO", "operador@duoc.cl", false);
    }

    @Test
    void updateStatus_otroEstado_noPublicaEnRabbit() {
        Order existing = order(5L, "CREADO");
        when(orderRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(orderRepository.save(existing)).thenReturn(existing);

        controller.updateOrderStatus(5L, Map.of("estado", "EN_PREPARACION"), jwt);

        verifyNoInteractions(orderEventPublisher);
        verify(orderKafkaProducer).publishOrderEvent(existing, "ORDER_STATUS_CHANGED", "CREADO", "operador@duoc.cl", false);
    }

    @Test
    void updateStatus_despacharSinAceptar_devuelve400() {
        when(orderRepository.findById(5L)).thenReturn(Optional.of(order(5L, "CREADO")));

        ResponseEntity<?> response = controller.updateOrderStatus(5L, Map.of("estado", "DESPACHADO"), jwt);

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        verify(orderRepository, never()).save(any());
    }

    @Test
    void updateStatus_sinEstado_devuelve400() {
        ResponseEntity<?> response = controller.updateOrderStatus(5L, Map.of(), jwt);

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        verifyNoInteractions(orderRepository);
    }

    @Test
    void updateStatus_inexistente_devuelve404() {
        when(orderRepository.findById(5L)).thenReturn(Optional.empty());

        assertEquals(HttpStatus.NOT_FOUND,
                controller.updateOrderStatus(5L, Map.of("estado", "ACEPTADO"), jwt).getStatusCode());
    }

    @Test
    void updateOrder_actualizaCamposYPublicaOrderUpdated() {
        Order existing = order(7L, "CREADO");
        when(orderRepository.findById(7L)).thenReturn(Optional.of(existing));
        when(orderRepository.save(existing)).thenReturn(existing);

        ResponseEntity<?> response = controller.updateOrder(7L,
                Map.of("descripcion", "Nueva desc", "estado", "aceptado"), jwt);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        Order body = (Order) response.getBody();
        assertEquals("Nueva desc", body.getDescripcion());
        assertEquals("ACEPTADO", body.getEstado());
        verify(orderKafkaProducer).publishOrderEvent(existing, "ORDER_UPDATED", "CREADO", "operador@duoc.cl", false);
    }

    @Test
    void updateOrder_soloDescripcion_mantieneEstado() {
        Order existing = order(7L, "CREADO");
        when(orderRepository.findById(7L)).thenReturn(Optional.of(existing));
        when(orderRepository.save(existing)).thenReturn(existing);

        controller.updateOrder(7L, Map.of("descripcion", "Solo texto"), jwt);

        assertEquals("CREADO", existing.getEstado());
        assertEquals("Solo texto", existing.getDescripcion());
    }

    @Test
    void updateOrder_inexistente_devuelve404SinPublicar() {
        when(orderRepository.findById(7L)).thenReturn(Optional.empty());

        ResponseEntity<?> response = controller.updateOrder(7L, Map.of("estado", "ACEPTADO"), jwt);

        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
        verifyNoInteractions(orderKafkaProducer);
    }

    @Test
    void deleteOrder_existente_publicaOrderDeletedAntesDeBorrar() {
        Order existing = order(8L, "CREADO");
        when(orderRepository.findById(8L)).thenReturn(Optional.of(existing));

        ResponseEntity<Void> response = controller.deleteOrder(8L, jwt);

        assertEquals(HttpStatus.NO_CONTENT, response.getStatusCode());
        InOrder inOrder = inOrder(orderKafkaProducer, orderRepository);
        inOrder.verify(orderKafkaProducer).publishOrderEvent(eq(existing), eq("ORDER_DELETED"), anyString(),
                eq("operador@duoc.cl"), anyBoolean());
        inOrder.verify(orderRepository).delete(existing);
    }

    @Test
    void deleteOrder_inexistente_devuelve404() {
        when(orderRepository.findById(8L)).thenReturn(Optional.empty());

        assertEquals(HttpStatus.NOT_FOUND, controller.deleteOrder(8L, jwt).getStatusCode());
        verify(orderRepository, never()).delete(any());
        verifyNoInteractions(orderKafkaProducer);
    }
}
