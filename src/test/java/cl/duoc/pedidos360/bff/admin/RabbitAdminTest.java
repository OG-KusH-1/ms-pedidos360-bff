package cl.duoc.pedidos360.bff.admin;

import cl.duoc.pedidos360.bff.admin.controller.RabbitAdminController;
import cl.duoc.pedidos360.bff.admin.dto.BindingInfoDto;
import cl.duoc.pedidos360.bff.admin.dto.CreateBindingDto;
import cl.duoc.pedidos360.bff.admin.dto.CreateExchangeDto;
import cl.duoc.pedidos360.bff.admin.dto.CreateQueueDto;
import cl.duoc.pedidos360.bff.admin.dto.ExchangeInfoDto;
import cl.duoc.pedidos360.bff.admin.dto.QueueInfoDto;
import cl.duoc.pedidos360.bff.admin.exception.GlobalExceptionHandler;
import cl.duoc.pedidos360.bff.admin.service.RabbitAdminService;
import cl.duoc.pedidos360.bff.admin.service.RabbitAdminServiceImpl;
import cl.duoc.pedidos360.bff.messaging.publisher.OrderEventPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Queue;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withServerError;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class RabbitAdminTest {

    @Mock AmqpAdmin amqpAdmin;
    @Mock RabbitAdminService rabbitAdminService;
    @Mock OrderEventPublisher orderEventPublisher;

    RabbitAdminServiceImpl service;
    MockRestServiceServer server;

    @BeforeEach
    void setUp() {
        service = new RabbitAdminServiceImpl(amqpAdmin);
        RestClient.Builder builder = RestClient.builder().baseUrl("http://rabbit:15672");
        server = MockRestServiceServer.bindTo(builder).build();
        ReflectionTestUtils.setField(service, "managementClient", builder.build());
        ReflectionTestUtils.setField(service, "managementUrl", "http://rabbit:15672");
    }

    // ---------- Servicio ----------

    @Test
    void createQueue_declaraColaConDeadLetterYDevuelveInfo() {
        when(amqpAdmin.declareQueue(any(Queue.class))).thenReturn("q.test");
        when(amqpAdmin.getQueueProperties("q.test")).thenReturn(new Properties());

        CreateQueueDto dto = new CreateQueueDto();
        dto.setName("q.test");
        dto.setDeadLetterExchange("cmd.dead.dlx");
        dto.setDeadLetterRoutingKey("q.test.dlq");

        QueueInfoDto info = service.createQueue(dto);

        ArgumentCaptor<Queue> captor = ArgumentCaptor.forClass(Queue.class);
        verify(amqpAdmin).declareQueue(captor.capture());
        assertEquals("cmd.dead.dlx", captor.getValue().getArguments().get("x-dead-letter-exchange"));
        assertEquals("q.test.dlq", captor.getValue().getArguments().get("x-dead-letter-routing-key"));
        assertEquals("q.test", info.getName());
    }

    @Test
    void getQueueInfo_colaInexistente_devuelveEstadoNoEncontrada() {
        when(amqpAdmin.getQueueProperties("nada")).thenReturn(null);

        assertEquals("NO_ENCONTRADA_O_INACTIVA", service.getQueueInfo("nada").getStatus());
    }

    @Test
    void createExchange_topic_declaraTopicExchange() {
        CreateExchangeDto dto = new CreateExchangeDto();
        dto.setName("ex.test");
        dto.setType("topic");

        service.createExchange(dto);

        ArgumentCaptor<Exchange> captor = ArgumentCaptor.forClass(Exchange.class);
        verify(amqpAdmin).declareExchange(captor.capture());
        assertEquals("topic", captor.getValue().getType());
        assertEquals("ex.test", captor.getValue().getName());
    }

    @Test
    void createBinding_declaraBindingColaExchange() {
        CreateBindingDto dto = new CreateBindingDto();
        dto.setQueueName("q.cmd.email");
        dto.setExchangeName("cmd.direct");
        dto.setRoutingKey("email.send");

        service.createBinding(dto);

        ArgumentCaptor<Binding> captor = ArgumentCaptor.forClass(Binding.class);
        verify(amqpAdmin).declareBinding(captor.capture());
        assertEquals("q.cmd.email", captor.getValue().getDestination());
        assertEquals("cmd.direct", captor.getValue().getExchange());
        assertEquals("email.send", captor.getValue().getRoutingKey());
    }

    @Test
    void deleteBinding_delegaRemoveBindingEnAmqpAdmin() {
        service.deleteBinding("cmd.direct", "q.cmd.email", "email.send");

        ArgumentCaptor<Binding> captor = ArgumentCaptor.forClass(Binding.class);
        verify(amqpAdmin).removeBinding(captor.capture());
        assertEquals(Binding.DestinationType.QUEUE, captor.getValue().getDestinationType());
        assertEquals("cmd.direct", captor.getValue().getExchange());
        assertEquals("q.cmd.email", captor.getValue().getDestination());
        assertEquals("email.send", captor.getValue().getRoutingKey());
    }

    @Test
    void deleteQueue_errorEnBroker_devuelveFalse() {
        when(amqpAdmin.deleteQueue("q")).thenThrow(new RuntimeException("boom"));
        assertFalse(service.deleteQueue("q", false, false));
    }

    @Test
    void listExchanges_excluyeDefaultYAmq() {
        server.expect(requestTo("http://rabbit:15672/api/exchanges/%2F"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess("""
                        [{"name":"","type":"direct","durable":true,"auto_delete":false},
                         {"name":"amq.direct","type":"direct","durable":true,"auto_delete":false},
                         {"name":"cmd.direct","type":"direct","durable":true,"auto_delete":false},
                         {"name":"cmd.topic","type":"topic","durable":false,"auto_delete":true}]
                        """, MediaType.APPLICATION_JSON));

        List<ExchangeInfoDto> result = service.listExchanges();

        assertEquals(2, result.size());
        assertEquals("cmd.direct", result.get(0).getName());
        assertTrue(result.get(1).isAutoDelete());
        assertFalse(result.get(1).isDurable());
        server.verify();
    }

    @Test
    void listBindings_excluyeExchangeDefault() {
        server.expect(requestTo("http://rabbit:15672/api/bindings/%2F"))
                .andRespond(withSuccess("""
                        [{"source":"","destination":"q.cmd.email","destination_type":"queue","routing_key":"q.cmd.email"},
                         {"source":"cmd.direct","destination":"q.cmd.email","destination_type":"queue","routing_key":"email.send"}]
                        """, MediaType.APPLICATION_JSON));

        List<BindingInfoDto> result = service.listBindings();

        assertEquals(1, result.size());
        assertEquals("cmd.direct", result.get(0).getSource());
        assertEquals("queue", result.get(0).getDestinationType());
        assertEquals("email.send", result.get(0).getRoutingKey());
    }

    @Test
    void listExchanges_managementCaida_lanzaRestClientException() {
        server.expect(requestTo("http://rabbit:15672/api/exchanges/%2F")).andRespond(withServerError());

        assertThrows(RestClientException.class, () -> service.listExchanges());
    }

    // ---------- Controller ----------

    private MockMvc mvc() {
        return MockMvcBuilders.standaloneSetup(new RabbitAdminController(rabbitAdminService, orderEventPublisher))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @Test
    void controller_getExchanges_devuelveArrayJson() throws Exception {
        when(rabbitAdminService.listExchanges()).thenReturn(List.of(
                ExchangeInfoDto.builder().name("cmd.direct").type("direct").durable(true).autoDelete(false).build()));

        mvc().perform(get("/api/admin/rabbitmq/exchanges"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("cmd.direct"))
                .andExpect(jsonPath("$[0].durable").value(true))
                .andExpect(jsonPath("$[0].autoDelete").value(false));
    }

    @Test
    void controller_getBindings_devuelveArrayJson() throws Exception {
        when(rabbitAdminService.listBindings()).thenReturn(List.of(BindingInfoDto.builder()
                .source("cmd.direct").destination("q.cmd.email").destinationType("queue").routingKey("email.send").build()));

        mvc().perform(get("/api/admin/rabbitmq/bindings"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].source").value("cmd.direct"))
                .andExpect(jsonPath("$[0].routingKey").value("email.send"));
    }

    @Test
    void controller_deleteBinding_devuelveDeletedTrue() throws Exception {
        mvc().perform(delete("/api/admin/rabbitmq/bindings")
                        .param("exchange", "cmd.direct").param("queue", "q.cmd.email").param("routingKey", "email.send"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deleted").value(true))
                .andExpect(jsonPath("$.exchange").value("cmd.direct"))
                .andExpect(jsonPath("$.queue").value("q.cmd.email"))
                .andExpect(jsonPath("$.routingKey").value("email.send"));
        verify(rabbitAdminService).deleteBinding("cmd.direct", "q.cmd.email", "email.send");
    }

    @Test
    void controller_getExchanges_managementCaida_devuelve502() throws Exception {
        when(rabbitAdminService.listExchanges())
                .thenThrow(new org.springframework.web.client.ResourceAccessException("sin conexion"));

        mvc().perform(get("/api/admin/rabbitmq/exchanges"))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.status").value(502));
    }

    @Test
    void controller_createExchange_sinNombre_devuelve400() throws Exception {
        mvc().perform(post("/api/admin/rabbitmq/exchanges")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(rabbitAdminService);
    }
}
