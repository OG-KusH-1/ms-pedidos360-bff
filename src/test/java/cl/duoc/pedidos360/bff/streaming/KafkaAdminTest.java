package cl.duoc.pedidos360.bff.streaming;

import cl.duoc.pedidos360.bff.streaming.controller.KafkaAdminController;
import cl.duoc.pedidos360.bff.streaming.dto.KafkaTopicRequestDTO;
import cl.duoc.pedidos360.bff.streaming.producer.OrderKafkaProducer;
import cl.duoc.pedidos360.bff.streaming.service.KafkaAdminService;
import cl.duoc.pedidos360.bff.streaming.service.StreamingAnalyticsService;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class KafkaAdminTest {

    @Mock AdminClient adminClient;
    @Mock KafkaAdminService kafkaAdminService;
    @Mock OrderKafkaProducer orderKafkaProducer;

    // ---------- KafkaAdminService (AdminClient mockeado) ----------

    @Test
    @SuppressWarnings("unchecked")
    void service_createTopic_enviaNewTopicConConfiguracion() throws Exception {
        CreateTopicsResult result = mock(CreateTopicsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.createTopics(any(Collection.class))).thenReturn(result);

        KafkaTopicRequestDTO req = new KafkaTopicRequestDTO();
        req.setName(" pedidos360.test ");
        req.setPartitions(3);
        req.setReplicationFactor((short) 3);
        req.setRetentionMs("1000");

        new KafkaAdminService(adminClient).createTopic(req);

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(adminClient).createTopics(captor.capture());
        NewTopic created = captor.getValue().iterator().next();
        assertEquals("pedidos360.test", created.name());
        assertEquals(3, created.numPartitions());
        assertEquals("1000", created.configs().get("retention.ms"));
        assertEquals("delete", created.configs().get("cleanup.policy"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void service_deleteTopic_delegaEnAdminClient() throws Exception {
        DeleteTopicsResult result = mock(DeleteTopicsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.deleteTopics(any(Collection.class))).thenReturn(result);

        new KafkaAdminService(adminClient).deleteTopic("viejo");

        verify(adminClient).deleteTopics(List.of("viejo"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void service_updateTopicConfig_sinCambios_noLlamaAlCluster() throws Exception {
        new KafkaAdminService(adminClient).updateTopicConfig("t", null, " ", null);

        verify(adminClient, never()).incrementalAlterConfigs(any(Map.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void service_updateTopicConfig_conCambios_aplicaAlterConfigs() throws Exception {
        AlterConfigsResult result = mock(AlterConfigsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.incrementalAlterConfigs(any(Map.class))).thenReturn(result);

        new KafkaAdminService(adminClient).updateTopicConfig("t", "5000", null, "compact");

        ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(adminClient).incrementalAlterConfigs(captor.capture());
        assertEquals(2, captor.getValue().values().iterator().next().size());
    }

    @Test
    void service_listConsumerGroups_sinGrupos_devuelveListaVacia() throws Exception {
        ListConsumerGroupsResult result = mock(ListConsumerGroupsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(List.of()));
        when(adminClient.listConsumerGroups()).thenReturn(result);

        assertTrue(new KafkaAdminService(adminClient).listConsumerGroups().isEmpty());
    }

    // ---------- KafkaAdminController (MockMvc standalone) ----------

    private MockMvc mvc(StreamingAnalyticsService analytics) {
        return MockMvcBuilders
                .standaloneSetup(new KafkaAdminController(kafkaAdminService, analytics, orderKafkaProducer))
                .build();
    }

    @Test
    void controller_listTopics_devuelveJson() throws Exception {
        when(kafkaAdminService.listTopics())
                .thenReturn(List.of(Map.of("name", "pedidos360.orders.events", "partitions", 3)));

        mvc(new StreamingAnalyticsService()).perform(get("/api/admin/kafka/topics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("pedidos360.orders.events"));
    }

    @Test
    void controller_listTopics_clusterCaido_devuelve500() throws Exception {
        when(kafkaAdminService.listTopics())
                .thenThrow(new java.util.concurrent.ExecutionException("sin broker", new RuntimeException()));

        mvc(new StreamingAnalyticsService()).perform(get("/api/admin/kafka/topics"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.error").exists());
    }

    @Test
    void controller_createTopic_valido_devuelve201() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(post("/api/admin/kafka/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"nuevo\",\"partitions\":3,\"replicationFactor\":3}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.partitions").value(3));
        verify(kafkaAdminService).createTopic(any(KafkaTopicRequestDTO.class));
    }

    @Test
    void controller_createTopic_nombreVacio_devuelve400SinLlamarAlServicio() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(post("/api/admin/kafka/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"\"}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(kafkaAdminService);
    }

    @Test
    void controller_deleteTopic_devuelve200() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(delete("/api/admin/kafka/topics/viejo"))
                .andExpect(status().isOk());
        verify(kafkaAdminService).deleteTopic("viejo");
    }

    @Test
    void controller_updateTopicConfig_delegaEnServicio() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(put("/api/admin/kafka/topics/t1/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"retentionMs\":\"5000\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.cleanupPolicy").value("sin cambio"));
        verify(kafkaAdminService).updateTopicConfig("t1", "5000", null, null);
    }

    @Test
    void controller_analytics_devuelveSnapshot() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(get("/api/admin/kafka/analytics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalOrderEventsProcessed").value(0));
    }

    @Test
    void controller_simulateConError_publicaEventoConBanderaYAccepted() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(post("/api/admin/kafka/simulate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"simulateError\":true,\"orderId\":5}"))
                .andExpect(status().isAccepted());
        verify(orderKafkaProducer).publishOrderEvent(any(), eq("ORDER_SIMULATED_ERROR"), eq("CREADO"),
                eq("admin-console"), eq(true));
    }

    @Test
    void controller_dltReprocess_sinPendientes_devuelveCero() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(post("/api/admin/kafka/dlt/reprocess"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.reprocessedCount").value(0));
        verifyNoInteractions(orderKafkaProducer);
    }

    @Test
    void controller_dltReprocess_conPendientes_republicaEventos() throws Exception {
        StreamingAnalyticsService analytics = new StreamingAnalyticsService();
        analytics.registerDltEvent("t.dlt", 0, 1L, "k", "p", "fallo");

        mvc(analytics).perform(post("/api/admin/kafka/dlt/reprocess"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.reprocessedCount").value(1));
        verify(orderKafkaProducer).publishOrderEvent(any(), eq("ORDER_DLT_REPROCESSED"), eq("DLT"),
                eq("dlt-reprocessor"), eq(false));
    }

    @Test
    void controller_loadTest_limitaA5000() throws Exception {
        mvc(new StreamingAnalyticsService()).perform(post("/api/admin/kafka/load-test")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"count\":9000}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(5000));
        verify(orderKafkaProducer, times(5000)).publishFastLoadEvent(any(), any(), any());
    }
}
