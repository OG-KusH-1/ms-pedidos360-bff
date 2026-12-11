package cl.duoc.pedidos360.bff.streaming;

import cl.duoc.pedidos360.bff.streaming.dto.KafkaTopicRequestDTO;
import cl.duoc.pedidos360.bff.streaming.dto.OrderStreamEventDTO;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Validacion JSR-380 de los DTOs de streaming. */
class StreamDtoValidationTest {

    static ValidatorFactory factory;
    static Validator validator;

    @BeforeAll
    static void init() {
        factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @AfterAll
    static void close() {
        factory.close();
    }

    @Test
    void orderStreamEvent_valido_sinViolaciones() {
        OrderStreamEventDTO dto = OrderStreamEventDTO.builder()
                .eventId("e1").eventType("ORDER_CREATED").orderId(1L).build();
        assertTrue(validator.validate(dto).isEmpty());
    }

    @Test
    void orderStreamEvent_camposObligatoriosVacios_generaTresViolaciones() {
        OrderStreamEventDTO dto = OrderStreamEventDTO.builder().eventId(" ").build();

        Set<String> campos = validator.validate(dto).stream()
                .map(v -> v.getPropertyPath().toString()).collect(Collectors.toSet());

        assertEquals(Set.of("eventId", "eventType", "orderId"), campos);
    }

    @Test
    void kafkaTopicRequest_nombreVacioYParticionesInvalidas() {
        KafkaTopicRequestDTO dto = new KafkaTopicRequestDTO();
        dto.setName("");
        dto.setPartitions(0);

        Set<String> campos = validator.validate(dto).stream()
                .map(v -> v.getPropertyPath().toString()).collect(Collectors.toSet());

        assertTrue(campos.contains("name"));
        assertTrue(campos.contains("partitions"));
    }

    @Test
    void kafkaTopicRequest_valoresPorDefectoSonValidos() {
        KafkaTopicRequestDTO dto = new KafkaTopicRequestDTO();
        dto.setName("topico.prueba");

        assertTrue(validator.validate(dto).isEmpty());
        assertEquals(3, dto.getPartitions());
        assertEquals(3, dto.getReplicationFactor());
        assertEquals("delete", dto.getCleanupPolicy());
    }
}
