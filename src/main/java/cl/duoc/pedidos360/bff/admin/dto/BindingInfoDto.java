package cl.duoc.pedidos360.bff.admin.dto;

import lombok.*;

/** Informacion de un binding obtenida desde la API de gestion de RabbitMQ. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BindingInfoDto {
    private String source;
    private String destination;
    private String destinationType;
    private String routingKey;
}
