package cl.duoc.pedidos360.bff.admin.dto;

import lombok.*;

/** Informacion de un exchange obtenida desde la API de gestion de RabbitMQ. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ExchangeInfoDto {
    private String name;
    private String type;
    private boolean durable;
    private boolean autoDelete;
}
