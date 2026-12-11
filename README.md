# ms-pedidos360-bff

> **DSY1107 Cloud Native - Duoc UC** | Backend For Frontend (BFF) de Pedidos360 en Spring Boot 3.3 / Java 21.

## Proposito y rol en la arquitectura

`ms-pedidos360-bff` es el **BFF** que consume el frontend Angular (a traves de AWS API Gateway). Sus responsabilidades:

- Exponer el CRUD de pedidos (`/api/orders`) sobre **Oracle Autonomous DB** (JPA/Hibernate).
- Validar el **JWT de Microsoft Entra ID** (OAuth2 Resource Server) y autorizar con `@PreAuthorize`.
- Publicar **comandos asincronos a RabbitMQ** cuando un pedido es `ACEPTADO` (email, comanda de cocina, factura).
- Publicar **eventos y metricas a Apache Kafka** y consumirlos para analitica en tiempo real (idempotencia, DLT, Kafka Streams).
- Ofrecer **APIs de administracion** de RabbitMQ y Kafka para la demo/defensa.

```
Angular -> API Gateway (AWS) -> BFF (este repo) -> Oracle ADB
                                   |-> RabbitMQ (cmd.direct / cmd.topic / cmd.dead.dlx) -> ms-pedidos360-notify
                                   |-> Kafka (pedidos360.orders.events / analytics.metrics / alerts / dlt)
```

## Stack tecnologico

Spring Boot 3.3.2, Java 21, Spring Security OAuth2 Resource Server, Spring Cloud Azure AD, Spring Data JPA + Oracle (ojdbc11 + wallet), Spring AMQP (RabbitMQ), Spring for Apache Kafka + Kafka Streams, Bean Validation (JSR-380), Actuator, Lombok, JUnit 5 + Mockito.

## Endpoints

Rutas de pedidos tambien disponibles con `/` final y bajo `/orders` (variantes para API Gateway).

### Pedidos - `/api/orders` (requiere JWT)

| Metodo | Ruta | Body | Respuesta |
|---|---|---|---|
| GET | `/api/orders` | - | 200 lista de pedidos |
| GET | `/api/orders/{id}` | - | 200 pedido / 404 |
| GET | `/api/orders/me` | - | 200 datos del usuario del JWT |
| POST | `/api/orders` | `{"descripcion": "..."}` | 201 pedido (estado `CREADO`), evento Kafka `ORDER_CREATED` |
| PUT | `/api/orders/{id}` | `{"descripcion": "...", "estado": "..."}` (ambos opcionales) | 200 pedido actualizado / 404, evento `ORDER_UPDATED` |
| PATCH | `/api/orders/{id}/status` | `{"estado": "ACEPTADO"}` | 200 pedido / 400 (regla de negocio) / 404. `ACEPTADO` dispara RabbitMQ |
| DELETE | `/api/orders/{id}` | - | 204 / 404, evento `ORDER_DELETED` antes de borrar |

Regla de negocio: no se puede pasar a `DESPACHADO` un pedido que no este `ACEPTADO` o `EN_PREPARACION`.

### Administracion RabbitMQ - `/api/admin/rabbitmq`

| Metodo | Ruta | Descripcion |
|---|---|---|
| POST | `/queues` | Crear cola (DLX/routing key opcionales) |
| GET | `/queues` | Estado de las 6 colas del sistema |
| GET | `/queues/{name}` | Info de una cola |
| DELETE | `/queues/{name}?ifUnused=&ifEmpty=` | Eliminar cola |
| POST | `/queues/{name}/purge` | Purgar mensajes |
| GET | `/exchanges` | Lista `[{name, type, durable, autoDelete}]` (sin default ni `amq.*`) |
| POST | `/exchanges` | Crear exchange (`direct`, `topic`, `fanout`, `headers`) |
| DELETE | `/exchanges/{name}` | Eliminar exchange |
| GET | `/bindings` | Lista `[{source, destination, destinationType, routingKey}]` (sin exchange default) |
| POST | `/bindings` | Crear binding `{queueName, exchangeName, routingKey}` |
| DELETE | `/bindings?exchange=X&queue=Y&routingKey=Z` | 200 `{deleted, exchange, queue, routingKey}` |
| POST | `/simulate-dlq` | Fuerza un fallo para que el mensaje aterrice en la DLQ |

El listado de exchanges/bindings usa la **Management API** de RabbitMQ (`app.rabbitmq.management-url`, por defecto `http://localhost:15672`, con las credenciales `spring.rabbitmq.*`). Si no esta disponible responde `502`.

### Administracion Kafka y streaming - `/api/admin/kafka`

| Metodo | Ruta | Descripcion |
|---|---|---|
| GET | `/topics` | Listar topicos (particiones, replicas, retencion, cleanup) |
| POST | `/topics` | Crear topico `{name, partitions, replicationFactor, retentionMs, retentionBytes, cleanupPolicy}` |
| PUT | `/topics/{name}/config` | Modificar `retentionMs`, `retentionBytes`, `cleanupPolicy` |
| DELETE | `/topics/{name}` | Eliminar topico |
| GET | `/consumer-groups` | Grupos, estado, miembros y lag |
| GET | `/analytics` | Snapshot de analitica (contadores, duplicados, eventos recientes) |
| POST | `/simulate` | Publica evento de prueba; `simulateError=true` fuerza reintentos y DLT |
| POST | `/load-test` | Carga masiva `{count (max 5000), fixedKey}` con throughput |
| GET | `/dlt` | Mensajes capturados en la DLT |
| POST | `/dlt/reprocess` | Reprocesa los mensajes de la DLT |

## Seguridad

- JWT emitido por **Entra ID**, validado contra `issuer-uri` (JWKS). Sesion stateless, CSRF deshabilitado.
- Autoridades: scopes (`scp` -> `SCOPE_*`, p. ej. `SCOPE_Read`, `SCOPE_Write`) y App Roles (`roles` -> `APPROLE_*`, p. ej. `APPROLE_Operador`, `APPROLE_Admin`).
- Lectura: `APPROLE_Operador` o `SCOPE_Read`. Escritura (POST/PUT/PATCH/DELETE): `APPROLE_Operador`, `APPROLE_Admin`, `SCOPE_Write` o `SCOPE_Read`.
- Publicos: `/actuator/health`, `/actuator/info`, `/api/admin/rabbitmq/**`, `/api/admin/kafka/**` (consolas de demo).
- **CORS** configurable con `app.cors.allowed-origins` (lista separada por comas; por defecto `http://localhost:4200` y el API Gateway de AWS).
- `application.properties` toma credenciales de variables de entorno; el wallet de Oracle (`src/main/resources/wallet`) no debe compartirse.

## Mensajeria

### RabbitMQ
- Exchanges: `cmd.direct` (direct), `cmd.topic` (topic), `cmd.dead.dlx` (direct, dead letter).
- Colas: `q.cmd.email`, `q.cmd.kitchen`, `q.cmd.invoice`, cada una con su DLQ `q.cmd.*.dlq` enlazada al DLX.
- Routing keys: `email.send`, `kitchen.ticket`, `invoice.gen` (y patrones `email.*`, `kitchen.#`, `invoice.*` en `cmd.topic`).
- Al aceptar un pedido el BFF publica 3 comandos (`OrderCommandEnvelope`) a `cmd.direct`. Consumo con ACK manual y prefetch 1.

### Kafka
- Topicos con **3 particiones y replication factor 3**:
  - `pedidos360.orders.events` - retencion 7 dias (`604800000` ms), `cleanup.policy=delete`.
  - `pedidos360.analytics.metrics` - retencion 30 dias (`2592000000` ms), `cleanup.policy=compact,delete`.
  - `pedidos360.orders.alerts` y `pedidos360.orders.events.dlt` (Dead Letter Topic).
  - `retention.bytes` por defecto 50 MB (`52428800`).
- Productor idempotente (`acks=all`), key = `orderId`, header `X-Correlation-Id`.
- Consumidores (`cg-analytics-engine`, `cg-dlt-monitor`) con ACK manual, idempotencia por `eventId`/`metricId`, `ExponentialBackOff` (maximo 2 reintentos) y envio a DLT.
- Kafka Streams (`OrderStreamTopology`) para agregaciones en tiempo real.

## Infraestructura local (`infra/`)

```bash
# RabbitMQ en cluster (2 nodos, Management UI en :15672 y :15673)
docker compose -f infra/mq/docker-compose.yml up -d

# Kafka: 3 ZooKeeper + 3 brokers (9092, 9093, 9094) en la red pedidos360-kafka-net
docker compose -f infra/kafka/docker-compose.yml up -d

# Kafka UI en http://localhost:8090 (requiere la red anterior)
docker compose -f infra/kafka-ui/docker-compose.yml up -d
```

## Compilar, probar y ejecutar

Requisitos: JDK 21+ y Maven 3.9+.

```bash
mvn clean verify        # compila y ejecuta las pruebas unitarias
mvn test                # solo pruebas
mvn spring-boot:run     # levanta el BFF en el puerto 8080
```

Las pruebas (JUnit 5 + Mockito + MockMvc standalone) **no cargan el contexto de Spring** ni requieren Oracle, Kafka o RabbitMQ. Cubren `OrderController` (CRUD y publicacion de eventos), `OrderKafkaProducer`, `StreamingAnalyticsService` (idempotencia, errores simulados, contadores), `KafkaAdminService`/`KafkaAdminController`, `RabbitAdminServiceImpl`/`RabbitAdminController` y validacion JSR-380 de los DTO.

Variables de entorno relevantes: `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USERNAME`, `RABBITMQ_PASSWORD`, `RABBITMQ_MANAGEMENT_URL`, `KAFKA_BOOTSTRAP_SERVERS`. Copiar `src/main/resources/application.properties.template` como base de configuracion.

## Estructura

```
src/main/java/cl/duoc/pedidos360/bff/
├── config/        SecurityConfig (JWT + CORS)
├── controller/    OrderController
├── entity/ repository/   Order + OrderRepository (JPA)
├── messaging/     RabbitMQ: config, envelope, publisher
├── admin/         API admin RabbitMQ (controller, service, dto, exception)
└── streaming/     Kafka: config, producer, consumer, topology, admin, analytics
src/test/java/     Pruebas unitarias
infra/             docker-compose de RabbitMQ, Kafka y Kafka UI
```
