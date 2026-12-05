# Etapa 4: Streaming de solicitudes de vacaciones con Apache Kafka

## 1. Resumen

Esta etapa agrega Apache Kafka a la misma base de código del sistema de solicitudes de
vacaciones (solicitante / aprobador). RabbitMQ sigue encargándose de las notificaciones
(etapa 3). Kafka se agrega para **streaming de eventos y métricas**.

El flujo solicitante/aprobador es de bajo volumen y encaja bien con colas, por eso no se
reemplaza RabbitMQ. Kafka aporta lo que RabbitMQ no ofrece:

- **Log retenido**: los eventos quedan guardados 7 días aunque nadie los lea.
- **Grupos de consumidores independientes**: cada grupo lee todo el topic a su ritmo.
- **Topic compactado** (`vacaciones-metricas`): conserva el último valor por clave, es decir el estado actual de cada mes.
- **Replay**: un grupo puede volver a leer desde el principio reseteando su offset.

El backend publica los eventos reales. Como en una empresa real no habría miles de
solicitudes, un **simulador** genera solicitudes falsas para demostrar volumen, lag y balanceo.

## 2. Rama de trabajo

| | |
|---|---|
| Repositorio | `CMulatti/DSY1107-EA2` |
| Rama de esta etapa | `etapa4-kafka` (creada a partir de `etapa3-rabbitmq`) |
| Rama anterior | `etapa3-rabbitmq` (sin cambios) |
| `main` | Sin cambios: esta etapa aún no se fusiona |

```bash
git clone -b etapa4-kafka https://github.com/CMulatti/DSY1107-EA2.git DSY1107-EA3
```

## 3. Casos de uso

| # | Caso de uso | Servicio | Para qué sirve |
|---|---|---|---|
| 1 | Contar solicitudes por mes | analitica | Recursos humanos ve cuántas vacaciones se crearon, aprobaron y rechazaron cada mes y cuántos días de ausencia hay aprobados |
| 2 | Alertar riesgo de cobertura | notificaciones | Avisa cuando un mes llega a un número de vacaciones aprobadas que puede dejar al equipo sin cobertura |
| 3 | Simular una empresa grande | analitica (simulador) | Genera miles de solicitudes para demostrar volumen, lag y balanceo de consumidores |
| 4 | Revisar mensajes fallidos | kafkaadmin | Una persona puede leer los mensajes que fueron al DLT y ver por qué fallaron |
| 5 | Administrar Kafka | kafkaadmin | Crear, modificar y borrar topics, ver grupos y rebobinar offsets sin usar la terminal de Kafka |

**Por qué existe `analitica`.** Es un microservicio aparte, con su propia base de datos, que
calcula las métricas a partir de los eventos. Así los reportes no cargan la base de datos del
backend, se puede escalar por separado (más instancias del mismo grupo) y, como los eventos
quedan en Kafka, sus números se pueden reconstruir volviendo a leer el topic.

### Eventos

El backend publica un `SolicitudEvento` en `vacaciones-eventos` cuando se **crea** una solicitud
(`tipo = creada`) y cuando se **decide** (`tipo = decidida`). Campos: `messageId`, `tipo`,
`solicitudId`, `solicitanteEmail`, `fechaInicio`, `fechaFin`, `estado` (PENDIENTE | APROBADA |
RECHAZADA), `comentarioAprobador`, `ocurridoEn`. El `messageId` es `solicitud-<id>-<tipo>`.

### Reglas de negocio

- El mes de una solicitud se determina por su `fechaInicio`.
- Los días se cuentan como días corridos, incluyendo ambos extremos.
- **Idempotencia**: cada `messageId` se guarda en `processed_message` (clave primaria), en la misma transacción que el contador. Un evento repetido se ignora.
- Después de guardar, `analitica` publica los contadores del mes en `vacaciones-metricas` (clave = mes).
- `notificaciones` lanza `[ALERT]` la primera vez que un mes llega a `app.cobertura.umbral-aprobadas` (3) vacaciones aprobadas.

### Qué pasa con una solicitud

```mermaid
sequenceDiagram
    actor S as Solicitante
    actor A as Aprobador
    participant FE as Frontend
    participant BE as backend
    participant R as RabbitMQ
    participant K as Kafka
    participant AN as analitica
    participant N as notificaciones

    S->>FE: Crea la solicitud
    FE->>BE: POST /solicitudes (JWT de Cognito)
    BE->>BE: Guarda en MySQL (PENDIENTE)
    BE->>R: Evento solicitud.creada
    BE->>K: vacaciones-eventos (tipo creada)
    R->>N: Aviso al aprobador y auditoría
    K->>AN: Cuenta la solicitud (idempotente)
    AN->>K: vacaciones-metricas (contadores del mes)

    A->>FE: Aprueba o rechaza
    FE->>BE: PUT /solicitudes/{id}/decision
    BE->>R: Evento solicitud.decidida
    BE->>K: vacaciones-eventos (tipo decidida)
    R->>N: Aviso al solicitante y auditoría
    K->>AN: Suma aprobada/rechazada y días
    AN->>K: vacaciones-metricas (actualizado)
    K->>N: Si el mes llega al umbral: [ALERT]
```

## 4. Arquitectura

```mermaid
flowchart LR
    U([Usuario]) --> FE["Frontend React<br/>(Vite)"]
    FE -->|"login OAuth2 PKCE"| COG["Cognito"]
    FE -->|"API REST + JWT"| BE["backend :8080<br/>Spring Boot"]
    BE --> RDS[("MySQL (RDS)<br/>solicitudes")]

    BE -->|"solicitud.creada / solicitud.decidida"| RMQ{{"RabbitMQ<br/>cluster de 3 nodos"}}
    RMQ --> NOT["notificaciones<br/>listeners Aprobador / Solicitante / Auditoria"]
    RMQ -.->|"fallos"| DLQ["colas DLQ"]

    subgraph KAFKA ["Kafka (3 brokers)"]
        T1[["vacaciones-eventos<br/>clave = solicitudId"]]
        T2[["vacaciones-metricas<br/>compactado, clave = mes"]]
        D1[["vacaciones-eventos.DLT"]]
        D2[["vacaciones-metricas.DLT"]]
    end

    BE -->|"tipo creada / decidida"| T1
    SIM["Simulador<br/>POST /api/simulador/vacaciones"] --> T1
    T1 --> ANA["analitica :8099<br/>grupo analitica-eventos"]
    ANA --> ADB[("MySQL analitica :3307<br/>contadores por mes")]
    ANA -->|"contadores del mes"| T2
    T2 --> NOT2["notificaciones<br/>grupo notificaciones-cobertura"]
    NOT2 --> AL["[ALERT] riesgo de cobertura"]
    T1 -.->|"error"| D1
    T2 -.->|"error"| D2

    KA["kafkaadmin :8096"] -.->|"administra"| KAFKA
    UI["Kafka UI :8090"] -.->|"observa"| KAFKA
    RA["rabbitadmin :8097"] -.->|"administra"| RMQ
```

## 5. Servicios y puertos

| Servicio | Puerto | Rol |
|---|---|---|
| backend | 8080 | API de solicitudes; productor de RabbitMQ y de `vacaciones-eventos` |
| analitica | 8099 | Consume eventos, calcula métricas, publica `vacaciones-metricas`, simulador |
| notificaciones | – (sin servidor web) | RabbitMQ (etapa 3) + consumidor de `vacaciones-metricas` |
| kafkaadmin | 8096 | Administración de Kafka por HTTP |
| rabbitadmin | 8097 | Administración de RabbitMQ por HTTP (etapa 3) |
| Kafka UI | 8090 | Interfaz web de Kafka |
| Kafka brokers | 9092, 9093, 9094 | 3 brokers (Zookeeper en 2181) |
| RabbitMQ | 5672, 5673, 5674 | Cluster de 3 nodos |
| MySQL analitica | 3307 | Base de datos de analitica (Docker) |

## 6. Cómo levantarlo

```bash
# 1. Kafka (zookeeper + 3 brokers + MySQL de analitica) y Kafka UI
docker compose -f kafka/docker-compose.yml up -d
docker compose -f kafka-ui/docker-compose.yml up -d          # http://localhost:8090

# 2. RabbitMQ (cluster de la etapa 3)
docker compose -f rabbitmq/docker-compose.yml up -d

# 3. Servicios (kafkaadmin primero: crea los topics al iniciar)
cd kafkaadmin       && ./mvnw spring-boot:run
cd analitica        && ./mvnw spring-boot:run
cd notificaciones   && ./mvnw spring-boot:run
```

- `kafkaadmin` usa `fail-fast`: si los brokers no están arriba, no inicia (es intencional).
- No levantar a la vez el stack de los tutoriales (mismos puertos 9092, 8090 y 2181).
- Si RabbitMQ está apagado, `notificaciones` muestra errores de conexión AMQP cada pocos segundos; la parte de Kafka funciona igual.
- `./mvnw test` en `analitica` necesita MySQL arriba (Flyway se conecta al iniciar).

## 7. Estructura del proyecto (lo nuevo de esta etapa)

```
DSY1107-EA3/
├── kafka/docker-compose.yml         Zookeeper, 3 brokers de Kafka y MySQL de analitica
├── kafka-ui/docker-compose.yml      Kafka UI (usa la red kafka-net)
│
├── backend/                         (modificado) ahora también publica en Kafka
│   ├── pom.xml                              + spring-boot-starter-kafka
│   └── src/main/java/cl/duoc/dsy1107/ae1/
│       ├── config/KafkaEventosProperties.java   (nuevo) Interruptor y topic de Kafka (app.kafka.*)
│       ├── mensajeria/SolicitudKafkaPublisher.java  (nuevo) Publica el evento (clave = id); nunca lanza error
│       └── solicitudes/SolicitudController.java (modificado) Llama al publicador al crear y al decidir
│   └── src/main/resources/application.yaml  (modificado) Productor de Kafka (acks, timeouts) y app.kafka.*
│
├── analitica/                       (nuevo) Streaming y métricas, puerto 8099
│   └── src/main/java/cl/duoc/dsy1107/analitica/
│       ├── AnaliticaApplication.java        Clase principal
│       ├── listener/EventoListener.java     @KafkaListener de vacaciones-eventos; publica las métricas tras guardar
│       ├── service/MetricsService.java      Valida, aplica idempotencia y actualiza contadores (transaccional)
│       ├── persistence/MetricsRepository.java  SQL de contadores y mensajes procesados
│       ├── messaging/MetricsPublisher.java  Publica el estado del mes en vacaciones-metricas
│       ├── config/KafkaErrorConfig.java     Reintentos con espera creciente, errores permanentes y DLT
│       ├── api/MetricasController.java      GET /api/analitica/metricas
│       ├── simulator/
│       │   ├── SimulatorService.java        Genera solicitudes falsas y las envía a Kafka
│       │   └── SimulatorController.java     POST /api/simulador/vacaciones (app.simulador.enabled)
│       ├── model/
│       │   ├── SolicitudEvento.java         DTO del evento recibido
│       │   └── MonthlyMetrics.java          DTO de las métricas publicadas
│       └── exception/InvalidEventException.java  Error permanente de evento inválido
│   └── src/main/resources/
│       ├── application.yaml                 Kafka (consumidor y productor), MySQL, simulador
│       └── db/migration/V1__create_tables.sql  Tablas monthly_metrics y processed_message
│
├── notificaciones/                  (modificado) ahora también consume de Kafka
│   └── src/main/java/cl/duoc/dsy1107/notificaciones/
│       ├── listener/MetricasListener.java   (nuevo) @KafkaListener de vacaciones-metricas
│       ├── service/CoberturaService.java    (nuevo) Lógica de la alerta de cobertura, sin Kafka
│       ├── model/MonthlyMetrics.java        (nuevo) DTO de las métricas mensuales
│       ├── exception/InvalidMetricsException.java  (nuevo) Error permanente de métricas inválidas
│       └── config/KafkaErrorConfig.java     (nuevo) Reintentos, errores permanentes y DLT
│
└── kafkaadmin/                      (nuevo) Administración de Kafka, puerto 8096
    └── src/main/java/cl/duoc/dsy1107/kafkaadmin/
        ├── KafkaadminApplication.java       Clase principal
        ├── config/
        │   ├── KafkaTopicsProperties.java   Parámetros de los topics (app.kafka.topics.*)
        │   ├── TopicsConfig.java            Crea los topics al iniciar (NewTopic)
        │   └── KafkaClientConfig.java       Cliente Admin de Kafka
        └── admin/
            ├── KafkaCalls.java              Espera las llamadas de Kafka y traduce errores a HTTP
            ├── TopicAdminService.java       Listar, crear, modificar y borrar topics
            ├── TopicController.java         Endpoints /api/topics
            ├── GroupAdminService.java       Grupos, lag y reset de offsets
            ├── GroupController.java         Endpoints /api/groups
            ├── DeadLetterService.java       Lee los DLT y decodifica sus headers
            └── DeadLetterController.java    Endpoint /api/dead-letters
```

## 8. Topics

| Topic | Particiones | RF | cleanup.policy | retention.ms | Clave | Productor | Consumidor (grupo) |
|---|---|---|---|---|---|---|---|
| `vacaciones-eventos` | 3 | 3 | delete | 604800000 (7 días) | `solicitudId` | backend, simulador | analitica (`analitica-eventos`) |
| `vacaciones-metricas` | 3 | 3 | **compact** | -1 | mes `yyyy-MM` | analitica | notificaciones (`notificaciones-cobertura`) |
| `vacaciones-eventos.DLT` | 3 | 3 | delete | 2592000000 (30 días) | la original | analitica | revisión humana (kafkaadmin) |
| `vacaciones-metricas.DLT` | 3 | 3 | delete | 2592000000 (30 días) | la original | notificaciones | revisión humana (kafkaadmin) |

- `min.insync.replicas=2` en los brokers y `acks=all` en los productores: con un broker caído se sigue escribiendo.
- La clave `solicitudId` envía los eventos de una misma solicitud a la misma partición, así que se leen en orden (creada antes que decidida).
- Los DLT tienen el mismo número de particiones que el topic original porque el mensaje fallido se publica en la misma partición.
- `kafkaadmin` crea los tres primeros al iniciar. El de métricas DLT se crea una vez a mano:

```bash
docker exec -it kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create \
  --topic vacaciones-metricas.DLT --partitions 3 --replication-factor 3 \
  --config cleanup.policy=delete --config retention.ms=2592000000
```

## 9. kafkaadmin: operaciones de administración

`kafkaadmin` es el equivalente de `rabbitadmin` para Kafka: un microservicio que usa el cliente
`Admin` de Kafka y expone por HTTP las operaciones que normalmente se hacen con los comandos
`kafka-topics`, `kafka-configs` y `kafka-consumer-groups`. Así las operaciones son repetibles
(basta copiar el `curl`) y no dependen de entrar a un contenedor.

- **Topics**: crear (con particiones, factor de replicación y configuración), listar, describir (líderes, réplicas e ISR), cambiar configuración (retención, cleanup policy), aumentar particiones (no se pueden reducir) y borrar.
- **Grupos de consumidores**: listar, ver miembros, partición asignada, offset actual, offset final y lag, y **rebobinar** el offset de un grupo (replay).
- **Dead letters**: leer los DLT sin necesidad de un grupo y con los headers ya decodificados (topic, partición y offset originales, grupo, motivo del fallo).
- Los errores de Kafka se traducen a HTTP: 404 (no existe), 409 (ya existe o el grupo está activo), 400 (valor inválido), 503 (Kafka no disponible), 502 (otro error de Kafka).

```bash
# Topics
curl -s localhost:8096/api/topics
curl -s localhost:8096/api/topics/vacaciones-eventos

curl -s -X POST localhost:8096/api/topics -H "Content-Type: application/json" \
  -d '{"name":"demo","partitions":3,"replicas":3,"configs":{"cleanup.policy":"delete","retention.ms":"86400000"}}'

curl -s -X PUT localhost:8096/api/topics/demo/config -H "Content-Type: application/json" \
  -d '{"configs":{"retention.ms":"3600000"}}'

curl -s -X PUT localhost:8096/api/topics/demo/partitions -H "Content-Type: application/json" \
  -d '{"totalPartitions":6}'

curl -s -X DELETE localhost:8096/api/topics/demo

# Grupos de consumidores
curl -s localhost:8096/api/groups
curl -s localhost:8096/api/groups/analitica-eventos

curl -s -X POST localhost:8096/api/groups/notificaciones-cobertura/reset-offsets \
  -H "Content-Type: application/json" -d '{"topic":"vacaciones-metricas","to":"earliest"}'
# el grupo no debe tener consumidores activos (si no, responde 409)

# Mensajes fallidos
curl -s "localhost:8096/api/dead-letters?topic=vacaciones-eventos.DLT&limit=50"
curl -s "localhost:8096/api/dead-letters?topic=vacaciones-metricas.DLT"
```

## 10. Pruebas realizadas

| # | Prueba | Cómo se hizo | Resultado |
|---|---|---|---|
| 1 | Cluster y caída de un broker | `docker stop kafka-2` y `GET /api/topics/vacaciones-eventos` | El ISR pierde al broker 2 y el sistema sigue funcionando; al volver, el broker se reincorpora |
| 2 | Administración de topics | Crear, describir, modificar, aumentar particiones y borrar con `curl` | Correcto; errores 400, 404, 409 y 503 (con Kafka detenido) verificados |
| 3 | Grupos y replay | Consumidor de prueba, reset de offsets a `earliest` | El grupo vuelve a leer todos los mensajes y el lag termina en 0 |
| 4 | Evento válido | Mensaje con `kafka-console-producer` | `analitica` cuenta el evento en MySQL y publica el mes en `vacaciones-metricas` |
| 5 | Idempotencia | Mismo `messageId` dos veces | `[METRICS] Duplicate ignored`, el contador no cambia |
| 6 | Errores permanentes | JSON roto y evento sin `messageId` | Van directo al DLT, sin reintentos; se leen en `/api/dead-letters` |
| 7 | Error temporal | `docker stop mysql-analitica` y evento válido | 5 intentos con esperas de 1, 2, 4 y 8 s (`[FAILED]`) y luego `[DLT]` |
| 8 | Topic compactado | Crear y luego aprobar una solicitud del mismo mes | Dos mensajes con la misma clave (mes); el último tiene el estado actual |
| 9 | Alerta de cobertura | `notificaciones` lee `vacaciones-metricas` | `[ALERT]` la primera vez que un mes llega a 3 aprobadas, una sola vez por mes |
| 10 | Errores en métricas | Mensaje no JSON y mes con formato inválido | Ambos al DLT `vacaciones-metricas.DLT`; el segundo sin reintentos |
| 11 | Volumen | Simulador con 200 y luego 5000 solicitudes | Lag sube a ~9800 y baja a 0 en segundos; los totales coinciden (5200 creadas y 5200 decididas) |
| 12 | Balanceo | Segunda instancia de `analitica` (puerto 8100) | El grupo tiene 2 miembros (2 + 1 particiones); al detener una, la otra toma las 3 |
| 13 | Replay en notificaciones | Detener, reset a `earliest` y reiniciar | Repite las alertas desde el principio; con el servicio activo el reset responde 409 |

Comandos para repetir la demostración:

```bash
# a) Volumen: 5000 solicitudes = 10000 eventos
curl -s -X POST "localhost:8099/api/simulador/vacaciones?cantidad=5000"
curl -s localhost:8096/api/groups/analitica-eventos        # repetir: el lag baja hasta 0
curl -s localhost:8099/api/analitica/metricas              # contadores por mes

# b) Balanceo y resiliencia: segunda instancia del mismo grupo
cd analitica && ./mvnw spring-boot:run -Dspring-boot.run.arguments=--server.port=8100
curl -s localhost:8096/api/groups/analitica-eventos        # 2 miembros
# Ctrl+C en una instancia: la otra toma todas las particiones

# c) Mensajes malos (clave|valor)
docker exec -it kafka-1 kafka-console-producer --bootstrap-server kafka-1:29092 \
  --topic vacaciones-eventos --property parse.key=true --property "key.separator=|"
#   3|esto no es json                       -> DLT inmediato (permanente)
#   2|{"tipo":"creada"}                     -> DLT inmediato (falta messageId)

# d) Error temporal: docker stop mysql-analitica, enviar un evento válido con un id nuevo,
#    ver 5 intentos [FAILED] y luego [DLT]; docker start mysql-analitica

# e) Caída de un broker
docker stop kafka-2
curl -s localhost:8096/api/topics/vacaciones-eventos       # ISR sin el broker 2
docker start kafka-2
```

## 11. Decisiones de diseño y limitaciones

### Manejo de errores en los consumidores

| Tipo de error | Ejemplo | Qué pasa |
|---|---|---|
| **Permanente** (no vale la pena reintentar) | JSON roto, `messageId` faltante, `fechaFin` anterior a `fechaInicio`, mes con formato inválido | Va directo al DLT, sin reintentos |
| **Temporal** (vale la pena reintentar) | MySQL caído, conexión rechazada | 5 intentos en total, esperando 1, 2, 4 y 8 s, y luego al DLT |

- `ErrorHandlingDeserializer` evita que un mensaje ilegible detenga al consumidor.
- Los mensajes del DLT conservan el payload original y los headers `kafka_dlt-*`.
- Los logs usan los prefijos `[FAILED]` (cada intento fallido) y `[DLT]` (mensaje descartado).

### Decisiones

- **Reintentos bloqueantes**: mientras se reintenta un mensaje, su partición espera (máx. ~25 s). Se eligió por simplicidad; la alternativa son topics de reintento no bloqueantes.
- **Contadores en MySQL** y no en Kafka Streams, para mantener el código simple y cercano a lo visto en clase.
- **Kafka no puede romper el backend**: el publicador nunca lanza excepciones y `max.block.ms` es 2 s. Con `app.kafka.enabled: false` o con Kafka caído, las solicitudes siguen funcionando.
- **Publicación después del commit**: `analitica` publica las métricas una vez guardada la transacción, para no publicar números que la base de datos no tiene.
- **Mismo número de particiones en los DLT** para publicar en la misma partición del original.

### Limitaciones conocidas

- Una caída de MySQL de más de ~25 s manda el evento al DLT y no se cuenta hasta reprocesarlo manualmente (el `messageId` evita contarlo dos veces). No hay endpoint de reproceso.
- Las solicitudes modificadas o eliminadas (`PUT` y `DELETE /solicitudes/{id}`) no publican eventos, así que no afectan las métricas.
- Las alertas ya enviadas se guardan en memoria: tras reiniciar `notificaciones`, un mes puede alertar de nuevo.
- La API de `kafkaadmin` no tiene autenticación (uso solo de desarrollo).
- `vacaciones-metricas.DLT` se crea con el comando de la sección 8, no desde `kafkaadmin`.
- Los ids del simulador parten del reloj para no chocar con la idempotencia.
- Antes de desplegar en ECS hay que poner `APP_KAFKA_ENABLED=false` en `ecs.tf` (Kafka corre solo en local).
- El flujo completo desde el frontend (login con Cognito, backend, RabbitMQ y Kafka) se probará en la demostración grabada, porque requiere recrear la infraestructura de AWS con Terraform. Las pruebas de esta tabla usaron eventos con el mismo formato que publica el backend.
