# Sistema de solicitudes de vacaciones
# DSY1107 - EXAMEN FINAL TRANSVERSAL

## 1. Resumen

Sistema donde un **solicitante** pide vacaciones y un **aprobador** las aprueba o rechaza. Cada
etapa del curso agregó una pieza a la misma base de código:

| Etapa | Qué agregó | Documentación |
|---|---|---|
| PARCIAL1 | Backend Spring Boot + RDS PostgreSQL, login con Cognito (OAuth2 PKCE), API Gateway con JWT y scopes, frontend React; todo en AWS con Terraform (ECS, Amplify, Lambda de scopes) | `docs/PARCIAL1.md` |
| PARCIAL2 | RabbitMQ: cluster de 3 nodos, notificaciones, DLQ, `rabbitadmin` | `docs/PARCIAL2.md` |
| PARCIAL3 | Kafka: eventos y métricas, `analitica`, `kafkaadmin`, Kafka UI | `docs/PARCIAL3.md` |
| **EXAMEN FINAL** | Integración de todo, reintentos en RabbitMQ, pestaña de **Métricas** para el aprobador, flujo completo por el API Gateway | este documento |

Este README es la **vista general**: diagramas, resumen de cada parte y cómo ejecutar el
conjunto. El detalle de cada etapa está en los README de `docs/`.

**Rama de esta etapa:** `etapa5-final` (a partir de `etapa4-kafka`), fusionada en `main`.

## 2. Arquitectura

```mermaid
flowchart TB
    U([Usuario]) --> FE["Frontend React<br/>Amplify o localhost:5173"]

    subgraph AWS ["AWS (Learner Lab)"]
        COG["Cognito<br/>login OAuth2 PKCE"]
        LAM["Lambda user-token-ms<br/>grupo a scopes"]
        GW["API Gateway<br/>valida JWT y scope"]
        RDS[("RDS PostgreSQL<br/>solicitudes")]
        COG --- LAM
    end

    subgraph LOCAL ["Máquina local (Docker + Spring Boot)"]
        TUN["Túnel cloudflared"]
        BE["backend :8080"]
        ANA["analitica :8099"]
        NOT["notificaciones"]
        RMQ{{"RabbitMQ<br/>3 nodos"}}
        K{{"Kafka<br/>3 brokers"}}
        ADB[("MySQL analitica<br/>:3307")]
        ADM["rabbitadmin :8097<br/>kafkaadmin :8096<br/>Kafka UI :8090"]
    end

    FE -->|"login"| COG
    FE -->|"API REST + JWT"| GW
    GW -->|"/solicitudes<br/>/metricas"| TUN
    TUN --> BE
    TUN --> ANA
    BE --> RDS
    BE --> RMQ
    BE --> K
    RMQ --> NOT
    K --> ANA
    ANA --> ADB
    ANA --> K
    K --> NOT
    ADM -.-> RMQ
    ADM -.-> K
```

- **Todas las llamadas del navegador pasan por el API Gateway** (las herramientas de administración, `kafkaadmin`, `rabbitadmin` y Kafka UI, se usan aparte, en local). El gateway es la primera barrera: valida el JWT y el scope de cada ruta antes de reenviar la petición.
- **En esta etapa final el backend corre en la máquina local** (junto con RabbitMQ y Kafka, que no se suben a la nube). El API Gateway lo alcanza por un túnel `cloudflared`. En un despliegue completo, el backend iría en ECS (`terraform/ecs.tf`).
- **RabbitMQ y Kafka conviven con roles distintos.** RabbitMQ envía avisos (cola por destinatario, cada mensaje se consume una vez). Kafka guarda el flujo de eventos para calcular métricas y permite volver a leerlo.

## 3. Login y autorización

```mermaid
sequenceDiagram
    actor Usuario
    participant App as Frontend (React)
    participant Cognito
    participant Lambda as user-token-ms
    participant GW as API Gateway
    participant Backend as Backend (local, vía túnel)
    participant RDS

    Usuario->>App: 1. Clic en "Iniciar sesión"
    App->>App: 2. Genera code_verifier y code_challenge (PKCE)
    App->>Cognito: 3. Redirige a /authorize + code_challenge
    Cognito->>Usuario: 4. Muestra el Hosted UI
    Usuario->>Cognito: 5. Ingresa correo y contraseña

    Note over Cognito,Lambda: Pre Token Generation (V2_0)
    Cognito->>Lambda: Grupo del usuario (solicitantes/aprobadores)
    Lambda->>Lambda: Traduce grupo a scopes,<br/>agrega el correo al claim
    Lambda-->>Cognito: scopesToAdd + email

    Cognito->>App: 6. Redirige de vuelta con ?code=...
    App->>Cognito: 7. POST /oauth2/token (code + code_verifier)
    Cognito->>App: 8. ID token + access token<br/>(con scope y email)

    Usuario->>App: 9. Crear / ver / decidir una solicitud
    App->>GW: 10. Petición + Authorization: Bearer access_token

    Note over GW: JWT Authorizer: firma, issuer,<br/>expiración y scope de la ruta
    alt Token inválido o sin el scope
        GW-->>App: 401 o 403 (el backend no se entera)
    else Autorizado
        GW->>Backend: 11. Reenvía la petición
        Backend->>Backend: Lee quién es y su rol del token
        Backend->>RDS: 12. Consulta o escribe la solicitud
        RDS-->>Backend: 13. Resultado
        Backend-->>GW: 14. Respuesta
        GW-->>App: 15. Respuesta
    end
    App-->>Usuario: 16. Muestra el resultado
```

**Quién decide qué.**

1. Cada usuario pertenece a un grupo de Cognito: `solicitantes` o `aprobadores`.
2. El Lambda `user-token-ms` convierte el grupo en scopes al emitir el token y agrega el correo al access token.
3. El **API Gateway** exige el scope de cada ruta (`authorization_scopes` en `terraform/main.tf`). Si falta, responde 401 o 403 y la petición **nunca llega al backend**.
4. El backend también valida la firma y el issuer del JWT con Spring Security (`issuer-uri` de Cognito) en cada petición que recibe (segunda capa; los scopes por ruta solo los exige el gateway). Además lee del token el claim `email`, para saber de quién es cada solicitud, y el grupo, para saber si quien pregunta es aprobador.

| Ruta | Método | Scope exigido por el gateway |
|---|---|---|
| `/solicitudes` | GET | `solicitudes/read` |
| `/solicitudes` | POST | `solicitudes/write` |
| `/solicitudes/{id}` | GET | `solicitudes/read` |
| `/solicitudes/{id}` | PUT, DELETE | `solicitudes/write` |
| `/solicitudes/{id}/decision` | PUT | `solicitudes/aprobar` |
| `/metricas` | GET | `solicitudes/aprobar` |

| Grupo | Scopes |
|---|---|
| `solicitantes` | `solicitudes/read`, `solicitudes/write` |
| `aprobadores` | `solicitudes/read`, `solicitudes/aprobar` |

Cómo distinguir quién respondió: el gateway contesta con cuerpo `{"message":"Unauthorized"}` (401) o
`{"message":"Forbidden"}` y un `www-authenticate` con `insufficient_scope` (403). Un 401 de Spring tiene cuerpo vacío.

Usuarios de demostración (creados por Terraform, contraseña `Duoc2026`):

| Usuario | Grupo |
|---|---|
| `test@duoc.cl`, `solicitante@duoc.cl` | solicitantes |
| `aprobador@duoc.cl` | aprobadores |

## 4. API del backend (resumen)

| Método y ruta | Quién | Resultado principal |
|---|---|---|
| `GET /solicitudes` | ambos | El solicitante ve las suyas; el aprobador ve todas |
| `GET /solicitudes/{id}` | dueño o aprobador | 200, 403 (no es suya) o 404 |
| `POST /solicitudes` | solicitante | 201; el correo sale del token, nunca del cuerpo |
| `PUT /solicitudes/{id}` | dueño | Solo en `PENDIENTE` (409 si ya fue decidida) |
| `DELETE /solicitudes/{id}` | dueño | Solo en `PENDIENTE` (204) |
| `PUT /solicitudes/{id}/decision` | aprobador | `APROBADA` o `RECHAZADA` con comentario; 409 si ya fue decidida |
| `GET /api/analitica/metricas` | aprobador (vía `GET /metricas` del gateway) | Contadores por mes |

Crear y decidir una solicitud publica un evento en RabbitMQ y en Kafka **después de guardar**.
Publicar nunca rompe la petición: si el broker falla, se escribe en el log y la solicitud se guarda igual.

## 5. Servicios, puertos y carpetas

| Carpeta / servicio | Puerto | Rol |
|---|---|---|
| `frontend/` | 5173 (dev) | React + Vite: login con Cognito, solicitudes, pestaña **Métricas** (aprobador) |
| `backend/` | 8080 | API de solicitudes (JPA + Flyway sobre RDS), productor de RabbitMQ y Kafka |
| `notificaciones/` | sin web | Consumidor RabbitMQ (3 listeners) y de Kafka (`vacaciones-metricas`, alerta de cobertura) |
| `analitica/` | 8099 | Consume `vacaciones-eventos`, calcula métricas en MySQL, publica `vacaciones-metricas`, simulador |
| `rabbitadmin/` | 8097 | Administración de RabbitMQ por HTTP |
| `kafkaadmin/` | 8096 | Administración de Kafka por HTTP |
| `rabbitmq/` | 5672-5674 (15672-15674 panel) | `docker-compose.yml` del cluster de 3 nodos |
| `kafka/` | 9092-9094, 2181 | `docker-compose.yml` con Zookeeper, 3 brokers y MySQL de analitica (3307) |
| `kafka-ui/` | 8090 | `docker-compose.yml` de Kafka UI |
| `terraform/` | – | Cognito, Lambda, API Gateway, RDS, Amplify (y ECS) |
| `user-token-ms/` | – | Código del Lambda que traduce grupos en scopes |

## 6. RabbitMQ: notificaciones

```mermaid
flowchart LR
    U["Usuario / curl"] -->|"POST /solicitudes<br/>PUT .../decision"| B["Backend<br/>(productor)"]
    B -->|"guarda"| DB[("RDS PostgreSQL")]
    B -->|"publica evento JSON"| EX{{"solicitudes.events<br/>(topic)"}}

    EX -->|"solicitud.creada"| Q1["notif.aprobador"]
    EX -->|"solicitud.decidida"| Q2["notif.solicitante"]
    EX -->|"solicitud.*"| Q3["auditoria.solicitudes"]

    Q1 --> L1["AprobadorListener"]
    Q2 --> L2["SolicitanteListener"]
    Q3 --> L3["AuditoriaListener"]

    Q1 -.->|"nack"| DLX{{"solicitudes.dlx<br/>(direct)"}}
    Q2 -.->|"nack"| DLX
    Q3 -.->|"nack"| DLX

    DLX -->|"aprobador.dead"| D1["notif.aprobador.dlq"]
    DLX -->|"solicitante.dead"| D2["notif.solicitante.dlq"]
    DLX -->|"auditoria.dead"| D3["auditoria.solicitudes.dlq"]

    ADM["rabbitadmin<br/>(API REST :8097)"] -.->|"crea / borra colas,<br/>exchanges, bindings"| EX
```

- **Casos de uso:** avisar al aprobador (`solicitud.creada`), avisar al solicitante la decisión (`solicitud.decidida`) y dejar auditoría de todo (`solicitud.*`). Los "correos" son simulados: se escriben en el log.
- **Topología:** un exchange `topic` para los eventos y un exchange `direct` para los mensajes fallidos (DLX). Las colas son *quorum* (replicadas en los 3 nodos); las DLQ expiran a las 24 h. Todos los nombres están una sola vez, en el `application.yaml` (sección `app.rabbit`).
- **Confirmación manual:** `acknowledge-mode: manual` y `prefetch: 1`. El ACK se envía después de terminar el trabajo, así que si el consumidor cae, el mensaje no se pierde.

### Manejo de errores: temporal vs. permanente

Se distingue el tipo de error en lugar de mandar todo a la DLQ al primer intento:

```mermaid
flowchart TD
    M["Llega un mensaje"] --> P["Se procesa:<br/>JSON y envío del correo (simulado)"]
    P -->|"todo bien"| A["basicAck"]
    P -->|"error permanente<br/>JSON roto, campos faltantes,<br/>estado inválido"| N["basicNack sin reencolar"]
    P -->|"error temporal<br/>el servicio de correo no responde"| R{"¿Quedan intentos?<br/>(máximo 3)"}
    R -->|"sí"| W["Espera 2 s"]
    W --> P
    R -->|"no"| N
    N --> D["RabbitMQ lo manda al DLX<br/>y queda en la DLQ"]
```

| Tipo de error | Ejemplo | Qué pasa |
|---|---|---|
| **Permanente** | JSON inválido, faltan campos, estado que no es `APROBADA`/`RECHAZADA` | Va a la DLQ en el **primer** intento: reintentar fallaría igual |
| **Temporal** | El servicio de correo no responde (`ErrorTransitorioException`) | Hasta 3 intentos con 2 s de espera; si se agotan, va a la DLQ |

- Los logs usan `[FAILED]` en cada intento fallido y `[DLQ]` cuando el mensaje se descarta; `ACK enviado` cuando termina bien.
- Para demostrar el error temporal, `CorreoSimulado` puede fallar las primeras N veces de cada mensaje: se inicia `notificaciones` con `--app.correo.fallos-simulados=2` (se recupera al tercer intento) o `=99` (agota los intentos y va a la DLQ). Por defecto vale `0`.
- Es un reintento **bloqueante**: mientras se reintenta, el consumidor (con `prefetch: 1`) espera, como máximo unos 4 s por mensaje.

### rabbitadmin (puerto 8097)

Crea y elimina colas (quorum), exchanges y bindings con RabbitMQ en marcha, con validación de la entrada.

| Método y ruta | Qué hace | Éxito |
|---|---|---|
| `POST /queues`, `GET /queues/{name}`, `DELETE /queues/{name}` | Crear, consultar y borrar una cola | 201 / 200 / 204 |
| `POST /exchanges`, `DELETE /exchanges/{name}` | Crear (`direct`, `topic`, `fanout`) y borrar un exchange | 201 / 204 |
| `POST /bindings`, `DELETE /bindings` | Unir y separar una cola de un exchange | 201 / 204 |

Un rechazo de RabbitMQ nunca se informa como éxito: 400 (entrada inválida), 404 (no existe), 409 (conflicto de RabbitMQ) o 503 (sin conexión al cluster).

## 7. Kafka: eventos y métricas

```mermaid
flowchart LR
    BE["backend"] -->|"clave = solicitudId"| T1[["vacaciones-eventos<br/>3 particiones, 7 días"]]
    SIM["Simulador"] --> T1
    T1 -->|"grupo analitica-eventos"| ANA["analitica"]
    ANA --> DB[("MySQL analitica<br/>contadores por mes")]
    ANA -->|"clave = mes"| T2[["vacaciones-metricas<br/>compactado"]]
    T2 -->|"grupo notificaciones-cobertura"| NOT["notificaciones"]
    NOT --> AL["[ALERT]<br/>riesgo de cobertura"]
    T1 -.->|"error"| D1[["vacaciones-eventos.DLT"]]
    T2 -.->|"error"| D2[["vacaciones-metricas.DLT"]]
```

| Topic | Particiones / RF | Política | Clave | Productor | Consumidor (grupo) |
|---|---|---|---|---|---|
| `vacaciones-eventos` | 3 / 3 | delete, 7 días | `solicitudId` | backend, simulador | analitica (`analitica-eventos`) |
| `vacaciones-metricas` | 3 / 3 | **compact** | mes `yyyy-MM` | analitica | notificaciones (`notificaciones-cobertura`) |
| `vacaciones-eventos.DLT` | 3 / 3 | delete, 30 días | la original | analitica | revisión humana |
| `vacaciones-metricas.DLT` | 3 / 3 | delete, 30 días | la original | notificaciones | revisión humana |

- **Para qué Kafka y no solo RabbitMQ:** el log queda retenido, cada grupo lee todo a su ritmo, el topic compactado guarda el estado actual de cada mes y un grupo puede **volver a leer** desde el principio (replay).
- **Garantías:** `acks=all` y `min.insync.replicas=2`, así que con un broker caído se sigue escribiendo. La clave `solicitudId` mantiene el orden de una misma solicitud (creada antes que decidida).
- **Reglas de negocio de `analitica`:** el mes sale de la fecha de inicio; los días se cuentan corridos incluyendo ambos extremos; la **idempotencia** guarda cada `messageId` en `processed_message` (clave primaria) en la misma transacción que el contador, así un evento repetido se ignora.
- **Alerta de cobertura:** `notificaciones` lanza `[ALERT]` la primera vez que un mes llega a 3 vacaciones **aprobadas** (`app.cobertura.umbral-aprobadas`). Crear o rechazar solicitudes no la activa.
- **Errores en los consumidores:** los permanentes (JSON roto, evento sin `messageId`, fechas incoherentes) van directo al DLT; los temporales (por ejemplo MySQL caído) se reintentan 5 veces con esperas de 1, 2, 4 y 8 s antes de ir al DLT.

### kafkaadmin (puerto 8096)

Equivale a `rabbitadmin` para Kafka, con el cliente `Admin`. Al iniciar crea los topics (`NewTopic`); en ejecución permite:

| Recurso | Operaciones |
|---|---|
| `/api/topics` | Listar, describir, crear, cambiar configuración (retención, política), aumentar particiones y borrar |
| `/api/groups` | Listar grupos, ver miembros, offsets y lag, y **rebobinar** offsets (`POST .../reset-offsets`) |
| `/api/dead-letters?topic=` | Leer los DLT con los headers decodificados (origen, motivo del fallo) |

Los errores de Kafka se traducen a HTTP: 404, 409 (ya existe o el grupo está activo), 400, 503 y 502.

## 8. Frontend

- Login con Cognito (OAuth2 Authorization Code + PKCE) y uso del access token en cada llamada.
- **Solicitante:** crea, edita y elimina sus solicitudes pendientes y ve su estado.
- **Aprobador:** ve todas las solicitudes y las aprueba o rechaza con un comentario. Además tiene la pestaña **Métricas** (`Metricas.jsx`): solicitudes creadas, aprobadas, rechazadas y días aprobados por mes, con el nivel de cobertura (normal, riesgo desde 3 aprobadas, crítico desde 6; el nivel crítico es solo visual).
- Las direcciones se leen de `public/config.json`, que no se versiona. Se crea a mano con los valores de `terraform output` y tiene estas claves: `region`, `cognitoDomain`, `clientId`, `redirectUri`, `apiUrl` (base del API Gateway) y `metricasUrl` (`apiUrl` + `/metricas`).

## 9. Infraestructura

**Local (Docker Compose), tres archivos:**

| Archivo | Contenido |
|---|---|
| `rabbitmq/docker-compose.yml` | Cluster de 3 nodos `rabbitmq:4-management` |
| `kafka/docker-compose.yml` | Zookeeper, 3 brokers `cp-kafka:7.5.0` (heap de 512 MB) y MySQL de analitica |
| `kafka-ui/docker-compose.yml` | Kafka UI |

**AWS (Terraform, `terraform/`):** Cognito (pool, cliente SPA, grupos, usuarios), Lambda de scopes, API Gateway (authorizer JWT y rutas con scope), RDS PostgreSQL y Amplify. Para esta etapa se aplicaron solo estas piezas, no ECS.

## 10. Cómo ejecutarlo

```bash
# 1. Infraestructura local
docker compose -f rabbitmq/docker-compose.yml up -d
docker compose -f kafka/docker-compose.yml up -d      # esperar ~1 min a los brokers
docker compose -f kafka-ui/docker-compose.yml up -d   # http://localhost:8090

# 2. AWS (solo lo necesario; ECS no se aplica)
cd terraform && terraform init
terraform apply \
  -target=aws_db_instance.postgres \
  -target=aws_cognito_user_pool_domain.hosted_ui \
  -target=aws_cognito_user_pool_client.spa \
  -target=aws_cognito_resource_server.solicitudes \
  -target=aws_cognito_user_in_group.demo_solicitante \
  -target=aws_cognito_user_in_group.demo_solicitante2 \
  -target=aws_cognito_user_in_group.demo_aprobador \
  -target=aws_lambda_permission.cognito \
  -target=aws_apigatewayv2_route.solicitudes \
  -target=aws_apigatewayv2_stage.default
# luego, para la ruta /metricas:
terraform apply -target=aws_apigatewayv2_integration.metricas -target=aws_apigatewayv2_route.solicitudes
terraform output              # valores para config.json y application.yaml

# 3. Servicios (kafkaadmin primero: crea los topics)
cd kafkaadmin && ./mvnw spring-boot:run
cd notificaciones && ./mvnw spring-boot:run
cd analitica && ./mvnw spring-boot:run
cd backend && SPRING_DATASOURCE_PASSWORD=<clave de RDS> ./mvnw spring-boot:run

# 4. Túneles hacia el API Gateway (dos terminales)
cloudflared tunnel --url http://localhost:8080   # backend
cloudflared tunnel --url http://localhost:8099   # analitica
#   y apuntar las 4 integraciones del gateway a esas URL con
#   aws apigatewayv2 update-integration --api-id <api_id> --integration-id <id> --integration-uri "<URL>/solicitudes" ...

# 5. Frontend
cd frontend && npm install && npm run dev   # http://localhost:5173
```

- El `issuer-uri` de Cognito y la URL de RDS del `application.yaml` del backend corresponden a este despliegue; tras un nuevo `terraform apply` hay que actualizarlos (o pasarlos por variables de entorno).
- Al terminar: `terraform destroy`.

### Despliegue: Amplify y túneles

**Frontend en Amplify.** Terraform crea la app de Amplify y su rama `main`, sin repositorio conectado; el contenido se publica con la CLI de AWS:

1. `npm run build` compila a `dist/frontend/browser`.
2. El build copia `public/config.json` (con la dirección de `localhost`). Se reemplaza la copia de `dist` por una con el `redirectUri` de Amplify, porque Cognito devuelve al usuario a esa dirección después del login. El `config.json` local no se toca.
3. Se comprime el contenido de esa carpeta en `deploy.zip`, con `index.html` en la raíz.
4. `aws amplify create-deployment` entrega una dirección de subida; el zip se sube con `curl -T` y se activa con `aws amplify start-deployment`.

**Backend y `analitica` detrás del API Gateway (túneles).** El gateway solo puede reenviar a direcciones públicas, y el backend corre en la máquina local junto con RabbitMQ y Kafka (que no se suben a la nube). Un túnel `cloudflared` expone cada puerto local:

| Túnel hacia | Rutas del gateway que lo usan | Dirección a la que reenvía |
|---|---|---|
| backend (`:8080`) | `/solicitudes`, `/solicitudes/{id}`, `/solicitudes/{id}/decision` | `<túnel>/solicitudes`, `<túnel>/solicitudes/{id}`, `<túnel>/solicitudes/{id}/decision` |
| analitica (`:8099`) | `/metricas` | `<túnel>/api/analitica/metricas` |

Terraform declara las cuatro integraciones con una dirección de relleno y `ignore_changes = [integration_uri]`. Con los túneles en marcha, la dirección real se asigna con la CLI (el mismo trabajo que hacía el workflow de despliegue con la IP de ECS):

```bash
aws apigatewayv2 update-integration --region us-east-1 --api-id <api_id> \
  --integration-id <id> --integration-uri "https://<túnel>.trycloudflare.com/solicitudes"
```

El frontend nunca conoce las direcciones de los túneles: en `config.json`, `apiUrl` es la dirección del gateway y `metricasUrl` es el gateway más `/metricas`. Si un túnel se reinicia, su dirección cambia y solo hay que repetir `update-integration`.

**Comprobar que el gateway es la primera barrera** (los tres casos con `curl`, usando un access token de Cognito):

| Petición | Respuesta | Quién responde |
|---|---|---|
| Sin token | `401` con `{"message":"Unauthorized"}` | API Gateway; el backend no registra nada |
| Token de solicitante en `PUT .../decision` | `403` con `{"message":"Forbidden"}` y `insufficient_scope` | API Gateway |
| Token válido con el scope | `200` con los datos de RDS | El backend, a través del túnel |

El flujo funciona igual desde `localhost:5173` y desde la dirección de Amplify. Otra persona puede probarlo con los usuarios de demostración mientras la máquina y los túneles sigan encendidos.

## 11. Decisiones y limitaciones

- **El API Gateway es la barrera de seguridad.** Los servicios detrás (`analitica`, `kafkaadmin`, `rabbitadmin`) no validan el token por su cuenta: se tratan como privados, y los dos administradores son herramientas locales de desarrollo, sin autenticación. El backend valida el JWT como segunda capa.
- **Túneles.** El gateway llega al backend y a `analitica` por túneles `cloudflared` rápidos (ver "Despliegue: Amplify y túneles"), sin garantía de disponibilidad. Si uno se reinicia, su dirección cambia y hay que volver a apuntar las integraciones.
- **Recursos de AWS temporales.** Se destruyen con `terraform destroy` cuando ya no se necesiten (las credenciales del Learner Lab son temporales); los valores del `application.yaml` corresponden a ese despliegue. Los workflows de GitHub Actions no se usan en esta etapa.
- **Correos simulados** (solo log). El error temporal solo se reproduce con `app.correo.fallos-simulados`.
- **Sin reproceso automático de dead letters:** se leen con `kafkaadmin` y las DLQ de RabbitMQ en su panel; reenviarlos es manual.
- `PUT` y `DELETE /solicitudes/{id}` no publican eventos, así que no afectan las métricas.
- Antes de desplegar el backend en ECS hay que poner `APP_KAFKA_ENABLED=false` en `ecs.tf` (Kafka corre solo en local).
