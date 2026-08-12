# Documentación de Arquitectura y Diseño Técnico: Desafío Tapi

> 💡 **Documento Técnico de Arquitectura y Diseño de Sistemas**  
> **Proyecto:** Engine de Consultas Diarias a Proveedores (High-Throughput & Zero Concurrency)  
> **Tecnologías:** AWS Serverless Ecosystem (EventBridge Scheduler, SQS FIFO Queues, AWS Lambda / Managed Compute Runtimes, Managed Database Proxy & Engine, AWS Secrets Manager, VPC PrivateLink).

---

## 🎯 1. Análisis del Problema y Requerimientos

### Matriz de Requerimientos y Desafíos Técnicos

| Requerimiento del Desafío | Desafío Técnico de Ingeniería | Solución de Arquitectura Diseñada |
| :--- | :--- | :--- |
| **1M+ Consultas Diarias Distribuidas** | Evitar picos masivos a las 00:00 hs y nivelar la carga sobre la API interna a lo largo del día (~11.57 req/seg). | **EventBridge Scheduler + Dispatcher Lambda** con `BASE_BATCH_SIZE = 3.500` cada 5 min y autoescalado dinámico hasta `MAX_BATCH_SIZE = 10.000`. |
| **Evitar Concurrencia por Proveedor** | Garantizar que **nunca** existan 2 solicitudes HTTP simultáneas al mismo proveedor. | **Amazon SQS FIFO Queue** asignando `MessageGroupId = record.provider`. |
| **Garantía de Idempotencia** | Evitar efectos secundarios o duplicidad de resultados ante reentregas de SQS FIFO (*At-Least-Once Delivery*). | **Idempotencia en 3 Niveles**: `MessageDeduplicationId` en SQS + Cabecera `Idempotency-Key` en HTTP + `ON CONFLICT` en DB. |
| **Prevención de Tiempos Muertos e Inanición entre Proveedores** | Evitar que un solo proveedor acapare los 3.500 lugares del lote dejando al resto de los proveedores sin peticiones en cola (tiempo muerto). | **Balanceo Round-Robin por Proveedor (`ROW_NUMBER() OVER`)** garantizando diversidad de proveedores en cada lote. |
| **Manejo Resiliente de Errores** | Diferenciar fallos temporales de fallos permanentes para no saturar proveedores caídos. | Motor de Clasificación de Errores (**Retryable vs. Non-Retryable**) + **Full Jitter Exponential Backoff** + **Dead Letter Queue (DLQ)**. |
| **Guardar Resultados en Base de Datos** | Soportar alto volumen de escrituras en la base de datos sin agotar las conexiones del motor relacional. | **Amazon RDS Proxy** multiplexando conexiones de cientos de Lambdas en paralelo hacia un pool controlado en la base de datos. |
| **Escalabilidad a N Millones de Filas** | Evitar que la tabla principal sufra degradación de performance a medida que escala a 10M o 100M+ de registros. | **Índices Parciales** sobre registros pendientes + **Particionamiento por Rangos Diarios**. |
| **Gobernanza de Contratos de API** | Estandarizar formalmente los payloads y respuestas entre servicios para evitar ambigüedades. | Especificación oficial **OpenAPI 3.0**. |

---

## 📐 2. Arquitectura del Sistema (AWS)

### A. Diagrama del Flujo de Procesamiento

```mermaid
graph TD
    EB["1. EventBridge Scheduler<br/>(Cron trigger cada 5 minutos)"] -->|Despierta cron| DL["2. Dispatcher Lambda<br/>(Lote Dinámico ~3.500 a 10.000)"]
    DL -->|Encola mensajes| SQS["3. SQS FIFO Queue<br/>(MessageGroupId = provider)"]
    SQS -->|Entrega 1 a la vez por grupo| WL["4. Worker Lambdas<br/>(Consumo en Paralelo por Proveedor)"]
    WL -->|Petición HTTP POST HTTPS| API["5. API Interna Objetivo<br/>(Ejecuta 2 Lambdas)"]
    WL -->|Persiste resultados| DB["6. RDS Proxy & Managed Database<br/>(Tabla query_results)"]
```

---

### B. Arquitectura

#### 1. Capa de Orquestación y Programación (Amazon EventBridge Scheduler)
* **Función:** Actúa como el orquestador temporal del sistema.
* **Mecanismo:** Se programa una regla cron que dispara la ejecución cada 5 minutos (288 ejecuciones diarias).
* **Propósito:** En lugar de mantener servidores de cómputo encendidos de forma ininterrumpida, EventBridge activa la arquitectura serverless únicamente cuando es momento de despachar un nuevo lote de consultas.

#### 2. Capa de Despacho, Paginación e Inmunidad a Bloqueos (Dispatcher Lambda)
* **Función:** Recupera las consultas pendientes de la base de datos y las encola en el sistema de mensajería.
* **Mecanismo:** La Dispatcher Lambda se ejecuta dentro de una subred privada de la VPC y accede a la base de datos mediante **Amazon RDS Proxy**.

> 💡 **Auto-Scaling Dinámico del Tamaño de Lote (`batch_size`)**  
> **Mapeo de Capacidad (1M+ consultas/día):** Para alcanzar el objetivo de 1.000.000 de consultas en 24 horas, el sistema requiere procesar una tasa promedio de **~11.57 consultas/segundo** ($\approx 3.472$ registros por cada intervalo de 5 minutos).  
> **Cálculo Dinámico:** En cada ejecución, la Dispatcher Lambda consulta la cantidad de registros pendientes (`PENDING`) y calcula el tamaño del lote mediante la fórmula:  
> `batch_size = min(MAX_BATCH_SIZE, max(BASE_BATCH_SIZE, pending / BACKLOG_FACTOR))`  
> * En condiciones normales utiliza un `BASE_BATCH_SIZE = 3.500` cada 5 minutos.  
> * Ante acumulación de backlog por caídas previas, el tamaño se incrementa progresivamente hasta un máximo configurable `MAX_BATCH_SIZE = 10.000`, evitando generar una carga excesiva sobre SQS, Lambda o la API interna.  
> **Garantía de Concurrencia:** *El tamaño del batch determina cuánto trabajo se incorpora al pipeline, pero no determina la concurrencia por proveedor. La serialización continúa siendo garantizada mediante `MessageGroupId = record.provider` en SQS FIFO.*

> 💡 **Prevención de Tiempos Muertos y Distribución Equitativa entre Proveedores (Round-Robin SQL)**  
> **Desafío de Arquitectura:** Si un lote contuviera únicamente peticiones de un solo proveedor pesado, se generaría un tiempo muerto (*starvation*) en el resto de los proveedores, cuyos workers quedarían sin peticiones en cola.  
> **Solución:** La consulta de la Dispatcher Lambda utiliza **funciones de ventana (*Window Functions*)** para distribuir equitativamente la extracción entre todos los proveedores activos (limitando a un máximo de N peticiones por proveedor por lote).  
> **Resultado:** Garantiza que **todos los proveedores tengan peticiones cargadas simultáneamente en sus colas lógicas de SQS FIFO**. Al surtir la cola con diversidad de proveedores, múltiples Worker Lambdas pueden procesar en paralelo todos los proveedores sin tiempos muertos.

> 💡 **Manejo de Batches Retrasados e Inmunidad a Solapamiento de Ejecuciones**  
> **Estrategia Arquitectónica:** Si la ejecución de una Dispatcher Lambda se retrasa e interseca con el siguiente ciclo programado de 5 minutos, la arquitectura garantiza inmunidad total mediante el uso de transacciones de base de datos y **bloqueos a nivel de fila con omisión de registros bloqueados (*Skip Locked*)**:  
> 1. Las peticiones seleccionadas cambian de estado inmediatamente a procesamiento.  
> 2. Si una segunda instancia de la Dispatcher Lambda se activa en paralelo, la consulta omite automáticamente los registros que están siendo procesados por la primera instancia.  
> **Resultado:** Cero riesgo de duplicidad de mensajes, cero bloqueos de base de datos y capacidad nativa para absorber retrasos de forma elástica.

#### 3. Capa de Colas y Control de Concurrencia (Amazon SQS FIFO Queue & DLQ)
* **Función:** Garantizar el orden de entrega, la deduplicación y el control estricto de cero concurrencia por proveedor.
* **Mecanismo:** SQS FIFO clasifica conceptualmente los mensajes en sub-colas lógicas utilizando el identificador del proveedor como grupo de mensaje.
* **Garantía de Cero Concurrencia:** AWS SQS FIFO garantiza nativamente que mientras un Worker Lambda procesa un mensaje asignado a un grupo de proveedor específico, ningún otro Worker Lambda recibirá mensajes de ese mismo grupo. Sin embargo, mensajes pertenecientes a grupos de proveedores diferentes son entregados y procesados simultáneamente por otras instancias. Esto logra cero concurrencia por proveedor a nivel de infraestructura, sin requerir servicios externos de bloqueo distribuido.
* **Dead Letter Queue (DLQ):** Si una petición agota el límite máximo de reintentos permitidos, SQS desvía automáticamente el mensaje a una cola de mensajes fallidos (*Dead Letter Queue*) para su posterior inspección operadora y disparo de alarmas.

#### 4. Capa de Ejecución y Consumo (Worker Lambdas)
* **Función:** Consumir los mensajes de la cola y despachar las llamadas HTTP hacia la API interna.
* **Mecanismo:** AWS Lambda escala de forma elástica para consumir los mensajes de proveedores diferentes.
* **Gestión de Credenciales:** Para autenticarse ante la API objetivo, la Lambda recupera las credenciales desde **AWS Secrets Manager**. Con el fin de minimizar latencias y evitar peticiones repetidas a la API de secretos, las credenciales se almacenan en una memoria caché local dentro de la RAM del contenedor durante su tiempo de vida efímero.
* **Invocación HTTP:** Realiza la petición mediante protocolos seguros de transporte (HTTPS / TLS 1.3) hacia el servicio objetivo.

#### 5. Capa de Resiliencia, Cortacircuitos y Manejo de Errores (Error Classifier & Full Jitter Engine)
* **Función:** Clasificar las respuestas HTTP en errores temporales o definitivos y proteger la infraestructura ante caídas de proveedores.
* **Mecanismo:**
  * **Patrón Cortacircuitos (*Circuit Breaker*):** Si un proveedor entra en degradación severa (ej. latencias superiores a 5 segundos o fallas continuas durante su ventana operativa), se activa un cortacircuitos que pausa temporalmente la entrega de mensajes de ese grupo específico en SQS FIFO durante un intervalo de enfriamiento. Esto evita agotar reintentos inútiles y protege la salud del sistema.
  * **Errores Transitorios (HTTP 5xx, Rate Limits HTTP 429, Timeouts de Red):** El sistema registra el fallo temporal, aplica una demora calculada mediante el algoritmo de **Backoff Exponencial con Jitter Aleatorio (*Full Jitter*)** para prevenir sobrecargas sobre servicios en recuperación, y notifica la falla al sistema de colas. La cola retiene el mensaje y lo vuelve a poner disponible tras el tiempo de visibilidad correspondiente.
  * **Errores Permanentes (HTTP 4xx como Bad Request o Unauthorized):** El sistema registra la falla definitiva en la base de datos y resuelve el mensaje de la cola. SQS elimina la petición de la cola al confirmar su procesamiento, evitando reintentos inútiles.

#### 6. Capa de Persistencia, Conexiones y Garantía de Idempotencia (RDS Proxy + Engine Administrado)
* **Función:** Registrar el resultado final y la auditoría de cada consulta garantizando idempotencia estricta ante reentregas de SQS FIFO.

> 💡 **Garantía de Idempotencia en 3 Niveles (Prevención de Ejecución Duplicada)**  
> Dado que SQS + Lambda opera bajo un modelo de entrega de al menos una vez (*At-Least-Once Delivery*), una falla de red previa a la eliminación del mensaje puede causar una reentrega. La arquitectura previene duplicaciones mediante 3 capas de defensa:  
> 1. **Deduplicación en SQS FIFO:** Cada mensaje publicado incluye `MessageDeduplicationId = SHA256(record.id + scheduled_time)`. SQS ignora duplicados dentro de la ventana de deduplicación.  
> 2. **Cabecera HTTP de Idempotencia en la Worker Lambda:** Al invocar la API interna objetivo, la Worker Lambda adjunta la cabecera HTTP `Idempotency-Key: query_record_uuid`. Si la API interna recibe una reentrega, retorna la respuesta cacheada sin re-ejecutar efectos secundarios.  
> 3. **Idempotencia de Persistencia SQL (`ON CONFLICT`):** La inserción en `query_results` utiliza restricciones únicas relacionales `UNIQUE(query_id, attempt_number)` o cláusulas `ON CONFLICT DO UPDATE`. Esto garantiza que una reentrega jamás genere registros duplicados en la base de datos.

#### 7. Capa de Red y Seguridad (AWS VPC & PrivateLink)
* **Función:** Aislar la infraestructura y proteger la información sensible.
* **Mecanismo:** La arquitectura está desplegada íntegramente dentro de subredes privadas sin asignación de direcciones IP públicas. El tráfico hacia los servicios administrados de AWS (SQS, Secrets Manager, CloudWatch) se canaliza de forma privada mediante **puntos de enlace de VPC (*VPC Interface Endpoints / AWS PrivateLink*)**, garantizando que los datos transiten exclusivamente por la red interna de la nube.

---

## 🔑 3. Justificación de las Decisiones Arquitectónicas

### Alternativas Evaluadas y Descartadas

| Patrón Alternativo Evaluado | Por qué fue Descartado | Elección Adoptada y Justificación |
| :--- | :--- | :--- |
| **Distributed Locks en Redis (Redlock / ElastiCache)** | Requiere administrar un cluster de Redis, suma costo mensual fijo y es susceptible a locks colgados si la Lambda falla. | **Amazon SQS FIFO Queue**: 100% Serverless, cero costo en reposo y maneja el bloqueo de concurrencia por grupo a nivel de infraestructura. |
| **Amazon Kinesis Data Streams** | Diseñado para streaming masivo en orden estricto por shard, pero reintentar un solo mensaje bloquea todo el shard completo. | **Amazon SQS FIFO Queue**: Permite reintentar o aislar un mensaje individual en la DLQ sin bloquear el procesamiento de otros proveedores. |
| **Conexión Directa de Lambda a Base de Datos** | Cada instancia de Lambda abre conexiones TCP directas, sobrepasando rápidamente el límite de conexiones del motor relacional. | **Amazon RDS Proxy**: Multiplexa y mantiene un pool de conexiones persistentes, protegiendo la disponibilidad de la base de datos. |
| **Cron Centralizado en Servidor EC2** | Representa un punto único de falla (SPOF) y genera costos de cómputo ininterrumpido 24/7. | **EventBridge Scheduler + Serverless Lambda**: Alta disponibilidad nativa Multi-AZ y cobro únicamente por milisegundos de ejecución. |

---

## 🛡️ 4. Diseño de Seguridad y Aislamiento de Red

1. **Aislamiento Total de Red (Zero Public Exposure):**
   - El motor relacional de base de datos y los entornos de ejecución de AWS Lambda residen en **subredes privadas aisladas (Multi-AZ)** dentro de la VPC, sin interfaces de red públicas.
2. **Conectividad Privada mediante AWS PrivateLink:**
   - La comunicación con los servicios administrados (SQS, Secrets Manager, CloudWatch) transita por **puntos de enlace de interfaz (VPC Endpoints)** dentro del backbone de la nube, sin salir a redes públicas ni requerir pasarelas de red NAT.
3. **Estrategia de Cifrado:**
   - **Datos en Reposo (*At Rest*):** Almacenamiento de base de datos y secretos cifrados mediante **AWS KMS (AES-256)**.
   - **Datos en Tránsito (*In Transit*):** Protocolos **HTTPS / TLS 1.3** obligatorios para comunicaciones HTTP y cifrado SSL habilitado para conexiones a la base de datos.
4. **Principio de Mínimo Privilegio (IAM & Security Groups):**
   - Políticas de control de acceso IAM acotadas estrictamente a los recursos requeridos.
   - Reglas de firewall de red (*Security Groups*) que permiten conexiones al motor de base de datos únicamente desde la interfaz de RDS Proxy.

---

## 🗄️ 5. Modelo de Persistencia y Escalabilidad Relacional

### A. Diseño de Entidades de Dominio
El modelo de datos se estructura conceptualmente en dos entidades relacionales principales:
* **Entidad de Consultas (`Queries`):** Almacena las peticiones programadas indicando el identificador del proveedor, la ruta del endpoint, el cuerpo del payload en formato de objeto estructurado, el estado actual de la petición y su horario de ejecución.
* **Entidad de Historial y Auditoría (`Query Results`):** Conserva la trazabilidad completa de cada intento de ejecución, registrando el código HTTP devuelto, el payload de respuesta, detalles de error, cantidad de reintentos y timestamp de ejecución.

### B. Rendimiento mediante Índices Parciales
* **Estrategia:** Se define un **índice parcial** enfocado exclusivamente en las peticiones en estado pendiente junto con su horario de programación.
* **Justificación:** Al ignorar los registros completados o fallidos, el tamaño del índice se mantiene extremadamente compacto, permitiendo que la lectura de peticiones pendientes responda en tiempos sub-5 milisegundos sin esccanear la tabla completa.

### C. Estrategia de Particionamiento por Rangos de Fecha
* **Estrategia:** Se adopta un esquema de **particionamiento relacional por rangos de fecha** sobre la tabla de consultas.
* **Justificación de Escalabilidad (10M - 100M+ Filas):** La información se organiza físicamente en sub-tablas por períodos diarios. Esto habilita la **poda de particiones (*Partition Pruning*)** durante las lecturas y permite depurar o archivar datos históricos mediante el borrado directo de particiones físicas sin generar bloqueos en el motor de base de datos.

---

## ⚙️ 6. Ciclo de Vida de Desarrollo (SDLC)

1. **Gobernanza de Ambientes:**
   - **Development (Dev):** Entorno para integración continua y pruebas funcionales.
   - **Staging (Stg):** Réplica de producción destinada a pruebas de carga de alto volumen.
   - **Production (Prod):** Entorno de producción aislado con controles de acceso restringidos.
2. **Estrategia de Control de Código (GitFlow):**
   - Uso de ramas principales de integración y ramas de características. Integración mediante revisiones de código y validaciones automáticas.
3. **Pipeline de Integración y Despliegue Continuo (CI/CD):**
   - Automatización de tareas de compilación, verificación de tipado estático, ejecución de suites de pruebas unitarias y despliegue declarativo de infraestructura serverless.
4. **Observabilidad Estructurada y Trazabilidad:**
   - Emisión de registros en formato estructurado JSON inyectando **identificadores de correlación (*Correlation IDs*)** por consulta y proveedor para análisis centralizado de logs.
   - Configuración de alarmas de métricas para monitorear el volumen de mensajes en la cola de errores (*DLQ*) y tasas de falla.

---

## 📊 7. Plan de Desarrollo (Work Breakdown Structure por Fases)

El plan de implementación se organiza en 6 Fases de Ejecución Técnica incremental:

* **Fase 1: Especificación Arquitectónica, Modelo de Dominio y Contratos de API**
  - Definición de la topología Serverless, diseño de subredes VPC, puntos de enlace privados y estandarización del contrato HTTP objetivo mediante la especificación OpenAPI 3.0.
* **Fase 2: Estrategia de Persistencia, Índices Parciales y Particionamiento**
  - Creación del modelo relacional de datos, diseño de índices parciales para lecturas rápidas y definición de la estrategia de particionamiento por rangos para alta escalabilidad.
* **Fase 3: Desarrollo de Lógica de Despacho y Consumo**
  - Implementación del módulo de conexión a base de datos mediante RDS Proxy, gestión de caché de secretos y lógica de los componentes de despacho y consumo.
* **Fase 4: Capa de Resiliencia, Idempotencia y Observabilidad Estructurada**
  - Implementación del motor de clasificación de errores, algoritmo de retardo con *Full Jitter*, patrón cortacircuitos, garantía de idempotencia en 3 niveles y formateador de registros estructurados.
* **Fase 5: Infraestructura como Código (IaC)**
  - Declaración automatizada de la infraestructura (colas SQS FIFO, DLQ, reglas temporales, subredes y políticas IAM de acceso acotado).
* **Fase 6: Aseguramiento de Calidad y Pruebas**
  - Ejecución de pruebas unitarias de componentes de resiliencia y validación mediante simulación de ejecución e integración de arquitectura.
