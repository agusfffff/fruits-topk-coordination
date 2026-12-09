# Distributed Top-K Pipeline

Sistema distribuido que calcula, para cada cliente, el top de frutas por cantidad total a partir de un stock de pares (fruta, cantidad). Atiende a múltiples clientes en simultáneo y escala agregando réplicas en las etapas de suma y agregación. El problema central es de **coordinación**: que cada etapa sepa cuándo terminó la ingesta de un cliente cuando el trabajo está repartido entre varias réplicas.

Está implementado en Go, con RabbitMQ como broker y un middleware propio sobre colas y exchanges.

Nació como trabajo práctico de Sistemas Distribuidos (FIUBA, 75.74) sobre un esqueleto provisto por la cátedra.

## Arquitectura

```
Cliente ──TCP──► Gateway ──► input_queue ──► Sum × N ──hash(fruta, cliente)──► Aggregation × M ──► Join ──► Gateway ──► Cliente
                                  ▲               │
                                  └── EOF ────────┘  (reinyección)
```

![Arquitectura implementada](imgs/arquitectura_coordinacion.svg)

- **Gateway:** punto de entrada y salida. Asigna un `clientId` por conexión y traduce el protocolo externo al interno.
- **Sum:** consume `input_queue` como working queue y suma las cantidades por fruta y por cliente usando `FruitItem`, sin asumir cómo está implementada la suma.
- **Aggregation:** cada réplica recibe un subconjunto disjunto de frutas, así que su top parcial es correcto para esas frutas.
- **Join:** junta los M tops parciales de un cliente, ordena, corta en `TOP_SIZE` y devuelve el resultado al Gateway.

Entre Sum y Aggregation hay un exchange direct: cada Aggregator tiene su routing key (`aggregation_{ID}`) y su propia cola.

## Protocolo interno

Cada mensaje es un byte de opcode seguido de un JSON:

| Opcode | Mensaje | Campos |
|---|---|---|
| `D` | DataMessage | `ClientId`, `Records` |
| `E` | EOFMessage | `ClientId`, `SeenBy` |

Separar datos de fin de ingesta por opcode evita confundir un top parcial vacío con un EOF.

## Coordinación

### Multiplexación de clientes

Todo el estado de los nodos se indexa por `clientId` y se borra cuando ese cliente cierra. Varios clientes se procesan en paralelo sin mezclarse y la memoria no crece con la cantidad de clientes atendidos en el tiempo.

### Fin de ingesta entre réplicas de Sum

Como `input_queue` reparte los mensajes, el EOF de un cliente le llega a **un solo** Sum, pero todos pueden tener sumas parciales de ese cliente y cada Aggregator necesita el aviso de todos.

La solución implementada reinyecta el EOF en la misma `input_queue`, marcando qué réplicas ya lo procesaron:

```
Sum k recibe E{ClientId: c, SeenBy}:
    si k ∈ SeenBy → lo reencola sin cambios
    si no         → flush de c a los Aggregators, SeenBy += k
                    y, si faltan Sums, lo reencola
```

### Particionado Sum → Aggregation

- Cada fruta de un cliente va a un único Aggregator: `(fnv32a(fruta) + clientId) mod M`. Sumar el `clientId` evita que, si el reparto por fruta queda desparejo, el Aggregator más cargado sea siempre el mismo.
- Por cliente, cada Sum manda a cada Aggregator como mucho un `D` con todas sus frutas y un `E`.
- El EOF va a todos los Aggregators: un Sum no sabe a cuáles les mandaron frutas los demás, y un Aggregator sin frutas igual tiene que emitir su top.

### Cierre en Aggregation y Join

- **Aggregation** cuenta EOFs por cliente; con `SUM_AMOUNT` arma el top parcial y libera el estado. El top parcial hace de EOF, así que no manda uno aparte.
- **Join** cuenta tops parciales; con `AGGREGATION_AMOUNT` arma el top final.

## Decisiones y trade-offs

### EOF reinyectado en la cola de datos (implementado)

**A favor**
- Datos y control viajan por el mismo canal: cuando un Sum ve el EOF reinyectado, todos los registros del cliente ya fueron encolados antes. No hay carrera entre dato y aviso.
- No requiere cambios en Aggregation ni un canal de control aparte.

**En contra**
- Nada garantiza que el siguiente Sum en recibir el EOF sea uno de los que faltan: el EOF puede rebotar varias veces entre réplicas que ya lo vieron.
- Depende de `prefetch = 1` para que los rebotes no se acumulen; con prefetch mayor, o con más réplicas, la cantidad de reinyecciones crece y el diseño se degrada.

### Alternativa descartada: broadcast del EOF por un exchange de control

El aviso viaja por un canal distinto al de los datos y puede llegar antes que un dato ya entregado pero no procesado. Mitigarlo exige esperar el prefetch y poner un timeout, con lo que la correctitud queda atada a configurar bien dos parámetros.

### Propuesta: cierre por conteo

![Propuesta con conteo](imgs/arquitectura_propuesta_conteo.svg)

El Gateway adjunta al EOF el total de registros del cliente. Cada Sum, al cerrar, envía a cada Aggregator su parcial y cuántos registros procesó. Si después le llega un dato tardío de un cliente ya cerrado, lo manda y reenvía el conteo actualizado. Cada Aggregator cierra solo cuando la suma de conteos coincide con el total, así que espera a los tardíos sin depender del orden de llegada ni del prefetch. Es la mejora que haría primero.

## Escalabilidad

- **Clientes:** el estado es por cliente y se libera al terminar.
- **Volumen de datos:** el tráfico Sum → Aggregation crece con la cantidad de frutas distintas por cliente, no con la cantidad de registros, porque cada Sum agrega localmente antes de enviar.
- **Réplicas:** los Sums escalan por working queue y los Aggregators por partición de hash. El control por cliente es O(N × M) EOFs más al menos N reinyecciones y M tops. La reinyección es el cuello de botella: con más Sums, más rebotes del EOF.

## Middleware y shutdown

- `StartConsuming` es bloqueante y guarda el id del consumer bajo un mutex, así un `StopConsuming` concurrente (un SIGTERM durante el arranque) siempre encuentra qué cancelar.
- Se distingue un stop (canal abierto, devuelve `nil`) de una pérdida de conexión (`ErrMessageMiddlewareDisconnected`).
- Ante SIGTERM cada nodo deja de consumir, termina el mensaje en curso (incluido un envío de Sum a mitad de camino), cierra sus middlewares y sale con 0, o con 1 si hubo error.

## Limitaciones conocidas

- La terminación del EOF reinyectado no tiene una cota: depende de cómo RabbitMQ reparta los reenvíos.
- Sin tolerancia a fallos: si un nodo cae, el estado en memoria de los clientes en curso se pierde.
- Sum mantiene un middleware por Aggregator porque `Send` publica a todas las keys; un `SendTo(key, msg)` permitiría usar uno solo.

## Ejecución

| Comando | Qué hace |
|---|---|
| `make switch` | Elige uno de los escenarios provistos como `docker-compose.yaml` |
| `make up` | Levanta el sistema y sigue los logs |
| `make test` | Levanta el sistema, espera a los clientes, compara contra una ejecución serial y lo baja |
| `make down` | Detiene los contenedores y libera recursos |

| Escenario | Configuración |
|---|---|
| 1 | Un cliente, una réplica de cada nodo |
| 2 | Múltiples clientes, una réplica de cada nodo |
| 3 | Múltiples clientes, Sum replicado, un Aggregation |
| 4 | Múltiples clientes, múltiples réplicas |
| 5 | Múltiples clientes, múltiples réplicas, nombres al azar |

## Estructura

```
src/
  common/         middleware, protocolo externo e interno, FruitItem, shutdown
  gateway/ sum/ aggregation/ join/ client/
scenarios/        docker compose de los escenarios 1–5
datasets/         archivos de entrada de los clientes
verify_output.go  compara la salida contra una ejecución serial
```
