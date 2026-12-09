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
- **Sum:** consume `input_queue` como working queue (se reparten las tareas) y suma las cantidades por fruta y por cliente con `FruitItem`, sin asumir cómo está implementada la suma.
- **Aggregation:** cada réplica recibe un subconjunto disjunto de frutas, por ende su top parcial es correcto para esas frutas.
- **Join:** junta los M tops parciales de un cliente, ordena, corta en `TOP_SIZE` y devuelve el resultado al Gateway.

Entre Sum y Aggregation hay un exchange direct: cada Aggregator tiene su routing key (`aggregation_{ID}`) y su propia cola.

## Protocolo interno

Cada mensaje es un byte de opcode seguido de un JSON:

| Opcode | Mensaje | Campos |
|---|---|---|
| `D` | DataMessage | `ClientId`, `Records` |
| `E` | EOFMessage | `ClientId`, `SeenBy` |

De esta manera, se distingue claramente un top parcial vacío de un EOF.

## Coordinación

### Multiplexación de clientes

El estado de los nodos se guarda por `clientId` y se borran cuando ese cliente cierra. Así varios clientes se procesan en paralelo sin mezclarse, y la memoria no crece con la cantidad de clientes atendidos.

### Coordinación del EOF entre Sums

Como `input_queue` reparte los mensajes, el EOF de un cliente le llega a **un solo** Sum. Los demás pueden tener sumas parciales de ese cliente y no se enteran de que terminó. A esto se suma que cada Aggregator espera el EOF de todos los Sums.

La solución implementada reinyecta el EOF en la misma `input_queue`, marcando en `SeenBy` los Sums que ya lo procesaron:

```
Sum k recibe E{ClientId: c, SeenBy}:
    si k ∈ SeenBy → lo reencola sin cambios
    si no         → flush de c a los Aggregators, SeenBy += k
                    y, si faltan Sums, lo reencola
```

### Particionado Sum → Aggregation

- Cada fruta de un cliente va a un solo Aggregator: `(fnv32a(fruta) + clientId) mod M`. Por ende, ese Aggregator tiene el total de la fruta. Se suma el `clientId` al hash para que, si el reparto por fruta queda desparejo, el Aggregator más cargado no sea siempre el mismo.
- Por cliente, cada Sum le manda a cada Aggregator como mucho un `D` con todas sus frutas y después su `E`.
- El EOF va a todos los Aggregators: un Sum no sabe a cuáles les mandaron frutas los otros Sums, y un Aggregator sin frutas igual tiene que mandar su top.

### Cierre en Aggregation y Join: esperar a todas las entradas

- **Aggregation** cuenta EOFs por cliente. Cuando recibió `SUM_AMOUNT`, arma el top parcial y borra el estado. El top parcial hace de EOF, así que no hace falta mandar uno aparte.
- **Join** cuenta tops parciales. Cuando recibió `AGGREGATION_AMOUNT`, arma el top final.

## Decisiones y trade-offs

### EOF reinyectado en input_queue (implementado)

**Lo positivo**
- Los datos y el EOF viajan por el mismo canal: cuando un Sum recibe el EOF reinyectado, todos los registros del cliente ya estaban encolados antes. No hay carrera entre dato y EOF.
- No hace falta modificar los Aggregators ni sumar un canal de control.

**Lo negativo**
- Nada garantiza que el siguiente Sum que reciba el EOF sea uno de los que faltan: un Sum que ya lo vio lo vuelve a reencolar, y el EOF puede rebotar varias veces.
- Se sostiene con `prefetch = 1` para que los rebotes no se acumulen. Con un prefetch mayor, o con más Sums, crecen las reinyecciones y el diseño se degrada.

### Alternativa descartada: broadcast del EOF por un exchange de control

El EOF viaja por otra conexión que los datos, así que puede llegar antes que un dato ya entregado y todavía no procesado: se pierde el orden de llegada. Para mitigarlo habría que esperar los N mensajes de prefetch y poner un timeout, de manera que el correcto funcionamiento depende de configurar bien los dos.

### Propuesta: cierre por conteo

![Propuesta con conteo](imgs/arquitectura_propuesta_conteo.svg)

El Gateway agrega al EOF el total de registros del cliente. Cada Sum, al recibir el EOF, le manda a cada Aggregator su parcial y cuántos registros procesó. Si después le llega un dato tardío de un cliente que ya cerró, se lo manda al Aggregator y reenvía el conteo actualizado. Cada Aggregator guarda el conteo de cada Sum y solamente cierra cuando la suma da el total, por ende espera a los tardíos sin depender del orden de llegada ni del prefetch. Es la mejora que haría primero.

## Escalabilidad

- **Clientes:** el estado es por cliente y se libera al terminar.
- **Volumen de datos:** el tráfico Sum → Aggregation crece con la cantidad de frutas distintas por cliente, no con la cantidad de registros, porque cada Sum agrega localmente antes de enviar.
- **Réplicas:** los Sums escalan por working queue y los Aggregators por partición del hash. El control por cliente es O(N × M) EOFs, más al menos N reinyecciones y M tops. La reinyección es el cuello de botella: con más Sums, más rebotes del EOF.

## Middleware y shutdown

- `StartConsuming` es bloqueante y guarda el id del consumer bajo un mutex. Un `StopConsuming` concurrente espera el lock y siempre encuentra un id para cancelar. De esta manera, un SIGTERM durante el arranque no se pierde.
- Se distingue un stop (el canal sigue abierto, devuelve `nil`) de una desconexión (`ErrMessageMiddlewareDisconnected`).
- Ante un SIGTERM, cada controlador deja de consumir y termina el mensaje en curso (incluido un envío de Sum a mitad de camino). Después cierra sus middlewares y sale con 0, o con 1 si hubo error.

## Limitaciones conocidas

- No hay una cota para la reinyección del EOF: depende de cómo RabbitMQ reparta los reenvíos.
- Sin tolerancia a fallos: si un controlador se cae, se pierde el estado en memoria de los clientes en curso.
- Sum tiene un middleware por Aggregator porque `Send` publica a todas las keys. Con un `SendTo(key, msg)` alcanzaría con uno solo, creado con las M keys.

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
