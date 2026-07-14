# Taller Redis – Arquitecturas Orientadas por Eventos (EDA)

**Curso:** ARSW – Arquitecturas de Software
**Docente:** Ing. Rodrigo Gualtero
**Estudiante:** Eduardo Rico Duarte

## 1. Introducción

Este informe documenta el desarrollo del taller práctico sobre **Arquitecturas Orientadas por Eventos (Event-Driven Architecture, EDA)** usando **Redis Streams** como bróker de eventos. La idea central del taller es entender que, en este tipo de arquitectura, un servicio no le "avisa" directamente a los demás servicios cuando algo pasa, sino que publica un **evento** (un hecho que ya ocurrió) en un canal común, y son los demás servicios los que deciden si les interesa reaccionar a ese evento o no. Esto permite que los servicios estén desacoplados entre sí: el que publica no necesita saber quién ni cuántos lo están escuchando.

El caso de uso escogido para el taller es el de un banco que registra transferencias entre cuentas. Cada vez que se crea una transferencia, se publica un evento llamado `TransferenciaCreada`, y varios servicios reaccionan a ese evento de forma independiente.

## 2. Objetivos

- Comprender el funcionamiento de una arquitectura orientada por eventos y el rol que cumple un bróker de mensajes.
- Usar **Redis Streams** como mecanismo de persistencia y distribución de eventos.
- Implementar un productor de eventos y varios consumidores organizados en **grupos de consumidores** (consumer groups), de manera que cada grupo procese el evento de forma independiente y sin competir entre sí.
- Aplicar los conceptos de **confirmación de lectura (ACK)** y **reintento/recuperación de mensajes pendientes**, propios de los sistemas de mensajería confiables.
- Desarrollar la actividad propuesta en el enunciado: agregar un tercer consumidor (`auditoria-group`) que persista cada evento recibido, simulando un servicio de auditoría.

## 3. Marco conceptual 

Para entender el taller es necesario tener claros algunos conceptos básicos manejados en la arquitectura orientada por eventos:

| Concepto | Explicación |
|---|---|
| **Evento** | Un hecho que ya sucedió en el negocio. Se nombra en pasado, por ejemplo `TransferenciaCreada`. |
| **Productor** | El servicio que publica el evento. No sabe (ni le importa) quién lo va a consumir. |
| **Consumidor** | El servicio que reacciona al evento. Puede haber varios consumidores agrupados. |
| **Bróker** | La infraestructura que recibe, guarda y entrega los eventos. En este taller, ese rol lo cumple Redis. |
| **Stream** | El canal (o "cola") donde se van agregando los eventos en orden. En el taller se llama `banco.transferencias`. |
| **Grupo de consumidores** | Un conjunto de consumidores que comparten la lectura del stream. Cada grupo tiene su propio puntero de lectura, así que un mismo evento puede ser procesado por varios grupos distintos sin que se estorben entre sí. |
| **ACK (acknowledge)** | Confirmación de que un consumidor ya terminó de procesar un evento. Si el consumidor se cae antes de confirmar, el evento queda "pendiente" y puede ser reclamado por otro consumidor. |
| **Idempotencia** | Que un evento se pueda procesar más de una vez sin generar efectos duplicados en el negocio (por ejemplo, usando el `eventId`). |

Redis ofrece dos formas de mensajería: **Pub/Sub**, que es instantánea pero no guarda los mensajes (si el consumidor está desconectado, los pierde); y **Streams**, que sí persiste los eventos, permite reprocesarlos y llevar control de qué se ha confirmado y qué no. Por eso, para este taller se usó **Redis Streams**, ya que se necesita confiabilidad.

## 4. Arquitectura implementada

El proyecto es una aplicación **Spring Boot** (Java 21) que se conecta a una instancia de **Redis** corriendo en un contenedor Docker. La arquitectura general quedó así:

```
                         ┌──────────────────────────┐
   POST /transferencias  │   Stream: banco.transferencias   │
  ───────────────────►   │        (Redis Streams)           │
    (Controller)         └──────────────┬───────┬──────────┘
                                          │       │        │
                            fraude-group │notif-group│ auditoria-group
                                          ▼       ▼        ▼
                                    FraudeConsumer  NotificacionConsumer  AuditoriaConsumer
                                                                              │
                                                                              ▼
                                                                        auditoria.log
```

- El **productor** publica el evento en el stream `banco.transferencias`.
- Existen **tres grupos de consumidores independientes**: `fraude-group`, `notif-group` y `auditoria-group`. Cada uno recibe **su propia copia lógica** del evento, es decir, los tres procesan el mismo evento sin competir por él (a diferencia de si todos estuvieran en el mismo grupo, donde el evento solo lo tomaría uno de ellos).
- Cada consumidor, luego de procesar el mensaje, hace el **ACK** correspondiente a su grupo.

## 5. Componentes desarrollados

### 5.1 Modelo del evento – `TransferenciaCreada`

Representa el evento de negocio. Contiene los campos mínimos necesarios para que cualquier consumidor pueda procesar el evento sin tener que consultar información adicional en otro lado: `eventId`, `transferId`, `from`, `to`, `amount`, `currency` y `createdAt` (fecha de creación, para trazabilidad).

### 5.2 Configuración de Redis – `RedisConfig`

Se define un `RedisTemplate` configurado con serializadores de tipo `String`, tanto para las llaves como para los valores del stream, de manera que los eventos queden almacenados en Redis en un formato legible (texto plano) y no serializado en binario.

### 5.3 Productor – `TransferenciaProducer` y `TransferenciaController`

- `TransferenciaProducer` arma el evento `TransferenciaCreada` y lo publica en el stream `banco.transferencias` usando el comando `XADD` (a través de `redisTemplate.opsForStream().add(...)`).
- `TransferenciaController` expone un endpoint **`POST /transferencias`**, que al ser invocado dispara la creación del evento y devuelve el **ID** que Redis le asigna al mensaje dentro del stream (equivalente a hacer `XADD` desde la API).

### 5.4 Consumidores

Los tres consumidores siguen el mismo patrón: al arrancar la aplicación (anotación `@PostConstruct`), cada uno lanza un **hilo virtual** (`Thread.startVirtualThread`, una característica de Java 21) que queda en un ciclo infinito escuchando el stream con `XREADGROUP`, bloqueando la lectura hasta 5 segundos en espera de nuevos eventos. Cuando llega un evento, lo procesa y confirma con `XACK`.

| Consumidor | Grupo | Qué hace |
|---|---|---|
| `FraudeConsumer` | `fraude-group` | Simula el análisis antifraude: imprime el evento recibido en consola y confirma. |
| `NotificacionConsumer` | `notif-group` | Simula el envío de una notificación: imprime el evento en consola y confirma. |
| `AuditoriaConsumer` | `auditoria-group` | **Componente extra pedido en la actividad sugerida del enunciado.** Además de imprimir el evento, lo **persiste en un archivo (`auditoria.log`)** como registro histórico, y luego confirma la lectura. |

Este tercer consumidor de auditoría corresponde exactamente a la actividad sugerida al final de la guía: *"agregar un tercer consumidor `auditoria-group` que guarde cada `TransferenciaCreada`"*.

## 6. Flujo de ejecución

1. Se levanta Redis mediante Docker (`compose.yaml`), en el puerto `6379`.
2. Se crean los grupos de consumidores sobre el stream `banco.transferencias` (`fraude-group`, `notif-group`, `auditoria-group`).
3. Se levanta la aplicación Spring Boot. Al iniciar, los tres consumidores quedan escuchando el stream en segundo plano.
4. Se invoca el endpoint `POST /transferencias`.
5. El productor publica el evento `TransferenciaCreada` en el stream (`XADD`).
6. Los tres consumidores, de manera independiente y concurrente, reciben el evento (`XREADGROUP`), lo procesan y confirman su lectura (`XACK`).
7. El consumidor de auditoría, adicionalmente, deja el registro guardado en `auditoria.log`.

## 7. Pruebas y verificación

Para comprobar el correcto funcionamiento del sistema se realizó una batería de pruebas manuales, invocando el endpoint con `curl` y verificando el estado del stream desde `redis-cli` / PowerShell. A continuación se documenta cada prueba con su respectiva evidencia.

### 7.1 Publicación de eventos

Se invocó varias veces el endpoint `POST /transferencias` (`curl.exe -X POST http://localhost:8080/transferencias`). Cada llamada dispara internamente un `XADD`, y Redis responde con el ID asignado al evento dentro del stream:

![Publicación de varios eventos vía curl](<imagenes/consactivos1.png>)

Para confirmar que las publicaciones efectivamente quedaron persistidas, se consultó el tamaño del stream con `XLEN banco.transferencias`, obteniendo 4 entradas (una por cada llamada realizada):

![XLEN banco.transferencias](<imagenes/consactivos2.png>)

Con `XRANGE banco.transferencias - +` se verificó además el contenido completo de un evento publicado, confirmando que todos los campos de `TransferenciaCreada` (`eventId`, `transferId`, `from`, `to`, `amount`, `currency`, `createdAt`) quedaron almacenados correctamente en el stream:

![XRANGE del stream banco.transferencias](<imagenes/banco.transferencias(xrange).png>)

### 7.2 Consumo distribuido (fraude, notificaciones y auditoría)

Con la aplicación Spring Boot corriendo, se verificó en consola que, para un mismo evento (`recordId=1784046492822-0`, `eventId=evt-001`), los tres consumidores lo recibieron y procesaron de forma independiente y concurrente, cada uno desde su propio grupo:

![Consola: los tres consumidores procesan el mismo evento](<imagenes/1..png>)

Esto confirma que `fraude-group`, `notif-group` y `auditoria-group` no compiten entre sí por el mensaje: cada grupo mantiene su propio puntero de lectura y los tres reciben una copia lógica independiente del mismo evento.

### 7.3 Persistencia del consumidor de auditoría

Se validó que `AuditoriaConsumer` efectivamente escribió el evento recibido en el archivo `auditoria.log`, revisando su contenido desde PowerShell con `Get-Content .\auditoria.log`:

![Contenido de auditoria.log](<imagenes/auditoria.log.png>)

### 7.4 Estado de los grupos de consumidores

Con `XINFO GROUPS banco.transferencias` se verificó el estado de los tres grupos tras el procesamiento normal: los tres muestran `pending = 0` y el mismo `last-delivered-id`, es decir, todos están al día con sus respectivos `XACK` y sin mensajes atascados:

![XINFO GROUPS banco.transferencias](<imagenes/banco.transferencias(groups).png>)

### 7.5 Simulación de caída de un consumidor

Siguiendo la actividad sugerida en el enunciado, se simuló la caída de un consumidor (`consumidor-caido`) del grupo `fraude-group`: se realizó una lectura con `XREADGROUP` pero deliberadamente no se ejecutó el `XACK` correspondiente, imitando un fallo del servicio justo antes de confirmar el procesamiento.

Al consultar `XPENDING banco.transferencias fraude-group`, el mensaje quedó registrado como **pendiente**, asociado al consumidor caído:

![XPENDING muestra el mensaje pendiente del consumidor caído](<imagenes/caida.png>)

Esto demuestra la ventaja de Redis Streams frente a Pub/Sub: cuando un consumidor falla antes de confirmar, el evento no se pierde, sino que queda registrado en la Pending Entries List (PEL) del grupo, listo para ser reclamado (por ejemplo, con `XCLAIM` o `XAUTOCLAIM`) y reprocesado por otro consumidor sano del mismo grupo.

## 8. Conclusiones

- Redis Streams resultó una herramienta sencilla y liviana para implementar una arquitectura orientada por eventos con garantías de persistencia, algo que Pub/Sub no ofrece.
- El uso de **grupos de consumidores** permite que distintos servicios (fraude, notificaciones, auditoría) reaccionen al mismo evento de forma totalmente independiente, sin necesidad de que el productor conozca su existencia. Esto es justamente lo que se busca en una arquitectura desacoplada.
- El mecanismo de `ACK` junto con `XPENDING` garantiza que, si un consumidor falla antes de confirmar el procesamiento, el evento no se pierde y puede recuperarse, lo cual es clave para construir sistemas confiables.
- Implementar el consumidor de auditoría permitió entender de forma práctica cómo se puede extender una arquitectura de eventos agregando nuevos servicios "escuchas" sin modificar en absoluto al productor ni a los demás consumidores existentes, evidenciando el bajo acoplamiento que ofrece este patrón.

## 9. Cómo ejecutar el proyecto

```bash
# 1. Levantar Redis
docker compose up -d

# 2. Crear los grupos de consumidores (desde redis-cli)
docker exec -it taller-redis redis-cli
XGROUP CREATE banco.transferencias fraude-group $ MKSTREAM
XGROUP CREATE banco.transferencias notif-group $
XGROUP CREATE banco.transferencias auditoria-group $

# 3. Ejecutar la aplicación
./mvnw spring-boot:run

# 4. Publicar un evento de prueba
curl -X POST http://localhost:8080/transferencias
```

## 10. Tecnologías utilizadas

- **Java 21** (hilos virtuales)
- **Spring Boot 4.1** (Web, Data Redis, Docker Compose support)
- **Redis 7** (Streams, Consumer Groups)
- **Docker / Docker Compose**
- **Maven**
