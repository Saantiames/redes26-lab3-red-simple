# Laboratorio 3: Transporte
**Redes y Sistemas Distribuidos — FaMAF**

## Integrantes

- Ames, Santiago
- Nogués Margarit, Facundo Tomás
- Pellegrino, Máximo Alejandro
- Vega Farfán, Tomás Abel

---

## 1. Resumen 

El trabajo consistió en simular con OMNeT++ una red con buffers finitos que presentaban complicaciones para la entrega de paquetes para estudiar distintos casos, donde se presentaban problemas de control de flujo y problemas de congestión. Se implementaron dos escenarios con distinto cuello de botella y se analizó dónde aparecen las pérdidas en cada caso. Sobre esa base se diseñó un mecanismo de control por ventanas con retroalimentación desde el receptor, logrando reducir las pérdidas en ambos escenarios a costa de un aumento en la demora promedio.

---

## 2. Introducción

El transporte de datos sobre redes con buffers finitos presenta dos problemas distintos a ser solucionados. El **control de flujo** que evita que el transmisor le envíe datos más rápido de lo que el receptor puede procesarlos, protegiendo a este ultimo. El **control de congestión** evita que el tráfico sature los buffers de los nodos intermedios de la red, protege a esta misma.

Este laboratorio distingue ambos problemas experimentalmente mediante dos escenarios:

- **Caso 1 — Control de flujo:** el cuello de botella está en el receptor (`rxBuffer → Sink`, 0.5 Mbps) es más
  lento que la red. Los paquetes llegan al receptor más rápido de lo que el Sink los consume; las
  pérdidas aparecen en el `rxBuffer`.

- **Caso 2 — Control de congestión:** el cuello de botella está en la red (`queue → nodeRx`,
  0.5 Mbps). La red no puede transportar todo lo que el transmisor inyecta; las pérdidas aparecen
  en la `queue` intermedia.

---

## 3. Métodos

### Topología

Todos los buffers tienen capacidad finita; los paquetes que llegan a una cola llena se descartan.
Los parámetros base son los del enunciado (paquetes de 12500 bytes, buffers de 200 paquetes,
delay de 100 µs, simulación de 200 s). Los dos casos difieren solo en las tasas:

| Enlace | Caso 1 | Caso 2 |
|---|---|---|
| nodeTx → queue | 1 Mbps | 1 Mbps |
| queue → nodeRx | 1 Mbps | **0.5 Mbps** |
| rxBuffer → Sink | **0.5 Mbps** | 1 Mbps |

### Implementación — Parte 1

- **Generator:** genera `cPacket` con tamaño en bytes para que OMNeT++ calcule la duración de transmisión en canales con datarate. Registra paquetes generados con `cOutVector`.
- **Queue:** límite de buffer con descarte al llenarse; tiempo de servicio desde `channel->calculateDuration(pkt)`; registra ocupación y descartes.
- **network.ned / omnetpp.ini:** tasas parametrizadas para correr ambos casos sin modificar código.

### Algoritmo de control — Parte 2

Se reemplazaron los buffers por `TransportTx` y `TransportRx` y se agregó un canal de retorno, llamado feedbackQueue, que no debe confundirse con la feedbackQueue que se usa de buffer de almacenamiento de feedback en `TransportRx`.

**Variables de control.** `rwnd` se calcula en `TransportRx` con `computeRwnd() = bufferSize - buffer.getLength()`

`TransportTx` mantiene `cwnd`, que estima la capacidad disponible de la red. 

La ventana efectiva es la menor de ellas, `min(rwnd, cwnd)` y determina cuántos paquetes puede haber en vuelo simultáneamente.

**Condición de envío.** `TransportTx` despacha un paquete solo si `inFlight < min(rwnd, cwnd)`:

```cpp
while (inFlight < std::min(rwnd, (int)cwnd) && !txBuffer.isEmpty()) {
    sendNextPacket();
    inFlight++;
}
```

Esto implementa a la vez control de flujo (limitado por `rwnd`) y control de congestión
(limitado por `cwnd`).

**Feedback.** Esto fue una decisión de diseño nuestra: Como este protocolo no es TCP y no implementamos ACKs, no se organiza el feedback como piggybacking en ACKs. Por ende, el ratio de mensajes de feedback queda a disposición nuestra. Se crea una linea aparte por la que se devuelven mensajes de feedback

**Detección de congestión.** La `queue` intermedia marca los paquetes con `ecn=true` cuando su
ocupación supera el 90% del buffer. `TransportRx` reenvía esa señal en el campo `ecn` del paquete de Feedback.

**Crecimiento de cwnd.** Hay tres escenarios de crecimiento, Congestion, Slow Start y Congestion Avoid. En el caso de Slow start se le aumenta linealmente en 1 por paquete de Feedback, a menos que se observe que pasa el umbral de `ssthresh`, donde se pasa al estado Congestion Avoid ralentizando su crecimiento a `1.0/cwnd` para evitar el colapso.
Con `fb->getKind() == 1` (O sea, con congestión) se reduce en 1.1 el cwnd. Este comportamiento AIMD es análogo a la fase de evitación de congestión de TCP:

```cpp
if (fb->getKind() == 1) {
    cwnd = std::max(1.0, cwnd / 1.1);  // reducción multiplicativa
} else if(cwnd < ssthresh){
    cwnd += 1.0;                       // crecimiento aditivo lineal
} else {
    cwnd += 1.0 / cwnd;                // crecimiento aditivo logaritmico
}
```
Esta es la inicialización de los valores: 
```cpp
   // Arrancamos conservadores hasta que llegue el primer paquete
    cwnd     = 1.0;
    rwnd     = 1;
    inFlight = 0;
```
---

## 4. Resultados

### Parte 1 — Sin control

#### Caso 1 (0,1s entre envios)

*![Figura 1: Paquetes perdidos.](./graficos/Parte%201%20(sin%20control)/caso1/gi0,1s/gi0,1s-PacketDrops.png)*
[Figura 1: Paquetes perdidos.]

*![Figura 2: Ocupacion del buffer.](./graficos/Parte%201%20(sin%20control)/caso1/gi0,1s/gi0,1s-RxBuffer.png)*
[Figura 2: Ocupacion del buffer del receptor]

#### Caso 1 (1,0s entre envios)

*![Figura 3: Ocupacion del buffer.](./graficos/Parte%201%20(sin%20control)/caso1/gi1,0s/gi1,0s-RxBuffer.png)*
[Figura 3: Ocupacion del buffer del receptor]

> Se puede ver que el receptor no es capaz de consumir paquetes a la velocidad que le llegan, logrando un problema de control de flujo.


*![Figura 4: Carga ofrecida vs recibida.](./graficos/Parte%201%20(sin%20control)/caso1/carga_ofrecida_vs_util_punto1.png)*
[Figura 4: Carga ofrecida vs Util segun tasa de envio]

---

#### Caso 2 (0,1s entre envios)


*![Figura 5: Paquetes perdidos](/graficos/Parte%201%20(sin%20control)/caso2/caso2-0,1-packet_loss.png)*
[Figura 5: Paquetes perdidos]

*![Figura 6: Ocupación de la cola](/graficos/Parte%201%20(sin%20control)/caso2/caso2-0,1-QUEUE.png)*
[Figura 6: Ocupacion del buffer de la cola intermedia]

#### Caso 2 (0,2s entre envios)


*![Figura 7: Ocupación de la cola](/graficos/Parte%201%20(sin%20control)/caso2/caso2-0,2-queue.png)*
[Figura 7: Ocupacion del buffer de la cola intermedia]

> Podemos observar que hay un problema en la cola intermedia, donde cuando le llegan mensajes mas rapido de lo que es capaz de transmitirlos, hay perdida de paquetes

*![Figura 8: Carga recibida vs Carga util.](/graficos/Parte%201%20(sin%20control)/caso2/Ofrecida-Vs-Recibida.png)*
[Figura 8: Carga ofrecida vs Util segun tasa de envio]


### Parte 2 — Con control por ventanas

#### Caso 1 (0,1s entre envios)

*![Figura 9: rwnd](/graficos/Parte%202%20(con%20control)/Caso%201/0,1s-rwnd.png)*
[Ventana del receptor]
*![Figura 10: cwnd](/graficos/Parte%202%20(con%20control)/Caso%201/0,1s-cwnd.png)*
[Ventana de congestion]
*![Figura 11: Effective Window](/graficos/Parte%202%20(con%20control)/Caso%201/0,1s-effectiveWindow.png)*
*![Figura 12: In Flight](/graficos/Parte%202%20(con%20control)/Caso%201/0,1s-inFlight.png)*
<!-- Interpretar: ¿qué variable limita effectiveWindow, rwnd o cwnd? ¿Se observa el patrón
     AIMD en cwnd? ¿Cuándo actúa cada mecanismo? -->

*[Figura 6: Evolución de rwnd, cwnd, effectiveWindow e inFlight vs. tiempo — Caso 2 con control.]*

<!-- Interpretar: ¿cuándo aparecen las señales ECN y cómo reacciona cwnd?
     ¿Cómo difiere del Caso 1? -->

*[Figura 7: Carga ofrecida vs. carga útil — 4 curvas: Caso 1 sin control, Caso 1 con control,
  Caso 2 sin control, Caso 2 con control. Ejes: paquetes/s.]*

<!-- Interpretar: comparar las 4 curvas. ¿El control mejora la carga útil? ¿A qué costo?
     ¿Hay diferencia entre Caso 1 y Caso 2 con control? -->

*[Figura 8: Paquetes descartados con y sin control — Casos 1 y 2.]*

<!-- Interpretar: ¿las pérdidas se eliminan o solo se reducen? ¿En qué caso funciona mejor? -->

### Competición

```
./lab3-kickstarter -u Cmdenv -c Competicion
```

| Grupo | goodput (pkt/s) | lossRate (%) | avgDelay (s) | stability (pkt) |
|---|---|---|---|---|
| [] | — | — | — | — |

<!-- Describir brevemente qué configuración del algoritmo produjo estos valores y qué
     trade-off representan (ej: bajo lossRate a costa de mayor avgDelay). -->

---

## 5. Discusión

Los resultados de la Parte 1 confirman que la perdida de paquetes tiene causas distintas según el escenario. En el Caso 1 el `rxBuffer` es el que se llena (Figura 2) porque el Sink no puede consumir los paquetes tan rápido como llegan; se generan entonces paquetes perdidos. Situacion que se revierte en el momento que la tasa de envio se hace mayor. En el Caso 2 ocurre otro escenario critico: la `queue` se satura (Figura 3) por el enlace lento, y el `rxBuffer` queda
poco cargado. Esta diferencia es la distinción entre control de flujo y control de congestión.

El mecanismo de ventanas aborda ambos casos con la misma estructura, pero la variable dominante
difiere. En el Caso 1 es `rwnd` quien frena al transmisor: el receptor anuncia poco espacio y eso
limita `inFlight` antes de que `cwnd` se reduzca (Figura 5). En el Caso 2 es `cwnd` la que trabaja:
las señales ECN de la `queue` disparan reducciones multiplicativas que regulan el ritmo de inyección
(Figura 6). Esto explica por qué el algoritmo funciona en ambos casos pero a través de caminos
distintos.

**Costos observados.** El control introduce demora adicional porque los paquetes esperan en el
`txBuffer` hasta que la ventana lo permite (observable en avgDelay de la tabla de Competición).
El patrón AIMD produce ciclos de "diente de sierra" en `cwnd`: períodos de subutilización
inmediatamente después de cada reducción, seguidos de crecimiento lento. A mayor carga ofrecida,
estos ciclos son más frecuentes.

**Limitaciones.**

La señal ECN es reactiva: el transmisor recibe el aviso de congestión con al menos un RTT de
retardo respecto a la saturación real de la `queue`. Durante ese intervalo pueden seguir llegando
paquetes que se descartan, lo que explica que las pérdidas se reduzcan pero no se eliminen
completamente en el Caso 2. Un enfoque proactivo basado en el aumento del delay (como TCP Vegas)
podría anticipar la congestión antes del drop.

<!-- Agregar otras limitaciones propias del diseño: ausencia de retransmisión, comportamiento
     con múltiples flujos, oscilaciones fuertes, casos borde observados, etc. -->

---

## Anexo: Uso de herramientas de Inteligencia Artificial

| Herramienta | Para qué se usó | Prompts o interacciones relevantes | Cómo se validaron las respuestas |
|---|---|---|---|
| — | — | — | — |

## COMPETICIÓN
Grupo | goodput (pkt/s) | lossRate (%) | avgDelay (s) | stability (pkt)
14    | 4.99            | 0            | 49.89        | 7.87

Algunos comentarios sobre lo que muestran las métricas:
* lossRate = 0% -> los controles de flujo y congestión funcionan bien, no se dropea nada.
* avgDelay = 49.89s -> muy alto, indica que los paquetes pasan mucho tiempo en los buffers (principalmente el Tx con bufferSize = 2000000)
* goodput = 4.99 pkt/s -> limitado por el cuello de botella de queueToRxDatarate = 0.5Mbps
* stability = 7.87 -> ventana bastante estable

El delay alto es el trade-off principal de nuestro diseño: sacrificio de latencia a cambio de cero pérdidas.

### Como ejecutar la competición
Desde la raíz del repo, con el entorno de OMNeT++ activado:
`./out/clang-release/lab3-kickstarter -f omnetpp.ini -c Competicion -u Cmdenv`
El resultado se guarda en results, y son los archivos: Competicion-#0.sca, Competicion-#0.vci y Competicion-#0.vec