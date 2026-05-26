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
[Figura 9: Ventana del receptor]


*![Figura 10: cwnd](/graficos/Parte%202%20(con%20control)/Caso%201/0,1s-cwnd.png)*
[Figura 10: Ventana de congestion]


*![Figura 11: Effective Window](/graficos/Parte%202%20(con%20control)/Caso%201/0,1s-effectiveWindow.png)*
[Figura 11: Ventana efectiva]


*![Figura 12: In Flight](/graficos/Parte%202%20(con%20control)/Caso%201/0,1s-inFlight.png)*
[Figura 12: Paquetes en vuelo]

> Se puede ver como la ventana efectiva se posa sobre un 1 constante pues el receptor no es capaz de funcionar al mismo ritmo sin perdida, forzando a que haya un solo paquete en vuelo. 


---

#### Caso 2 (0,1s entre envios)

*![Figura 13: rwnd](/graficos/Parte%202%20(con%20control)/Caso%202/0,1s-rwnd.png)*
[Figura 13: Ventana del receptor]


*![Figura 14: cwnd](/graficos/Parte%202%20(con%20control)/Caso%202/0,1s-cwnd.png)*
[Figura 14: Ventana de congestion]


*![Figura 15: Effective Window](/graficos/Parte%202%20(con%20control)/Caso%202/0,1s-effectiveWindow.png)*
[Figura 15: Ventana efectiva]


*![Figura 16: In Flight](/graficos/Parte%202%20(con%20control)/Caso%202/0,1s-InFlight.png)*
[Figura 16: Paquetes en vuelo]


### Competicion
Grupo | goodput (pkt/s) | lossRate (%) | avgDelay (s) | stability (pkt)
--- | --- | --- | --- | ---
14    | 4.99            | 0            | 49.89        | 7.87

Algunos comentarios sobre lo que muestran las métricas:
* lossRate = 0% -> los controles de flujo y congestión funcionan bien, no se pierde ningun paquete.
* avgDelay = 49.89s -> muy alto, indica que los paquetes pasan mucho tiempo en los buffers (principalmente el Tx con bufferSize = 2000000)
* goodput = 4.99 pkt/s -> limitado por el cuello de botella de queueToRxDatarate = 0.5Mbps
* stability = 7.87 -> ventana bastante estable

El delay alto es el trade-off principal de nuestro diseño: sacrificio de latencia a cambio de cero pérdidas.

### Como ejecutar la competición
Desde la raíz del repo, con el entorno de OMNeT++ activado:
`./out/clang-release/lab3-kickstarter -f omnetpp.ini -c Competicion -u Cmdenv`
El resultado se guarda en results, y son los archivos: Competicion-#0.sca, Competicion-#0.vci y Competicion-#0.vec

## 5. Discusión

Los resultados de la Parte 1 confirman que la perdida de paquetes tiene causas distintas según el escenario. En el Caso 1 el `rxBuffer` es el que se llena (Figura 2) porque el Sink no puede consumir los paquetes tan rápido como llegan; se generan entonces paquetes perdidos. Situacion que se revierte en el momento que la tasa de envio se hace mayor. En el Caso 2 ocurre otro escenario critico: la `queue` se satura (Figura 6) por el enlace lento, y el `rxBuffer` queda poco cargado. Esta diferencia es la distinción entre control de flujo y control de congestión.

El mecanismo de ventanas adoptado en la Parte 2 del proyecto aborda ambos casos con la misma estructura, pero la variable dominante difiere. En el Caso 1 es `rwnd` quien frena al transmisor (Figura 9): el receptor anuncia poco espacio y eso limita `inFlight` (Figura 12). En el Caso 2 es `cwnd` la que cumple esa funcion: las señales kind de la `queue` disparan reducciones multiplicativas que regulan la ventana efectiva (Figura 15). Esto explica por qué el algoritmo funciona en ambos casos pero a través de caminos distintos.

**Costos observados.** El control introduce demora adicional porque los paquetes esperan en el `txBuffer` hasta que la ventana lo permite (observable en avgDelay de la tabla de Competición). El patrón AIMD produce ciclos de "diente de sierra" en `cwnd`: períodos de subutilización inmediatamente después de cada reducción, seguidos de crecimiento lento. A mayor carga ofrecida, estos ciclos son más frecuentes.

**Idoneidad de los resultados**: En nuestro caso logramos eliminar los problemas de congestion y de flujo que presentaba la red. Prueba de esto son los resultados de las ejecuciones de los Casos 1, 2 y la competición. Esto no garantiza los mismos resultados en redes que tengan distintas dificultades

#### **Limitaciones.**

La señal ECN es reactiva: el transmisor recibe el aviso de congestión con al menos un RTT de retardo respecto a la saturación real de la `queue`. Durante ese intervalo pueden seguir llegando paquetes que se descartan, lo que explica que las pérdidas se reduzcan pero no se eliminen completamente en el Caso 2 teoricamente.

Nuestra implementación tiene algunos detalles que podrian ser mejorados, como por ejemplo 

1. El **control de congestion** podria ser menos brusco y no tener tantas oscilaciones.
2. El **control de flujo** podría ser mejor (mediante avisos periódicos del receptor) para garantizar que los paquetes no van a perderse, en vez de reducir la probabilidad al reducir la ventana al minimo.


---
## 6. Decisiones de diseño
### Política de feedback: 
 
- TransportRx envía un paquete de feedback packet **periodicamente**, mas especificamente cada N paquetes de datos. Si bien en TCP hay un feedback por cada mensaje por piggybacking con el **ACK**, nuestro protocolo no cuenta con acks por mensaje, por ende la cantidad de feedback
    queda a decisión nuestra como decisión de diseño. Enviamos un feedback por cada paquete recibido, por dos motivos:
    1) Más fácil de implementar y entender (feedback inmediato)
    2) Máxima información para que Tx pueda reaccionar rápido ante cambios en rw otra decisión implicaría mayor complejidad y un control menos fino a cambio demenor overhead de feedback

### TransportTx  —  Transporte del lado del emisor con control de flujo y congestión basados en ventana
---

### Variables de ventana:
- **rwnd**: Ventana del receptor. Establecida por TransportRx en cada paquete de feedback, refleja el espacio libre en paquetes en el búfer receptor. Este se inicializa en 200
- **cwnd**: Ventana de congestión. Mantenida localmente por TransportTx. Empieza en 1 y sube o baja dependiendo de señales de congestión: 
    -  No hay congestión → Incremento aditivo (AI): cwnd += 1 por cada ACK 
    - Hay congestión    → Decremento multiplicativo (MD): cwnd = max(1, cwnd/2)* effectiveWindow = min(rwnd, cwnd)
    
    Se inicializa en el threshold
- **inFlight**: Paquetes mandados pero todavía no confirmados por un paquete de feedback. Se inicializa en 0 

```cpp
void TransportTx::initialize() {
    ...
    cwnd     = ssthresh;
    rwnd     = 200;
    inFlight = 0;
    inCongestion = false;
    ...
}
```
### Regla de envío

```cpp
while (inFlight < effectiveWindow && !buffer.isEmpty()){ 
    sendNextPacket();
}
```
### Formato del paquete de feedback (cPacket)

- **kind** = 0  →  no hay congestión  
- **kind** = 1  →  congestión detectada por el receptor
- **byteLength**  →  valor rwnd (slots libres en el búfer rx, en paquetes)

Esta es la informacion que viaja en la respuesta

### Cableado de gates (compuertas)

- fromApp       ← Generator.out
- toNet$o (out) → queue.in           (ruta de salida de datos)
- toNet$i (in)  ← feedbackQueue.out  (ruta de retorno de feedback)*/

### TransportRx  —  Transporte del lado receptor con feedback rwnd
---

### Responsabilidades

- Almacena temporalmente paquetes de datos entrantes y los drena hacia el sink.
- Después de cada paquete recibido, envía un paquete de feedback devuelta a TransportTx.

### Computación rwnd
```cpp 
rwnd = bufferSize - buffer.getLength()
```
Este es el número de slots libres en el búfer receptor.

Es enviado en cada paquete de feedback para que TransportTx pueda aplicar control de flujo `effectiveWindow = min(rwnd, cwnd)`
### Señal de congestión
- kind = 0  →  OK (ocupación del búfer < congestionThreshold)
- kind = 1  →  Congested (ocupación del búfer ≥ congestionThreshold)

Este threshold lo establecemos a 80 % del bufferSize por defecto.
Esto le advierte tempranamente a TransportTx antes de que el búfer se llene.
### Codificación de paquetes de feedback

`fb->setByteLength(rwnd)` — rwnd en paquetes, establecido en el campo length

`fb->setKind(0 or 1)` — señal de congestión, establecida en el campo kind

### Cableado de gates (compuertas)

- toNet$i (in)   ← queue.out          (ruta de salida de datos)
- toNet$o (out)  → feedbackQueue.in   (ruta de retorno de feedback)
- toApp          → sink.in            (drenaje de datos)

### Ventana minima de rwnd
Dejamos un mínimo de rwnd=1 para evitar deadlock

Esto es una solución muy simple pero tiene el riesgo de pérdida de paquetes. Esta es la famosa solución stop and wait.
```cpp
rwnd = std::max(1, (int) fb->getByteLength());
```
---
## Anexo: Uso de herramientas de Inteligencia Artificial

| Herramienta | Para qué se usó | Prompts o interacciones relevantes | Cómo se validaron las respuestas |
|---|---|---|---|
| Claude (Anthropic) | Diseño e implementación del canal de retorno y módulos de transporte | "Agreguen un canal de retorno desde nodeRx hacia nodeTx [...] reemplazar las colas internas por módulos especializados TransportTx y TransportRx" | Se verificó que el .ned compilara correctamente y que los gates inout con $i/$o funcionaran en OMNeT++ |
| Claude (Anthropic) | Comprensión de conceptos de OMNeT++ | "What are gates", "Why submodules and not internal queues", "Why put the constructor in public" | Se contrastaron las respuestas con la documentación oficial de OMNeT++ y el comportamiento observado en simulación |
| Claude (Anthropic) | Implementación del mecanismo de ventanas (rwnd, cwnd, effectiveWindow, inFlight) | "La implementación debe usar rwnd, cwnd, effectiveWindow [...] while (inFlight < min(rwnd, cwnd))" | Se revisó el código generado línea por línea y se ejecutó la simulación verificando que los vectores cwnd, rwnd e inFlight se registraran correctamente |
| Claude (Anthropic) | Separación de control de flujo y control de congestión | "Separame la lógica de congestión de la de flujo" | Se analizó que TransportRx solo informara rwnd y que la señal de congestión viniera exclusivamente de la Queue vía ECN |
| Claude (Anthropic) | Implementación de Slow Start estilo TCP Tahoe | "Remake it with a Tahoe-like threshold in which if amount of packets sent is less than threshold, slow start (exp increase), if it is more, additive increase" | Se verificó en los vectores de simulación que cwnd creciera exponencialmente hasta ssthresh y linealmente a partir de ese punto |
| Claude (Anthropic) | Implementación de ECN en la Queue intermedia | Surgió de la discusión "sin ACKs no hay forma de hacer control de congestión de la forma teórica [...] nuestro feedback viene con una opción para confirmar que un paquete se perdió?" | Se validó que Queue marcara kind=1 al superar el 80% de ocupación y que TransportRx propagara ese bit sin modificarlo |
| Claude (Anthropic) | Análisis de resultados de simulación | Se subieron los archivos Case1-_0.vec y Case1-_0.sca para interpretar el comportamiento de las variables de ventana | Se compararon los valores de cwnd, rwnd, drops y delay con el comportamiento esperado teóricamente para cada caso |
| Claude (Anthropic) | Detección y corrección de errores | "Cannot assign parameter 'datarate': NodeRx has no parameter named rxToSinkDatarate", "getTransmissionChannel(): No transmission channel found" | Se aplicaron las correcciones sugeridas y se recompiló verificando que los errores desaparecieran |
| Claude (Anthropic) | Depuración de Queue.cc: el módulo no respetaba el estado del canal de datarate, causando pérdidas silenciosas no contabilizadas | "still not seeing loss?" / "not seeing errors in case 1" | Se compararon los escalares (Dropped packets) antes y después del fix; con el código corregido nodeRx.rxBuffer reportó 770 drops y los otros queues 0, coincidiendo con el comportamiento esperado del Caso 1 |
| Claude (Anthropic) | Corrección del bug principal en sendNext(): se usaba calculateDuration() antes de send() en lugar de getTransmissionFinishTime() después, lo que hacía que el servidor programara el próximo envío sin considerar si el canal ya estaba ocupado | "Cannot send packet: Channel is currently busy with an ongoing transmission" | Se ejecutó la simulación y se verificó que el error de runtime desapareció y que los drops aparecieron en la cola correcta según cada caso |
| Claude (Anthropic) | Comprensión de la estructura del modelo: generador con cPacket y setByteLength, parámetros en .ned, configuración de casos en omnetpp.ini | "omnet++ issue / problem is i need to generate bottlenecks" | Se revisó que los parámetros del .sca coincidieran con los valores del .ini (datarates, bufferSize, generationInterval) y que la topología fuera la indicada en la consigna |
| Claude (Anthropic) | Orientación sobre dónde ver resultados de pérdida de paquetes en el IDE de OMNeT++ | "where is browse results" / "how to see if packets are lost on sink" | Se navegó al panel Browse Data → Scalars/Vectors y se corroboró visualmente la presencia de los vectores bufferSize, packetDrops y Delay |
| Claude (Anthropic) | Confección de documentación | Dado todo el codigo y la conversacion que se tuvo, necesito un informe de orientación con sugerencias para la entrega de documentación | Mediante la lectura del escrito entregado se vió que estaba muy pobremente hecho, tenía un monton de errores asi que se siguió la estructura pero muchos intentos de respuesta tuvieron que cambiarse totalmente |