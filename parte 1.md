# Laboratorio 3 - Redes y Sistemas Distribuidos

## Grupo 14 - 2026

## Integrantes
* Ames, Santiago
* Nogues Margarit, Facundo Tomás
* Pellegrino, Máximo Alejandro
* Vega Farfan, Tomás Abel

## Respuestas del Ejercicio 7
1. ¿Qué diferencias observan entre el Caso 1 y el Caso 2?
2. ¿Cuál es la fuente limitante en cada caso?
3. ¿En qué caso se observa un problema de control de flujo y en cuál uno de control de congestión?
4. ¿Qué evidencia experimental usan para sostener esa conclusión?

> En los gráficos generados por OMNeT++ y MatPlotLib guardados en `/graficos/caso1/giX` (donde X es una cantidad de tiempo) y `/graficos/caso2` se puede observar que la entre ambos escenarios es que en el Caso 1 se genera un cuello de botella en el receptor, generando un problema que tiene que ser solucionado con control de flujo. Mientras que en el Caso 2 el cuello de botella está en la _queue_ intermedia, es decir, la red intermedia, generando un problema que tiene que ser solucionado con control de congestión.