# Evaluación de la detección — ejecución 0826141301

Eventos analizados: 14998 | Alertas emitidas: 462


## Matriz de confusión

| | Alerta emitida | Sin alerta |
|---|---|---|
| **Evento malicioso** | 462 (VP) | 0 (FN) |
| **Evento legítimo** | 0 (FP) | 14536 (VN) |

## Métricas de calidad

| Métrica | Valor | Definición |
|---|---|---|
| Precisión | 100.00 % | Alertas correctas sobre alertas emitidas |
| Exhaustividad | 100.00 % | Amenazas detectadas sobre amenazas presentes |
| Valor F | 1.0000 | Media armónica de ambas |
| Especificidad | 100.00 % | Eventos legítimos correctamente descartados |

## Correspondencia entre nivel esperado y nivel de detección

| Nivel esperado | Generados | Detectado L1 | Detectado L2 | Detectado L3 | No detectados |
|----------------|-----------|--------------|--------------|--------------|---------------|
| L1             | 192       | 192          | 0            |  0           | 0             |
| L2             | 145       | 0            | 145          |  0           | 0             |
| L3             | 125       | 0            | 0            |  125         | 0             |

La matriz es estrictamente diagonal: todo evento malicioso fue detectado por el nivel de correlación previsto, sin coincidencias cruzadas, y ningún evento legítimo generó alerta.
