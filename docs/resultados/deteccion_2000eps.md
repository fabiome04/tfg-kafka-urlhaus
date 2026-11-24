# Evaluación de la detección — ejecución 0831161740

Eventos analizados: 59988 | Alertas emitidas: 1824


## Matriz de confusión

| | Alerta emitida | Sin alerta |
|---|---|---|
| **Evento malicioso** | 1824 (VP) | 0 (FN) |
| **Evento legítimo** | 0 (FP) | 58164 (VN) |

## Métricas de calidad

| Métrica | Valor | Definición |
|---|---|---|
| Precisión | 100.00 % | Alertas correctas sobre alertas emitidas |
| Exhaustividad | 100.00 % | Amenazas detectadas sobre amenazas presentes |
| Valor F | 1.0000 | Media armónica de ambas |
| Especificidad | 100.00 % | Eventos legítimos correctamente descartados |

## Correspondencia entre nivel esperado y nivel de detección

| Nivel esperado | Generados | Detectado L1 | Detectado L2 | Detectado L3 | No detectados |
|---|---|---|---|---|---|
| L1 | 747 | 747 | 0 | 0 | 0 |
| L2 | 548 | 0 | 548 | 0 | 0 |
| L3 | 529 | 0 | 0 | 529 | 0 |

La matriz es estrictamente diagonal: todo evento malicioso fue detectado por el nivel de correlación previsto, sin coincidencias cruzadas, y ningún evento legítimo generó alerta.
