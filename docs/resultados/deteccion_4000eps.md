# Evaluación de la detección — ejecución 0831161848

Eventos analizados: 119989 | Alertas emitidas: 3619


## Matriz de confusión

| | Alerta emitida | Sin alerta |
|---|---|---|
| **Evento malicioso** | 3619 (VP) | 0 (FN) |
| **Evento legítimo** | 0 (FP) | 116370 (VN) |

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
| L1 | 1478 | 1478 | 0 | 0 | 0 |
| L2 | 1087 | 0 | 1087 | 0 | 0 |
| L3 | 1054 | 0 | 0 | 1054 | 0 |

La matriz es estrictamente diagonal: todo evento malicioso fue detectado por el nivel de correlación previsto, sin coincidencias cruzadas, y ningún evento legítimo generó alerta.
