# Evaluación de la detección — ejecución 0831162002

Eventos analizados: 239951 | Alertas emitidas: 7213


## Matriz de confusión

| | Alerta emitida | Sin alerta |
|---|---|---|
| **Evento malicioso** | 7213 (VP) | 0 (FN) |
| **Evento legítimo** | 0 (FP) | 232738 (VN) |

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
| L1 | 2953 | 2953 | 0 | 0 | 0 |
| L2 | 2113 | 0 | 2113 | 0 | 0 |
| L3 | 2147 | 0 | 0 | 2147 | 0 |

La matriz es estrictamente diagonal: todo evento malicioso fue detectado por el nivel de correlación previsto, sin coincidencias cruzadas, y ningún evento legítimo generó alerta.
