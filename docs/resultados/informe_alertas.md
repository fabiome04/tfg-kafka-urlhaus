
# Informe de alertas

Alertas registradas: 462

## Distribución por nivel de correlación

| Nivel | Criterio | Alertas | Porcentaje |
|---|---|---|---|
| L3 | `url_exacta` | 125 | 27.1 % |
| L2 | `dominio_registrable` | 47 | 10.2 % |
| L2 | `host_exacto` | 98 | 21.2 % |
| L1 | `ip_destino` | 192 | 41.6 % |

## Distribución por severidad

| Clasificación | Alertas | Porcentaje | Severidad media |
|---|---|---|---|
| CRITICA | 138 | 29.9 % | 82.4 |
| ALTA | 142 | 30.7 % | 65.6 |
| MEDIA | 182 | 39.4 % | 49.1 |

## Equipos internos con más alertas

| Equipo | Alertas | Severidad máxima |
|---|---|---|
| `10.20.27.89` | 6 | 80 |
| `10.20.1.30` | 5 | 85 |
| `10.20.27.92` | 5 | 80 |
| `10.20.29.137` | 5 | 80 |
| `10.20.35.171` | 5 | 85 |
| `10.20.39.193` | 5 | 80 |
| `10.20.40.110` | 5 | 80 |
| `10.20.1.191` | 4 | 65 |
| `10.20.13.131` | 4 | 80 |
| `10.20.16.250` | 4 | 80 |

## Indicadores más contactados

| Indicador | Tipo | Alertas | URLs activas |
|---|---|---|---|
| `da607p7qeops0oicos80ei7a7rw16fu77.oast.pro` | Dominio | 8 | 0 |
| `540239621396215402.raymelo.vu` | Dominio | 3 | 0 |
| `jam.cleverpondky.com` | Dominio | 3 | 0 |
| `mt-link.qdhuzf.cc` | Dominio | 3 | 0 |
| `105.184.18.189` | IP | 2 | 0 |
| `106.54.223.106` | IP | 2 | 1 |
| `110.36.25.58` | IP | 2 | 0 |
| `113.221.37.245` | IP | 2 | 0 |
| `123.5.186.218` | IP | 2 | 0 |
| `125.41.1.44` | IP | 2 | 0 |

## Latencias registradas (µs)

| Métrica | Mínimo | Media | Máximo |
|---|---|---|---|
| Correlación | 7 | 231.6 | 6537 |
| Transporte | 13744 | 629879.0 | 2182533 |
| Extremo a extremo | 13758 | 630111.1 | 2182553 |

## Contraste con el ground truth

- Alertas sobre eventos declarados maliciosos: 462
- Alertas sobre eventos declarados legítimos (falsos positivos): 0
- Precisión: 100.00 %
