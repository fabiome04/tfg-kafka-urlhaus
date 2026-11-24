
# Informe de alertas — ejecución 0831161635

Alertas registradas: 462

## Distribución por nivel de correlación

| Nivel | Criterio | Alertas | Porcentaje |
|---|---|---|---|
| L3 | `url_exacta` | 123 | 26.6 % |
| L2 | `dominio_registrable` | 47 | 10.2 % |
| L2 | `host_exacto` | 98 | 21.2 % |
| L1 | `ip_destino` | 194 | 42.0 % |

## Distribución por severidad

| Clasificación | Alertas | Porcentaje | Severidad media |
|---|---|---|---|
| CRITICA | 36 | 7.8 % | 88.8 |
| ALTA | 138 | 29.9 % | 65.8 |
| MEDIA | 123 | 26.6 % | 49.8 |
| BAJA | 165 | 35.7 % | 34.0 |

## Equipos internos con más alertas

| Equipo | Alertas | Severidad máxima |
|---|---|---|
| `10.20.35.171` | 6 | 65 |
| `10.20.27.89` | 6 | 100 |
| `10.20.1.30` | 6 | 85 |
| `10.20.40.110` | 5 | 70 |
| `10.20.39.193` | 5 | 100 |
| `10.20.29.137` | 5 | 65 |
| `10.20.27.92` | 5 | 65 |
| `10.20.9.97` | 4 | 65 |
| `10.20.4.4` | 4 | 65 |
| `10.20.35.52` | 4 | 85 |

## Indicadores más contactados

| Indicador | Tipo | Alertas | URLs activas |
|---|---|---|---|
| `pub-5188043a98ed4134bdbf1227691455ca.r2.dev` | Dominio | 6 | 0 |
| `da607p7qeops0oicos80ei7a7rw16fu77.oast.pro` | Dominio | 4 | 0 |
| `firebasestorage.googleapis.com` | Dominio | 3 | 1 |
| `wer-ldr.duckdns.org` | Dominio | 2 | 16 |
| `verification-process.com` | Dominio | 2 | 0 |
| `students16.screenconnect.com` | Dominio | 2 | 0 |
| `ssc.nexajs.com` | Dominio | 2 | 0 |
| `solar-sanat.net` | Dominio | 2 | 0 |
| `plutotvshow.biz` | Dominio | 2 | 1 |
| `pawsockenjoyer.site` | Dominio | 2 | 0 |

## Latencias registradas (µs)

| Métrica | Mínimo | Media | Máximo |
|---|---|---|---|
| Correlación | 5 | 247.1 | 8600 |
| Transporte | 16809 | 374988.6 | 1211881 |
| Extremo a extremo | 16823 | 375236.2 | 1212477 |

## Contraste con el ground truth

- Alertas sobre eventos declarados maliciosos: 462
- Alertas sobre eventos declarados legítimos (falsos positivos): 0
- Precisión: 100.00 %
