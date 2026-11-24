
# Informe de alertas

Alertas registradas: 13118

## Distribución por nivel de correlación

| Nivel | Criterio | Alertas | Porcentaje |
|---|---|---|---|
| L3 | `url_exacta` | 3853 | 29.4 % |
| L2 | `dominio_registrable` | 1200 | 9.1 % |
| L2 | `host_exacto` | 2693 | 20.5 % |
| L1 | `ip_destino` | 5372 | 41.0 % |

## Distribución por severidad

| Clasificación | Alertas | Porcentaje | Severidad media |
|---|---|---|---|
| CRITICA | 1001 | 7.6 % | 91.0 |
| ALTA | 3859 | 29.4 % | 65.6 |
| MEDIA | 3438 | 26.2 % | 49.7 |
| BAJA | 4820 | 36.7 % | 33.9 |

## Equipos internos con más alertas

| Equipo | Alertas | Severidad máxima |
|---|---|---|
| `10.20.16.250` | 113 | 85 |
| `10.20.8.69` | 81 | 85 |
| `10.20.24.69` | 77 | 100 |
| `10.20.1.30` | 75 | 100 |
| `10.20.26.50` | 74 | 100 |
| `10.20.14.131` | 73 | 100 |
| `10.20.19.104` | 73 | 100 |
| `10.20.2.80` | 72 | 70 |
| `10.20.20.63` | 72 | 100 |
| `10.20.36.65` | 72 | 100 |

## Indicadores más contactados

| Indicador | Tipo | Alertas | URLs activas |
|---|---|---|---|
| `da607p7qeops0oicos80ei7a7rw16fu77.oast.pro` | Dominio | 112 | 0 |
| `pub-5188043a98ed4134bdbf1227691455ca.r2.dev` | Dominio | 93 | 0 |
| `wer-ldr.duckdns.org` | Dominio | 34 | 16 |
| `long-wildflower-b4f5.gustavosoftware.workers.dev` | Dominio | 29 | 1 |
| `plutotvshow.biz` | Dominio | 25 | 1 |
| `ahad-cn.com` | Dominio | 23 | 0 |
| `raw.githubusercontent.com` | Dominio | 23 | 31 |
| `ssc.nexajs.com` | Dominio | 22 | 0 |
| `tmpfiles.org` | Dominio | 22 | 0 |
| `aethersyncmatrix5.lol` | Dominio | 21 | 0 |

## Latencias registradas (µs)

| Métrica | Mínimo | Media | Máximo |
|---|---|---|---|
| Correlación | 4 | 200.4 | 18666 |
| Transporte | 14528 | 2041180.5 | 6112803 |
| Extremo a extremo | 14941 | 2041381.4 | 6112979 |

## Contraste con el ground truth

- Alertas sobre eventos declarados maliciosos: 13118
- Alertas sobre eventos declarados legítimos (falsos positivos): 0
- Precisión: 100.00 %
