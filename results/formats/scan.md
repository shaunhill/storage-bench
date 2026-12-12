Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.30GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read | Warm ms (median) | Warm GETs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| scan | arrow-files | 24.8 | 139.8 | 164.3 | 169.2 | 17 | 0 | 2 | 27.2 | 139.7 | 17.0 |
| scan | arrow-state | 48.1 | 444.0 | 492.1 | 493.4 | 2 | 0 | 1 | 27.2 | 25.1 | 0.0 |
| scan | paimon-avro | 120.9 | 514.3 | 635.2 | 649.9 | 23 | 4 | 1 | 3.9 | 507.5 | 21.0 |
| scan | paimon-avro-cached | 143.6 | 549.6 | 692.5 | 753.7 | 23 | 9 | 1 | 3.9 | 359.0 | 1.0 |
| scan | paimon-orc | 118.2 | 559.7 | 677.4 | 685.9 | 151 | 4 | 1 | 22.9 | 543.7 | 149.0 |
| scan | paimon-orc-cached | 143.4 | 345.5 | 490.2 | 498.2 | 39 | 9 | 1 | 23.0 | 93.2 | 1.0 |
| scan | paimon-parquet | 120.4 | 256.9 | 376.3 | 394.3 | 39 | 4 | 1 | 5.8 | 216.4 | 21.0 |
| scan | paimon-parquet-cached | 144.5 | 298.0 | 442.9 | 451.6 | 23 | 9 | 1 | 3.3 | 112.7 | 1.0 |
| scan | paimon-vortex | 118.4 | 210.5 | 328.9 | 335.6 | 23 | 4 | 1 | 6.6 | 212.0 | 21.0 |
| scan | paimon-vortex-cached | 143.5 | 288.7 | 431.6 | 435.1 | 23 | 9 | 1 | 6.6 | 109.5 | 1.0 |
| scan | parquet-segments | 47.7 | 455.9 | 504.6 | 517.5 | 3 | 0 | 2 | 24.8 | 440.6 | 2.0 |

