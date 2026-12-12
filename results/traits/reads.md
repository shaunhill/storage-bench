Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read | Warm ms (median) | Warm GETs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lookup:1 | arrow-files | 29.3 | 106.0 | 135.6 | 136.6 | 2 | 0 | 2 | 1.7 | 106.4 | 2.0 |
| lookup:1 | paimon | 126.8 | 209.6 | 336.4 | 338.3 | 9 | 4 | 1 | 0.4 | 204.8 | 7.0 |
| lookup:1 | paimon-cached | 152.0 | 261.0 | 414.1 | 428.6 | 8 | 9 | 1 | 0.2 | 105.0 | 2.0 |
| lookup:1 | slatedb | 667.6 | 109.2 | 776.8 | 799.4 | 33 | 9 | 4 | 0.5 | 31.0 | 2.6 |
| lookup:100 | arrow-files | 29.9 | 169.8 | 200.2 | 203.0 | 17 | 0 | 2 | 27.2 | 168.5 | 17.0 |
| lookup:100 | paimon | 129.6 | 288.7 | 418.6 | 429.2 | 39 | 4 | 1 | 5.8 | 238.7 | 21.0 |
| lookup:100 | paimon-cached | 152.6 | 326.6 | 480.5 | 488.4 | 23 | 9 | 1 | 3.3 | 126.8 | 1.0 |
| lookup:100 | slatedb | 725.6 | 836.7 | 1547.3 | 1725.6 | 150 | 16 | 7 | 0.9 | 690.4 | 100.4 |
| lookup:1000 | arrow-files | 28.7 | 168.6 | 196.1 | 206.8 | 17 | 0 | 2 | 27.2 | 164.7 | 17.0 |
| lookup:1000 | paimon | 125.6 | 289.6 | 416.3 | 437.5 | 39 | 4 | 1 | 5.8 | 241.7 | 21.0 |
| lookup:1000 | paimon-cached | 152.1 | 328.9 | 478.2 | 486.5 | 23 | 9 | 1 | 3.3 | 131.9 | 1.0 |
| lookup:1000 | slatedb | 746.6 | 6057.6 | 6804.2 | 7137.3 | 1017 | 22 | 7 | 4.3 | 3758.4 | 640.6 |
| range:1000 | arrow-files | 29.1 | 164.7 | 193.8 | 201.4 | 17 | 0 | 2 | 27.2 | 158.6 | 17.0 |
| range:1000 | paimon | 125.7 | 289.2 | 413.1 | 433.8 | 39 | 4 | 1 | 5.8 | 235.7 | 21.0 |
| range:1000 | paimon-cached | 152.6 | 316.5 | 465.8 | 474.1 | 23 | 9 | 1 | 3.3 | 121.7 | 1.0 |
| range:1000 | slatedb | 775.7 | 1139.0 | 1922.7 | 1988.9 | 83 | 27 | 7 | 0.4 | 1105.9 | 38.6 |

