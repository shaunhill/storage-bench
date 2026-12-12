Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read | Warm ms (median) | Warm GETs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| scan | arrow-files | 28.1 | 148.8 | 176.9 | 185.2 | 17 | 0 | 2 | 27.2 | 148.6 | 17.0 |
| scan | paimon | 123.4 | 285.6 | 408.0 | 426.4 | 39 | 4 | 1 | 5.8 | 226.0 | 21.0 |
| scan | paimon-cached | 148.0 | 303.6 | 452.9 | 462.7 | 23 | 9 | 1 | 3.3 | 110.6 | 1.0 |

