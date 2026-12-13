Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read | Warm, new keys ms (median) | Warm, new keys GETs/op | Warm, same keys ms (median) | Warm, same keys GETs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lookup:1 | paimon-parquet | 138.6 | 179.2 | 320.3 | 323.5 | 9 | 3 | 1 | 0.4 | 177.0 | 7.0 | 149.9 | 6.0 |
| lookup:1 | paimon-parquet-cached | 160.9 | 243.0 | 403.5 | 409.9 | 8 | 9 | 1 | 0.2 | 101.9 | 2.0 | 74.1 | 1.0 |
| lookup:1 | paimon-parquet-every10 | 137.6 | 181.1 | 319.4 | 321.5 | 10 | 3 | 1 | 0.4 | 178.6 | 8.0 | 150.7 | 7.0 |
| lookup:1 | paimon-parquet-every10-cached | 160.4 | 250.2 | 411.1 | 419.6 | 9 | 10 | 1 | 0.2 | 102.6 | 2.0 | 74.8 | 1.0 |
| lookup:1 | paimon-parquet-inline | 137.9 | 180.2 | 320.5 | 324.3 | 9 | 3 | 1 | 0.4 | 177.4 | 7.0 | 149.4 | 6.0 |
| lookup:1 | paimon-parquet-inline-cached | 161.6 | 245.9 | 407.5 | 412.3 | 8 | 9 | 1 | 0.2 | 101.4 | 2.0 | 74.1 | 1.0 |
| lookup:1 | paimon-vortex | 136.0 | 157.9 | 293.3 | 299.8 | 8 | 3 | 1 | 0.4 | 152.1 | 6.0 | 153.2 | 6.0 |
| lookup:1 | paimon-vortex-cached | 162.1 | 253.6 | 415.7 | 420.8 | 8 | 9 | 1 | 0.4 | 104.5 | 2.0 | 75.5 | 1.0 |
| lookup:1 | paimon-vortex-every10 | 138.8 | 158.1 | 301.5 | 304.1 | 9 | 3 | 1 | 0.4 | 157.1 | 7.0 | 155.8 | 7.0 |
| lookup:1 | paimon-vortex-every10-cached | 164.1 | 254.7 | 418.1 | 422.7 | 9 | 10 | 1 | 0.4 | 104.8 | 2.0 | 74.5 | 1.0 |
| lookup:1 | paimon-vortex-inline | 142.1 | 157.3 | 299.1 | 309.0 | 8 | 3 | 1 | 0.4 | 153.3 | 6.0 | 154.0 | 6.0 |
| lookup:1 | paimon-vortex-inline-cached | 161.2 | 255.1 | 416.3 | 420.9 | 8 | 9 | 1 | 0.4 | 103.6 | 2.0 | 74.7 | 1.0 |
| lookup:100 | paimon-parquet | 140.1 | 255.7 | 396.9 | 400.4 | 39 | 3 | 1 | 5.8 | 210.5 | 21.0 | 215.1 | 21.0 |
| lookup:100 | paimon-parquet-cached | 163.8 | 317.2 | 481.0 | 482.6 | 23 | 9 | 1 | 3.3 | 121.0 | 1.0 | 116.6 | 1.0 |
| lookup:100 | paimon-parquet-every10 | 137.8 | 254.0 | 396.0 | 396.5 | 40 | 3 | 1 | 5.9 | 209.7 | 22.0 | 206.8 | 22.0 |
| lookup:100 | paimon-parquet-every10-cached | 162.1 | 311.4 | 467.6 | 483.3 | 24 | 10 | 1 | 3.3 | 114.7 | 1.0 | 116.0 | 1.0 |
| lookup:100 | paimon-parquet-inline | 136.8 | 248.4 | 382.4 | 406.3 | 39 | 3 | 1 | 5.8 | 207.0 | 21.0 | 209.9 | 21.0 |
| lookup:100 | paimon-parquet-inline-cached | 162.8 | 310.6 | 473.8 | 497.1 | 23 | 9 | 1 | 3.3 | 115.7 | 1.0 | 118.7 | 1.0 |
| lookup:100 | paimon-vortex | 138.9 | 206.7 | 346.7 | 348.2 | 23 | 3 | 1 | 6.6 | 203.0 | 21.0 | 204.9 | 21.0 |
| lookup:100 | paimon-vortex-cached | 162.5 | 304.1 | 470.1 | 471.1 | 23 | 9 | 1 | 6.6 | 124.8 | 1.0 | 121.5 | 1.0 |
| lookup:100 | paimon-vortex-every10 | 139.7 | 209.8 | 349.3 | 354.9 | 24 | 3 | 1 | 6.6 | 208.4 | 22.0 | 205.0 | 22.0 |
| lookup:100 | paimon-vortex-every10-cached | 163.9 | 301.4 | 461.9 | 473.4 | 24 | 10 | 1 | 6.6 | 122.0 | 1.0 | 121.2 | 1.0 |
| lookup:100 | paimon-vortex-inline | 142.1 | 213.3 | 354.3 | 363.0 | 23 | 3 | 1 | 6.6 | 207.9 | 21.0 | 205.8 | 21.0 |
| lookup:100 | paimon-vortex-inline-cached | 168.7 | 310.1 | 471.3 | 480.2 | 23 | 9 | 1 | 6.6 | 124.5 | 1.0 | 123.7 | 1.0 |
| range:1000 | paimon-parquet | 141.7 | 262.4 | 403.3 | 405.2 | 39 | 3 | 1 | 5.8 | 207.9 | 21.0 | 206.3 | 21.0 |
| range:1000 | paimon-parquet-cached | 162.9 | 308.0 | 470.1 | 480.9 | 23 | 9 | 1 | 3.3 | 113.0 | 1.0 | 116.0 | 1.0 |
| range:1000 | paimon-parquet-every10 | 136.9 | 249.9 | 387.5 | 394.6 | 40 | 3 | 1 | 5.9 | 208.5 | 22.0 | 206.8 | 22.0 |
| range:1000 | paimon-parquet-every10-cached | 162.2 | 302.3 | 465.5 | 472.0 | 24 | 10 | 1 | 3.3 | 114.0 | 1.0 | 110.6 | 1.0 |
| range:1000 | paimon-parquet-inline | 140.3 | 256.3 | 396.6 | 406.5 | 39 | 3 | 1 | 5.8 | 205.6 | 21.0 | 205.3 | 21.0 |
| range:1000 | paimon-parquet-inline-cached | 165.6 | 302.8 | 467.9 | 489.6 | 23 | 9 | 1 | 3.3 | 116.9 | 1.0 | 114.7 | 1.0 |
| range:1000 | paimon-vortex | 135.9 | 201.8 | 336.2 | 342.5 | 23 | 3 | 1 | 6.6 | 199.3 | 21.0 | 198.5 | 21.0 |
| range:1000 | paimon-vortex-cached | 165.0 | 301.5 | 467.4 | 474.9 | 23 | 9 | 1 | 6.6 | 121.8 | 1.0 | 119.8 | 1.0 |
| range:1000 | paimon-vortex-every10 | 139.8 | 209.1 | 348.9 | 351.4 | 24 | 3 | 1 | 6.6 | 207.7 | 22.0 | 202.7 | 22.0 |
| range:1000 | paimon-vortex-every10-cached | 165.1 | 301.8 | 469.9 | 481.4 | 24 | 10 | 1 | 6.6 | 119.0 | 1.0 | 118.6 | 1.0 |
| range:1000 | paimon-vortex-inline | 135.3 | 206.3 | 343.0 | 347.8 | 23 | 3 | 1 | 6.6 | 202.3 | 21.0 | 199.6 | 21.0 |
| range:1000 | paimon-vortex-inline-cached | 161.6 | 298.8 | 464.4 | 480.6 | 23 | 9 | 1 | 6.6 | 120.1 | 1.0 | 119.9 | 1.0 |

