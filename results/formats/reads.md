Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.30GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read | Warm ms (median) | Warm GETs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| lookup:1 | arrow-files | 23.9 | 98.1 | 121.9 | 124.8 | 2 | 0 | 2 | 1.7 | 96.7 | 2.0 |
| lookup:1 | arrow-state | 47.8 | 56.1 | 103.6 | 104.6 | 2 | 0 | 1 | 1.7 | 54.0 | 1.0 |
| lookup:1 | paimon-avro | 118.1 | 198.8 | 316.2 | 318.8 | 8 | 4 | 1 | 0.2 | 191.8 | 6.0 |
| lookup:1 | paimon-avro-cached | 141.2 | 266.2 | 407.1 | 407.8 | 8 | 9 | 1 | 0.2 | 119.6 | 2.0 |
| lookup:1 | paimon-orc | 115.3 | 373.8 | 492.4 | 496.5 | 16 | 4 | 1 | 1.4 | 372.4 | 14.0 |
| lookup:1 | paimon-orc-cached | 143.7 | 289.0 | 431.8 | 436.4 | 9 | 9 | 1 | 1.5 | 144.7 | 3.0 |
| lookup:1 | paimon-parquet | 118.6 | 196.7 | 314.9 | 325.4 | 9 | 4 | 1 | 0.4 | 198.9 | 7.0 |
| lookup:1 | paimon-parquet-cached | 139.6 | 240.5 | 380.1 | 388.0 | 8 | 9 | 1 | 0.2 | 98.7 | 2.0 |
| lookup:1 | paimon-vortex | 118.3 | 175.8 | 295.6 | 299.6 | 8 | 4 | 1 | 0.4 | 173.9 | 6.0 |
| lookup:1 | paimon-vortex-cached | 142.5 | 246.6 | 389.0 | 392.8 | 8 | 9 | 1 | 0.4 | 102.5 | 2.0 |
| lookup:1 | parquet-segments | 47.3 | 455.2 | 502.1 | 507.8 | 3 | 0 | 2 | 24.8 | 438.3 | 2.0 |
| lookup:1 | slatedb | 593.1 | 90.5 | 683.6 | 723.9 | 32 | 9 | 4 | 0.5 | 28.7 | 2.8 |
| lookup:100 | arrow-files | 24.4 | 139.5 | 163.9 | 171.8 | 17 | 0 | 2 | 27.2 | 139.9 | 17.0 |
| lookup:100 | arrow-state | 47.4 | 436.7 | 484.0 | 487.7 | 2 | 0 | 1 | 27.2 | 24.3 | 0.0 |
| lookup:100 | paimon-avro | 121.3 | 502.6 | 624.0 | 642.1 | 23 | 4 | 1 | 3.9 | 483.8 | 21.0 |
| lookup:100 | paimon-avro-cached | 140.2 | 557.4 | 697.7 | 789.8 | 23 | 9 | 1 | 3.9 | 338.2 | 1.0 |
| lookup:100 | paimon-orc | 117.9 | 553.0 | 670.9 | 716.6 | 151 | 4 | 1 | 22.9 | 556.7 | 149.0 |
| lookup:100 | paimon-orc-cached | 143.7 | 354.2 | 496.3 | 499.0 | 39 | 9 | 1 | 23.0 | 100.4 | 1.0 |
| lookup:100 | paimon-parquet | 118.6 | 259.1 | 378.6 | 386.8 | 39 | 4 | 1 | 5.8 | 221.2 | 21.0 |
| lookup:100 | paimon-parquet-cached | 138.5 | 288.7 | 427.7 | 431.4 | 23 | 9 | 1 | 3.3 | 106.1 | 1.0 |
| lookup:100 | paimon-vortex | 117.8 | 211.7 | 329.3 | 339.6 | 23 | 4 | 1 | 6.6 | 213.9 | 21.0 |
| lookup:100 | paimon-vortex-cached | 138.4 | 275.8 | 414.8 | 436.0 | 23 | 9 | 1 | 6.6 | 101.5 | 1.0 |
| lookup:100 | parquet-segments | 47.4 | 470.3 | 518.8 | 533.3 | 3 | 0 | 2 | 24.8 | 441.2 | 2.0 |
| lookup:100 | slatedb | 654.9 | 713.5 | 1385.2 | 1539.4 | 151 | 16 | 7 | 0.9 | 532.4 | 100.0 |
| lookup:1000 | arrow-files | 24.8 | 146.2 | 170.8 | 173.1 | 17 | 0 | 2 | 27.2 | 142.8 | 17.0 |
| lookup:1000 | arrow-state | 46.5 | 433.7 | 480.5 | 481.8 | 2 | 0 | 1 | 27.2 | 21.6 | 0.0 |
| lookup:1000 | paimon-avro | 119.8 | 523.8 | 643.6 | 671.9 | 23 | 4 | 1 | 3.9 | 515.3 | 21.0 |
| lookup:1000 | paimon-avro-cached | 143.4 | 629.1 | 772.5 | 792.3 | 23 | 9 | 1 | 3.9 | 381.3 | 1.0 |
| lookup:1000 | paimon-orc | 117.0 | 536.9 | 654.8 | 686.8 | 151 | 4 | 1 | 22.9 | 498.2 | 149.0 |
| lookup:1000 | paimon-orc-cached | 143.0 | 358.4 | 501.4 | 509.1 | 39 | 9 | 1 | 23.0 | 99.7 | 1.0 |
| lookup:1000 | paimon-parquet | 118.7 | 261.1 | 378.9 | 389.9 | 39 | 4 | 1 | 5.8 | 224.3 | 21.0 |
| lookup:1000 | paimon-parquet-cached | 142.1 | 286.2 | 429.1 | 444.8 | 23 | 9 | 1 | 3.3 | 104.3 | 1.0 |
| lookup:1000 | paimon-vortex | 118.5 | 213.0 | 331.5 | 340.5 | 23 | 4 | 1 | 6.6 | 212.5 | 21.0 |
| lookup:1000 | paimon-vortex-cached | 137.7 | 276.3 | 414.0 | 431.2 | 23 | 9 | 1 | 6.6 | 105.6 | 1.0 |
| lookup:1000 | parquet-segments | 47.6 | 461.3 | 508.7 | 524.3 | 3 | 0 | 2 | 24.8 | 447.2 | 2.0 |
| lookup:1000 | slatedb | 661.7 | 5002.4 | 5657.0 | 6037.4 | 1015 | 22 | 7 | 4.3 | 2954.3 | 639.0 |
| range:1000 | arrow-files | 24.7 | 146.0 | 170.4 | 209.9 | 17 | 0 | 2 | 27.2 | 142.7 | 17.0 |
| range:1000 | arrow-state | 46.5 | 430.6 | 476.6 | 492.0 | 2 | 0 | 1 | 27.2 | 20.2 | 0.0 |
| range:1000 | paimon-avro | 119.1 | 528.1 | 646.1 | 668.4 | 23 | 4 | 1 | 3.9 | 503.4 | 21.0 |
| range:1000 | paimon-avro-cached | 142.6 | 577.9 | 719.3 | 792.2 | 23 | 9 | 1 | 3.9 | 371.5 | 1.0 |
| range:1000 | paimon-orc | 120.2 | 555.4 | 676.8 | 696.7 | 151 | 4 | 1 | 22.9 | 568.4 | 149.0 |
| range:1000 | paimon-orc-cached | 143.3 | 345.9 | 489.2 | 498.0 | 39 | 9 | 1 | 23.0 | 94.2 | 1.0 |
| range:1000 | paimon-parquet | 116.7 | 242.9 | 359.7 | 363.7 | 39 | 4 | 1 | 5.8 | 206.0 | 21.0 |
| range:1000 | paimon-parquet-cached | 138.0 | 277.6 | 417.8 | 423.0 | 23 | 9 | 1 | 3.3 | 100.5 | 1.0 |
| range:1000 | paimon-vortex | 119.6 | 215.6 | 334.9 | 341.9 | 23 | 4 | 1 | 6.6 | 216.4 | 21.0 |
| range:1000 | paimon-vortex-cached | 144.2 | 286.8 | 430.2 | 444.0 | 23 | 9 | 1 | 6.6 | 112.0 | 1.0 |
| range:1000 | parquet-segments | 48.2 | 457.5 | 505.7 | 517.1 | 3 | 0 | 2 | 24.8 | 446.1 | 2.0 |
| range:1000 | slatedb | 715.8 | 1045.9 | 1761.7 | 1783.0 | 83 | 27 | 7 | 0.4 | 1005.9 | 38.6 |

