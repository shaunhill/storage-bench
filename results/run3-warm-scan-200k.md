| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read | Warm ms (median) | Warm GETs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| scan | arrow-files | 22.9 | 85.2 | 107.8 | 107.8 | 17 | 0 | 0 | 25.6 | 79.0 | 16.0 |
| scan | paimon | 70.3 | 983.1 | 1053.3 | 1053.3 | 38 | 3 | 1 | 5.8 | 565.5 | 21.0 |

