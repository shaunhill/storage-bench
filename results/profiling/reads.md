| Row (when measured) | before ms, median (range) | after ms, median (range) | before requests | after requests |
| --- | --- | --- | --- | --- |
| paimon-parquet lookup:1 · open + read, cold | 289 (282–292) | 241 (239–246) | G9 H3 L1 | G8 H2 L1 |
| paimon-parquet lookup:1 · open only, cold | 117 (114–119) | 116 (115–117) | G9 H3 L1 | G8 H2 L1 |
| paimon-parquet lookup:1 · read again, same keys, warm | 142 (141–143) | 98 (97–100) | G30 H5 | G25 |
| paimon-parquet lookup:100 · open + read, cold | 354 (339–367) | 316 (304–331) | G39 H3 L1 | G38 H2 L1 |
| paimon-parquet lookup:100 · open only, cold | 116 (115–117) | 117 (116–121) | G39 H3 L1 | G38 H2 L1 |
| paimon-orc lookup:100 · open + read, cold | 662 (636–668) | 599 (598–612) | G151 H3 L1 | G150 H2 L1 |
| paimon-orc lookup:100 · open only, cold | 116 (115–120) | 116 (114–119) | G151 H3 L1 | G150 H2 L1 |
| parquet-segments lookup:100 · open + read, cold | 510 (508–526) | 519 (501–527) | G3 L2 | G3 L2 |
| parquet-segments lookup:100 · open only, cold | 47 (46–48) | 46 (45–48) | G3 L2 | G3 L2 |
| parquet-segments lookup:100 · read again, same keys, warm | 444 (437–447) | 82 (78–83) | G10 L5 | G5 L5 |
| slatedb lookup:1 · open + read, cold | 727 (702–730) | 393 (365–410) | G33 H17 P5 L3 | G11 H34 P1 L1 |
| slatedb lookup:1 · open only, cold | 632 (607–635) | 302 (272–304) | G33 H17 P5 L3 | G11 H34 P1 L1 |
| slatedb lookup:1 · read again, same keys, warm | 0 (0–0) | 0 (0–0) | G2 |  |
| slatedb range:1000 · open + read, cold | 1656 (1632–1671) | 385 (385–392) | G106 H23 P5 L5 | G10 H32 P1 L1 |
| slatedb range:1000 · open only, cold | 650 (631–662) | 323 (321–326) | G106 H23 P5 L5 | G10 H32 P1 L1 |
| slatedb scan · open + read, cold | 189462 (185823–192825) | 705 (675–765) | G7558 H29 P8 L7 | G36 H58 P1 L1 |
| slatedb scan · open only, cold | 657 (649–686) | 337 (323–354) | G7558 H29 P8 L7 | G36 H58 P1 L1 |
