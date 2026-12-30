## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `d8028bb` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2870 → 2860 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6745 → 6719 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48605 → 48521 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2659 → 2672 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4336 → 4344 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26078 → 26104 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2701 → 2704 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4682 → 4679 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28687 → 28739 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2971 → 2972 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5377 → 5374 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34880 → 34870 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3150 → 3154 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8422 → 8423 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70601 → 70635 | 817 → 817 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3468 → 3436 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12011 → 11995 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110726 → 110757 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2927 → 2937 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5374 → 5389 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34228 → 34295 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3299 → 3319 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8585 → 8574 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72993 → 72841 | 827 → 827 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4320 → 4333 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20571 → 20493 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195319 → 195260 | 863 → 863 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4673 → 4627 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 20080 → 19983 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180792 → 181533 | 9237 → 9237 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1649 → 1647 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3257 → 3260 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21951 → 21973 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1723 → 1717 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3915 → 3919 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28361 → 28427 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2045 → 2043 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7055 → 7063 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59432 → 59606 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1652 → 1653 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3265 → 3262 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21870 → 21858 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1722 → 1719 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3924 → 3924 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28373 → 28449 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2481 → 2482 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11298 → 11268 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101064 → 101262 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48387 → 47626 | 3860 → 3860 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67206 → 67032 | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76463 → 76588 | 4180 → 4180 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66988 → 66851 | 7474 → 7474 | 7 → 7 |
| `DecodeReadBufSize/512` | 68707 → 68682 | 4022 → 4022 | 11 → 11 |
| `DecodeSlabSize/1024` | 64047 → 64099 | 2634 → 2634 | 2 → 2 |
| `DecodeSlabSize/128` | 68511 → 68584 | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63930 → 63830 | 2628 → 2628 | 0 → 0 |
| `DecodeSlabSize/512` | 64658 → 64742 | 2707 → 2707 | 5 → 5 |
| `EmbeddedPtrDecode` | 1339 → 1338 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1218 → 1220 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1329 → 1325 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1219 → 1218 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49070 → 49078 | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49108 → 49070 | 9 → 9 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49134 → 49119 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49074 → 49030 | 14 → 14 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4901 → 4875 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36878 → 36762 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356391 → 357719 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1105 → 1104 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5309 → 5317 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1094 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1191 → 1191 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5090 → 5092 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83155233 → 83218044 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2594526 → 2582738 | 802850 → 802850 | 2 → 2 |
| `LargeBlockDecode/map` | 85674240 → 85717259 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27868096 → 27930066 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40928 → 40811 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 792635 → 790150 | 55933 → 55933 | 830 → 830 |
| `MapDecode/n=50` | 177520 → 177299 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 121514 → 119774 | 7919 → 7919 | 176 → 176 |
| `MapGenericDecode/n=200` | 2271811 → 2268955 | 153056 → 153056 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 558191 → 554866 | 34952 → 34952 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9187 → 9207 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69109 → 69518 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754322 → 757137 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19084 → 18992 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 171179 → 168224 | 4997 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2081562 → 2071105 | 99124 → 99124 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11828 → 11783 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95063 → 95083 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 946782 → 945590 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2749 → 2745 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2703 → 2715 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 963 → 968 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1101 → 1101 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1671 → 1670 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241134 → 240679 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2494401 → 2448956 | 738877 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 74967 → 75062 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1858 → 1860 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 516044 → 520302 | 40893 → 40899 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5175 → 5174 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1603 → 1609 | 1 → 1 | 0 → 0 |
| `SuperheroDecode` | 3862 → 3865 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3196 → 3202 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39634 → 39631 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29907 → 29615 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14924 → 14839 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2814 → 2802 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 568 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 430 → 429 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79725 → 80089 | 8250 → 8254 | 202 → 201 |
| `UnionConverterEncoderBuild/32` | 80482 → 81605 | 8245 → 8249 | 201 → 201 |
| `UnionGenericDecode` | 16097 → 16057 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 9967 → 10163 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2638 → 2610 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2536 → 2544 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12780 → 12801 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3773 → 3775 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12325 → 12387 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1511398 → 1508313 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 65058 → 65505 | 35152 → 35152 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104271 → 104618 | 23239 → 23239 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13437 → 13386 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53135 → 53263 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 849697 → 854361 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53608 → 53339 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53150 → 53297 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1095 → 1091 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 856 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1292 → 1282 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1024 → 1020 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
