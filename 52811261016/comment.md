## Benchmark report

**Of 133 benchmarks, 4 do more work (up to +16.8%)**

`ddf0165` (base) vs `cc14cb0` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `SchemaParse` | 516977 → 560301 **+8.4%** | 40892 → 40899 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5173 → 5883 **+13.7%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1604 → 1711 **+6.7%** | 1 → 1 | 0 → 0 |
| `SuperheroReadNext` | 14855 → 17343 **+16.8%** | 1663 → 1663 | 28 → 28 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2872 → 2872 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6689 → 6692 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48520 → 48468 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2672 → 2644 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4334 → 4321 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26097 → 26127 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2715 → 2691 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4713 → 4680 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28725 → 28605 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2960 → 2989 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5395 → 5365 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34974 → 34887 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3178 → 3146 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8411 → 8455 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70563 → 70613 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3460 → 3477 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12039 → 11985 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 111133 → 110713 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2962 → 2941 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5438 → 5389 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34453 → 34312 | 817 → 817 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3312 → 3366 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8590 → 8557 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72749 → 73006 | 839 → 839 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4298 → 4329 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20514 → 20548 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195838 → 195401 | 877 → 877 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4588 → 4675 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19945 → 19908 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180597 → 181369 | 9290 → 9290 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1649 → 1651 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3281 → 3280 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21883 → 21890 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1729 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3916 → 3925 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28428 → 28416 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2041 → 2042 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7054 → 7050 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59670 → 59645 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1648 → 1644 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3271 → 3260 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21861 → 21913 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1728 → 1718 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3931 → 3948 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28413 → 28438 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2484 → 2481 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11269 → 11298 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101315 → 101295 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47935 → 48009 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67170 → 67181 | 4437 → 4437 | 8 → 8 |
| `DecodeReadBufSize/128` | 76628 → 76609 | 4185 → 4185 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66640 → 67211 | 7479 → 7479 | 7 → 7 |
| `DecodeReadBufSize/512` | 68467 → 68608 | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64019 → 64093 | 2638 → 2638 | 2 → 2 |
| `DecodeSlabSize/128` | 68579 → 68346 | 3211 → 3211 | 25 → 25 |
| `DecodeSlabSize/4096` | 63707 → 63660 | 2634 → 2634 | 0 → 0 |
| `DecodeSlabSize/512` | 64540 → 64551 | 2703 → 2703 | 5 → 5 |
| `EmbeddedPtrDecode` | 1331 → 1341 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1225 → 1220 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1335 → 1330 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1215 → 1218 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49082 → 49067 | 14 → 14 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49138 → 49055 | 12 → 12 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49061 → 49152 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49110 → 49105 | 8 → 8 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4874 → 4955 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36691 → 36919 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 359062 → 360826 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1101 → 1094 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5319 → 5307 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1104 → 1099 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1191 → 1194 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5051 → 5048 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83206687 → 83136907 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2603871 → 2608470 | 802853 → 802853 | 2 → 2 |
| `LargeBlockDecode/map` | 85758184 → 85649311 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27908709 → 27860013 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 41074 → 40975 | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 790846 → 790861 | 55933 → 55933 | 830 → 830 |
| `MapDecode/n=50` | 177613 → 178084 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 120863 → 120588 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2265493 → 2279058 | 153072 → 153072 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 550492 → 551794 | 34947 → 34947 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9126 → 9161 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69157 → 69552 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 753915 → 753526 | 14362 → 14362 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18996 → 18836 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 168937 → 169062 | 5000 → 5000 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2091511 → 2070753 | 99116 → 99116 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11766 → 11856 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95927 → 95271 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 955981 → 948769 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2778 → 2758 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2723 → 2710 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 964 → 964 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1099 → 1097 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1674 → 1676 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241706 → 241696 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2609452 → 2721205 | 738880 → 738870 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75270 → 74827 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1859 → 1863 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 516977 → 560301 **+8.4%** | 40892 → 40899 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5173 → 5883 **+13.7%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1604 → 1711 **+6.7%** | 1 → 1 | 0 → 0 |
| `SuperheroDecode` | 3867 → 3863 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3199 → 3199 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39720 → 39888 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 29914 → 29989 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14855 → 17343 **+16.8%** | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2806 → 2792 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 569 → 567 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 430 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79307 → 79618 | 8252 → 8246 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 81362 → 80494 | 8236 → 8248 | 201 → 201 |
| `UnionGenericDecode` | 16144 → 16199 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10062 → 10041 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2638 → 2690 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2577 → 2604 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12925 → 12952 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3775 → 3790 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12225 → 12297 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1501761 → 1503578 | 9525 → 9525 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 67244 → 66636 | 36637 → 36637 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 105410 → 105014 | 24510 → 24510 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13453 → 13383 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53441 → 53067 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 857141 → 853793 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53356 → 53800 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53031 → 53328 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1096 → 1095 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 857 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1283 → 1292 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1026 → 1025 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
