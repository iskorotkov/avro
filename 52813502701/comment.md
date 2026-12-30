## Benchmark report

**Of 133 benchmarks, 5 do more work (up to +16.2%)**

`ddf0165` (base) vs `cc14cb0` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `RecursiveReadNext` | 2498032 → 2699515 **+8.1%** | 738864 → 738864 | 4398 → 4398 |
| `SchemaParse` | 516667 → 557015 **+7.8%** | 40898 → 40889 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5174 → 5883 **+13.7%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1609 → 1713 **+6.5%** | 2 → 2 | 0 → 0 |
| `SuperheroReadNext` | 14914 → 17330 **+16.2%** | 1663 → 1663 | 28 → 28 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2885 → 2883 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6663 → 6682 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48437 → 48614 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2667 → 2654 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4348 → 4367 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26076 → 26086 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2709 → 2688 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4725 → 4683 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28742 → 28778 | 826 → 826 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2966 → 2992 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5377 → 5392 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 35011 → 34850 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3139 → 3142 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8400 → 8419 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70492 → 70534 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3446 → 3460 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11957 → 11976 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110856 → 110746 | 824 → 824 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2940 → 2928 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5404 → 5379 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34422 → 34189 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3320 → 3313 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8599 → 8562 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72840 → 72896 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4331 → 4303 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20496 → 20546 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195539 → 195760 | 878 → 878 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4682 → 4696 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 20018 → 20009 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180880 → 181708 | 9260 → 9260 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1648 → 1647 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3264 → 3261 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21840 → 21952 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1726 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3915 → 3944 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28475 → 28426 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2045 → 2045 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7016 → 7046 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59224 → 59553 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1640 → 1651 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3265 → 3276 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21931 → 21899 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1728 → 1718 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3919 → 3929 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28452 → 28402 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2481 → 2481 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11278 → 11299 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101366 → 101222 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47882 → 47968 | 3860 → 3860 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67218 → 66877 | 4435 → 4435 | 8 → 8 |
| `DecodeReadBufSize/128` | 76889 → 76148 | 4185 → 4185 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66730 → 66923 | 7474 → 7474 | 7 → 7 |
| `DecodeReadBufSize/512` | 68370 → 68417 | 4022 → 4022 | 11 → 11 |
| `DecodeSlabSize/1024` | 64062 → 63979 | 2635 → 2635 | 2 → 2 |
| `DecodeSlabSize/128` | 68645 → 68417 | 3211 → 3211 | 25 → 25 |
| `DecodeSlabSize/4096` | 63522 → 63558 | 2629 → 2629 | 0 → 0 |
| `DecodeSlabSize/512` | 64730 → 64661 | 2707 → 2707 | 5 → 5 |
| `EmbeddedPtrDecode` | 1339 → 1336 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1217 → 1222 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1327 → 1328 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1218 → 1216 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49105 → 49086 | 10 → 10 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49105 → 49109 | 12 → 12 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49185 → 49111 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49135 → 49089 | 12 → 12 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4876 → 4893 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36806 → 36776 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357781 → 357488 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1101 → 1111 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5320 → 5323 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1100 → 1098 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1188 → 1194 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5070 → 5109 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83185062 → 83159336 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2593366 → 2592855 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85683449 → 85729080 | 4784922 → 4784922 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27901490 → 27877327 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40707 → 40771 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 792414 → 791524 | 55941 → 55941 | 830 → 830 |
| `MapDecode/n=50` | 177407 → 178166 | 11508 → 11508 | 218 → 218 |
| `MapGenericDecode/n=10` | 120768 → 121292 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2290700 → 2292125 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 550014 → 553614 | 34948 → 34948 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9181 → 9211 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69123 → 69234 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754937 → 754458 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18673 → 18920 | 641 → 641 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 168520 → 168354 | 4999 → 4999 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2079763 → 2087335 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11839 → 11841 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95135 → 94840 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 947161 → 946634 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2758 → 2748 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2718 → 2711 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 962 → 965 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1099 → 1104 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1673 → 1668 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 242372 → 240923 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2498032 → 2699515 **+8.1%** | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 74664 → 74977 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1853 → 1856 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 516667 → 557015 **+7.8%** | 40898 → 40889 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5174 → 5883 **+13.7%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1609 → 1713 **+6.5%** | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3873 → 3860 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3199 → 3195 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39997 → 39997 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 29458 → 29849 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14914 → 17330 **+16.2%** | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2802 → 2799 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 568 → 573 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 427 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79068 → 79753 | 8254 → 8240 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80551 → 80257 | 8243 → 8238 | 201 → 201 |
| `UnionGenericDecode` | 16054 → 16287 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10109 → 10043 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2648 → 2659 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2539 → 2527 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12913 → 13025 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3755 → 3753 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12465 → 12318 | 894 → 894 | 17 → 17 |
| `ocf/DeflateEncode` | 1501550 → 1501967 | 9524 → 9524 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 65967 → 66132 | 36655 → 36655 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104739 → 104875 | 22906 → 22906 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13376 → 13483 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53654 → 53387 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 853422 → 854546 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53634 → 53311 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53373 → 53274 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1094 → 1095 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 855 → 859 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1283 → 1281 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1021 → 1025 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
