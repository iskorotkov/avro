## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `d8028bb` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2901 → 2894 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6680 → 6683 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48476 → 48541 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2641 → 2672 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4372 → 4353 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26031 → 26051 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2743 → 2712 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4700 → 4668 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28709 → 28752 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2962 → 2969 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5381 → 5395 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 35010 → 34941 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3142 → 3164 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8435 → 8416 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70535 → 70671 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3476 → 3475 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11987 → 12013 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110891 → 110728 | 824 → 824 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2920 → 2924 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5396 → 5396 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34355 → 34352 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3318 → 3320 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8600 → 8586 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72938 → 72859 | 835 → 835 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4301 → 4279 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20517 → 20640 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195379 → 195561 | 879 → 879 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4621 → 4645 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19993 → 19940 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180793 → 181192 | 9238 → 9238 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1646 → 1655 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3271 → 3259 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21868 → 21871 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1720 → 1722 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3929 → 3911 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28401 → 28365 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2037 → 2046 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7048 → 7043 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59448 → 59507 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1644 → 1645 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3250 → 3260 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21860 → 21885 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1725 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3913 → 3930 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28374 → 28378 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2477 → 2476 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11349 → 11317 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 100813 → 101613 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48260 → 48594 | 3859 → 3859 | 70 → 70 |
| `DecodeReadBufSize/1024` | 66961 → 67104 | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76641 → 76830 | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 67105 → 66770 | 7479 → 7479 | 7 → 7 |
| `DecodeReadBufSize/512` | 68832 → 68617 | 4020 → 4020 | 11 → 11 |
| `DecodeSlabSize/1024` | 63955 → 64026 | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68792 → 68616 | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63583 → 63681 | 2630 → 2630 | 0 → 0 |
| `DecodeSlabSize/512` | 64589 → 64633 | 2704 → 2704 | 5 → 5 |
| `EmbeddedPtrDecode` | 1332 → 1331 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1224 → 1232 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1325 → 1327 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1218 → 1216 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49198 → 49114 | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49071 → 49191 | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49036 → 49134 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49142 → 49120 | 10 → 10 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4886 → 4910 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36700 → 36861 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 358094 → 356958 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1096 → 1099 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5304 → 5324 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1098 → 1094 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1206 → 1194 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5064 → 5042 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83293478 → 83271500 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2599375 → 2612251 | 802857 → 802857 | 2 → 2 |
| `LargeBlockDecode/map` | 85739591 → 85652617 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27905172 → 27841374 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40920 → 40829 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 791914 → 797809 | 55936 → 55936 | 830 → 830 |
| `MapDecode/n=50` | 177629 → 178066 | 11508 → 11508 | 218 → 218 |
| `MapGenericDecode/n=10` | 120960 → 120710 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2268356 → 2271609 | 153056 → 153056 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 554742 → 551969 | 34958 → 34958 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9230 → 9204 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69068 → 69317 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 756164 → 753589 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18686 → 18721 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 167017 → 169160 | 5000 → 5000 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2148942 → 2106865 | 99115 → 99115 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11861 → 11779 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95475 → 95167 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 949080 → 948713 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2746 → 2749 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2722 → 2697 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 966 → 961 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1102 → 1103 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1674 → 1674 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241408 → 241976 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2513871 → 2436056 | 738870 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75286 → 74882 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1854 → 1859 | 3 → 3 | 0 → 0 |
| `SchemaParse` | 520151 → 515817 | 40892 → 40897 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5188 → 5161 | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1612 → 1608 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3860 → 3859 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3198 → 3201 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39690 → 40023 | 2042 → 2042 | 60 → 60 |
| `SuperheroGenericEncode` | 29812 → 29679 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 15040 → 14975 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2799 → 2793 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 571 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 429 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79703 → 79523 | 8238 → 8246 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80446 → 80962 | 8238 → 8248 | 201 → 201 |
| `UnionGenericDecode` | 16182 → 16020 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10125 → 10038 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2613 → 2612 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2530 → 2547 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12939 → 13091 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3780 → 3824 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12245 → 12245 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1504859 → 1509162 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66269 → 66494 | 36981 → 36981 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 103057 → 102327 | 25819 → 25819 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13390 → 13383 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53321 → 53487 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852430 → 857181 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53361 → 53304 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53198 → 53233 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1092 → 1095 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 853 → 863 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1281 → 1277 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1027 → 1026 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
