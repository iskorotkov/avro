## Benchmark report

**Of 133 benchmarks, 5 do more work (up to +16.3%)**

`ddf0165` (base) vs `cc14cb0` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `RecursiveReadNext` | 2526898 → 2723283 **+7.8%** | 738864 → 738864 | 4398 → 4398 |
| `SchemaParse` | 518408 → 557745 **+7.6%** | 40896 → 40890 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5190 → 5886 **+13.4%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1614 → 1713 **+6.1%** | 2 → 2 | 0 → 0 |
| `SuperheroReadNext` | 14840 → 17265 **+16.3%** | 1663 → 1663 | 28 → 28 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2891 → 2885 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6717 → 6691 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48397 → 48406 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2667 → 2642 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4359 → 4357 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26112 → 26050 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2740 → 2722 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4662 → 4699 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28636 → 28602 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2968 → 2968 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5408 → 5399 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34829 → 34959 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3140 → 3155 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8406 → 8466 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70641 → 70513 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3495 → 3458 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12005 → 11991 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110854 → 111002 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2900 → 2891 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5398 → 5375 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34332 → 34375 | 817 → 817 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3337 → 3339 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8563 → 8615 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72994 → 72939 | 836 → 836 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4287 → 4306 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20526 → 20517 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195644 → 195175 | 868 → 868 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4667 → 4668 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19966 → 19967 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181084 → 180905 | 9233 → 9233 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1645 → 1651 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3269 → 3267 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21842 → 21859 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1726 → 1721 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3938 → 3961 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28463 → 28437 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2047 → 2063 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7066 → 7045 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59447 → 59456 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1647 → 1644 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3261 → 3262 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21976 → 21849 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1716 → 1727 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3931 → 3908 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28339 → 28361 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2479 → 2483 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11254 → 11274 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101626 → 101318 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47834 → 48101 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67180 → 66897 | 4432 → 4432 | 8 → 8 |
| `DecodeReadBufSize/128` | 76414 → 76716 | 4184 → 4184 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66818 → 66816 | 7480 → 7480 | 7 → 7 |
| `DecodeReadBufSize/512` | 68604 → 68728 | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64115 → 64126 | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68428 → 68560 | 3210 → 3210 | 25 → 25 |
| `DecodeSlabSize/4096` | 63622 → 63727 | 2630 → 2630 | 0 → 0 |
| `DecodeSlabSize/512` | 64538 → 64691 | 2703 → 2703 | 5 → 5 |
| `EmbeddedPtrDecode` | 1333 → 1337 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1218 → 1225 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1332 → 1329 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1217 → 1216 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49067 → 49107 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49066 → 49014 | 11 → 11 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49159 → 49167 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49079 → 49104 | 8 → 8 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4881 → 4876 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36771 → 36834 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356952 → 355627 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1097 → 1096 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5316 → 5323 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1097 → 1097 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1201 → 1196 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5050 → 5121 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83187031 → 83076901 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2595123 → 2613137 | 802852 → 802852 | 2 → 2 |
| `LargeBlockDecode/map` | 85545558 → 85679817 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27895465 → 27864522 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40746 → 40716 | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 790942 → 791047 | 55931 → 55931 | 830 → 830 |
| `MapDecode/n=50` | 177374 → 177843 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 120627 → 121241 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2281378 → 2283630 | 153059 → 153059 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 553805 → 550907 | 34950 → 34950 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9174 → 9238 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 68742 → 68542 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 759096 → 754752 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18651 → 18997 | 641 → 641 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 168648 → 172052 | 5000 → 5000 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2116291 → 2080190 | 99103 → 99103 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11838 → 11831 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 94823 → 94963 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 949200 → 948438 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2760 → 2754 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2710 → 2711 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 965 → 965 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1104 → 1101 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1676 → 1670 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241436 → 240989 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2526898 → 2723283 **+7.8%** | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75754 → 75215 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1856 → 1857 | 3 → 3 | 0 → 0 |
| `SchemaParse` | 518408 → 557745 **+7.6%** | 40896 → 40890 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5190 → 5886 **+13.4%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1614 → 1713 **+6.1%** | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3862 → 3866 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3193 → 3202 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39879 → 39722 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29961 → 29778 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14840 → 17265 **+16.3%** | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2798 → 2806 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 567 → 567 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 426 → 429 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79983 → 79550 | 8228 → 8237 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80670 → 80947 | 8248 → 8238 | 201 → 201 |
| `UnionGenericDecode` | 16053 → 16250 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10009 → 10128 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2613 → 2645 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2518 → 2544 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 13076 → 13044 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3815 → 3786 | 110 → 110 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12320 → 12307 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1510649 → 1509263 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66883 → 66417 | 36497 → 36497 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 101765 → 102798 | 26058 → 26058 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13399 → 13369 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53319 → 53313 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 847831 → 855340 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53397 → 53605 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53102 → 53358 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1093 → 1098 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 861 → 855 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1283 → 1284 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1030 → 1027 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
