## Benchmark report

**Of 133 benchmarks, 1 do more work (up to +6.6%)**

`ddf0165` (base) vs `93813a6` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `SchemaParse` | 522600 → 557166 **+6.6%** | 40892 → 40889 | 738 → 738 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2894 → 2873 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6668 → 6723 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48439 → 48375 | 809 → 809 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2663 → 2628 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4330 → 4339 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26067 → 26106 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2698 → 2712 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4675 → 4665 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28669 → 28665 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 3014 → 2964 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5386 → 5392 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 35026 → 35004 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3151 → 3185 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8407 → 8411 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70563 → 70553 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3503 → 3459 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11988 → 12009 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110831 → 110981 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2912 → 2920 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5371 → 5393 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34250 → 34328 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3311 → 3327 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8598 → 8565 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72791 → 72897 | 834 → 834 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4279 → 4321 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20512 → 20552 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195186 → 195289 | 847 → 847 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4705 → 4693 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19936 → 20030 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181327 → 180827 | 9289 → 9289 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1643 → 1642 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3269 → 3268 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21844 → 21876 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1724 → 1722 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3931 → 3920 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28379 → 28397 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2035 → 2038 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7062 → 7041 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59505 → 59376 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1653 → 1644 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3259 → 3261 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21927 → 21890 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1719 → 1719 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3931 → 3910 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28382 → 28322 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2487 → 2487 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11318 → 11252 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101309 → 101202 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48100 → 47329 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67122 → 67337 | 4438 → 4438 | 8 → 8 |
| `DecodeReadBufSize/128` | 76647 → 76478 | 4180 → 4180 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66900 → 66630 | 7478 → 7478 | 7 → 7 |
| `DecodeReadBufSize/512` | 68334 → 68709 | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64098 → 64223 | 2638 → 2638 | 2 → 2 |
| `DecodeSlabSize/128` | 68550 → 68552 | 3207 → 3207 | 25 → 25 |
| `DecodeSlabSize/4096` | 63556 → 63882 | 2632 → 2632 | 0 → 0 |
| `DecodeSlabSize/512` | 64544 → 64571 | 2701 → 2701 | 5 → 5 |
| `EmbeddedPtrDecode` | 1339 → 1333 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1222 → 1219 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1330 → 1329 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1216 → 1221 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49113 → 49018 | 14 → 14 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49106 → 49031 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49164 → 49173 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49025 → 49134 | 7 → 7 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4892 → 4891 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36842 → 36716 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 359941 → 357191 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1097 → 1107 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5331 → 5345 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1102 → 1095 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1191 → 1198 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5034 → 5070 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83200732 → 83158477 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2578698 → 2589008 | 802850 → 802850 | 2 → 2 |
| `LargeBlockDecode/map` | 85678516 → 85798277 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27877228 → 27886542 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40835 → 41003 | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 794227 → 788675 | 55934 → 55934 | 830 → 830 |
| `MapDecode/n=50` | 178116 → 177164 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 120030 → 120563 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2314139 → 2270796 | 153059 → 153059 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 550890 → 552867 | 34951 → 34951 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9245 → 9229 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69192 → 69023 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 758343 → 756742 | 14362 → 14362 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19097 → 18909 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 164728 → 165312 | 4997 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2083536 → 2112339 | 99100 → 99132 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11817 → 11807 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95092 → 95069 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 944109 → 945993 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2762 → 2752 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2706 → 2722 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 965 → 966 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1104 → 1102 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1672 → 1673 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241721 → 241060 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2642438 → 2592685 | 738864 → 738872 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75224 → 74843 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1855 → 1859 | 3 → 3 | 0 → 0 |
| `SchemaParse` | 522600 → 557166 **+6.6%** | 40892 → 40889 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5177 → 5320 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1609 → 1628 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3863 → 3860 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3206 → 3198 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39596 → 39697 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29797 → 30326 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14835 → 14837 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2804 → 2818 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 568 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79211 → 80318 | 8241 → 8246 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80588 → 80606 | 8245 → 8243 | 201 → 201 |
| `UnionGenericDecode` | 16069 → 16092 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10109 → 10093 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2624 → 2620 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2585 → 2575 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12912 → 12883 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3780 → 3770 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12146 → 12181 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1498262 → 1517321 | 9525 → 9525 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 65124 → 65653 | 35015 → 35015 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 105764 → 104964 | 24747 → 24747 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13419 → 13436 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53284 → 53607 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 854107 → 852862 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53585 → 53460 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53259 → 53447 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1095 → 1108 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 858 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1284 → 1286 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1022 → 1023 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
