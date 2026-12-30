## Benchmark report

**Of 133 benchmarks, 5 do more work (up to +16.3%)**

`ddf0165` (base) vs `cc14cb0` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `RecursiveReadNext` | 2516951 → 2703890 **+7.4%** | 738864 → 738864 | 4398 → 4398 |
| `SchemaParse` | 518115 → 557871 **+7.7%** | 40893 → 40892 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5173 → 5883 **+13.7%** | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1610 → 1717 **+6.7%** | 2 → 2 | 0 → 0 |
| `SuperheroReadNext` | 14793 → 17206 **+16.3%** | 1663 → 1663 | 28 → 28 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2908 → 2883 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6726 → 6696 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48512 → 48472 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2643 → 2631 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4338 → 4331 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26038 → 26056 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2709 → 2729 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4678 → 4672 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28708 → 28716 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2975 → 2974 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5395 → 5407 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34870 → 34905 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3148 → 3162 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8401 → 8416 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70710 → 70415 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3447 → 3472 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11986 → 12000 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110861 → 110924 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2973 → 2946 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5377 → 5417 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34312 → 34308 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3310 → 3321 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8554 → 8579 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72886 → 72981 | 835 → 835 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4321 → 4297 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20606 → 20519 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195754 → 195455 | 890 → 890 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4719 → 4668 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19970 → 19914 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181109 → 180975 | 9237 → 9237 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1648 → 1646 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3284 → 3265 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21832 → 21919 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1717 → 1723 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3923 → 3931 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28385 → 28372 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2042 → 2055 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7038 → 7035 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59655 → 59422 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1650 → 1647 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3267 → 3249 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21908 → 21872 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1729 → 1726 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3928 → 3930 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28426 → 28464 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2488 → 2481 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11286 → 11233 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101116 → 101093 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48054 → 47725 | 3859 → 3859 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67032 → 67106 | 4432 → 4432 | 8 → 8 |
| `DecodeReadBufSize/128` | 76905 → 76657 | 4187 → 4187 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66977 → 66672 | 7480 → 7480 | 7 → 7 |
| `DecodeReadBufSize/512` | 68600 → 68700 | 4020 → 4020 | 11 → 11 |
| `DecodeSlabSize/1024` | 64108 → 64190 | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68502 → 68590 | 3215 → 3215 | 25 → 25 |
| `DecodeSlabSize/4096` | 63732 → 63566 | 2631 → 2631 | 0 → 0 |
| `DecodeSlabSize/512` | 64462 → 64749 | 2705 → 2705 | 5 → 5 |
| `EmbeddedPtrDecode` | 1335 → 1337 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1220 → 1224 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1330 → 1331 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1221 → 1216 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49170 → 49105 | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 48982 → 49155 | 13 → 13 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49003 → 49165 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49053 → 49058 | 10 → 10 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4888 → 4893 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36447 → 36769 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356824 → 357410 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1091 → 1098 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5312 → 5347 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1094 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1193 → 1188 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5063 → 5078 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83197275 → 83178175 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2601533 → 2602263 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85718957 → 85667732 | 4784922 → 4784922 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27874216 → 27882333 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40815 → 40824 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 794158 → 792849 | 55938 → 55938 | 830 → 830 |
| `MapDecode/n=50` | 177661 → 177964 | 11508 → 11508 | 218 → 218 |
| `MapGenericDecode/n=10` | 120168 → 121075 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2269843 → 2281581 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 557909 → 554385 | 34948 → 34946 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9199 → 9210 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69447 → 69475 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 757361 → 756130 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19082 → 18979 | 641 → 641 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 168562 → 168089 | 4997 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2107569 → 2134866 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11797 → 11849 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95520 → 95609 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 944905 → 941416 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2753 → 2741 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2707 → 2725 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 968 → 967 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1101 → 1096 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1678 → 1669 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241449 → 241539 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2516951 → 2703890 **+7.4%** | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75499 → 75960 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1854 → 1860 | 3 → 3 | 0 → 0 |
| `SchemaParse` | 518115 → 557871 **+7.7%** | 40893 → 40892 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5173 → 5883 **+13.7%** | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1610 → 1717 **+6.7%** | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3861 → 3868 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3197 → 3194 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39846 → 40005 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 29465 → 29456 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14793 → 17206 **+16.3%** | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2801 → 2798 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 570 → 565 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 426 → 429 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79505 → 79377 | 8242 → 8237 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 79973 → 81081 | 8234 → 8253 | 201 → 201 |
| `UnionGenericDecode` | 16261 → 16155 | 1279 → 1278 | 24 → 24 |
| `UnionGenericEncode` | 10049 → 10226 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2634 → 2644 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2523 → 2536 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 13019 → 12929 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3796 → 3807 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12296 → 12321 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1516216 → 1513030 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 63748 → 63592 | 38495 → 38495 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 103085 → 102715 | 26028 → 26028 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13359 → 13358 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53274 → 53347 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 855409 → 853245 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53282 → 53053 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53244 → 53216 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1096 → 1091 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 857 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1291 → 1282 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1029 → 1031 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
