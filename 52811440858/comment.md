## Benchmark report

**Of 117 benchmarks, 1 does more work (up to +485.2%), 1 uses more memory (up to +40.0%), 1 allocates less objects (up to -66.7%)**

`448fc27` (base) vs `2c46fce` (head), 117 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `SuperheroGenericEncode` | 4978 → 29130 **+485.2%** | 80 → 112 **+40.0%** | 3 → 1 **-66.7%** |

New, nothing to compare with: `CodecBuildDisableCaching`, `GenericDecodeWithConverter`, `NullableUnionConverterDecode/ptr`, `NullableUnionConverterDecode/slice`, `RecursiveArrayDecode`, `ResolvedRecordDecode`, `SchemaParse`, `TypeConvertersDecode/hit`, `TypeConvertersDecode/miss`, `UnionGenericDecode`, `UnionGenericEncode`, `UnionMapEncode/long`, `UnionMapEncode/string`, `UnionMapStructDecode`, `UnionResolvedStructDecode/registered`, `UnionResolvedStructDecode/unregistered`.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2892 → 2846 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6706 → 6686 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48480 → 48487 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2658 → 2632 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4311 → 4370 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26080 → 26164 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2707 → 2752 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4671 → 4651 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28599 → 28785 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2983 → 3000 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5399 → 5396 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34899 → 34974 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3183 → 3161 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8426 → 8403 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70592 → 70466 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3435 → 3441 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12005 → 11966 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110918 → 110731 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2942 → 2956 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5370 → 5390 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34320 → 34411 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3342 → 3313 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8581 → 8578 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72954 → 72973 | 833 → 833 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4296 → 4333 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20524 → 20601 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195583 → 195452 | 880 → 880 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4641 → 4684 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19884 → 19917 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180963 → 181165 | 9288 → 9288 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1644 → 1651 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3266 → 3261 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21860 → 21882 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1723 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3926 → 3936 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28374 → 28409 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2040 → 2040 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7063 → 7062 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59318 → 59370 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1649 → 1647 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3258 → 3264 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21974 → 21911 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1726 → 1729 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3938 → 3925 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28359 → 28328 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2470 → 2483 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11264 → 11263 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101292 → 101344 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 66984 → 67233 | 4434 → 4434 | 8 → 8 |
| `DecodeReadBufSize/128` | 76531 → 76744 | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66818 → 66333 | 7478 → 7478 | 7 → 7 |
| `DecodeReadBufSize/512` | 68490 → 68584 | 4018 → 4018 | 11 → 11 |
| `DecodeSlabSize/1024` | 63958 → 64116 | 2635 → 2635 | 2 → 2 |
| `DecodeSlabSize/128` | 68716 → 68663 | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63793 → 63714 | 2629 → 2629 | 0 → 0 |
| `DecodeSlabSize/512` | 64686 → 64703 | 2704 → 2704 | 5 → 5 |
| `EmbeddedPtrDecode` | 1336 → 1337 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1222 → 1216 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1329 → 1326 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1218 → 1215 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49131 → 49054 | 10 → 10 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49070 → 49130 | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49128 → 49207 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49049 → 49135 | 10 → 10 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4889 → 4895 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36821 → 36736 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356207 → 360601 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1099 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5320 → 5311 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1096 → 1103 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1194 → 1197 | 17 → 17 | 2 → 2 |
| `LargeBlockDecode/generic_array` | 83134920 → 83250538 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2606473 → 2605967 | 802852 → 802852 | 2 → 2 |
| `LargeBlockDecode/map` | 85750010 → 85715366 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27880584 → 27897715 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40879 → 40883 | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 790372 → 797244 | 55942 → 55942 | 830 → 830 |
| `MapDecode/n=50` | 178234 → 178982 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 120287 → 119664 | 7919 → 7919 | 176 → 176 |
| `MapGenericDecode/n=200` | 2268965 → 2257998 | 153075 → 153075 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 554990 → 555041 | 34950 → 34950 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9158 → 9221 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69397 → 69255 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754630 → 757450 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18794 → 19258 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 166744 → 168549 | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2100971 → 2136774 | 99141 → 99141 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11942 → 11784 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95283 → 94861 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 945952 → 950251 | 24794 → 24794 | 4 → 4 |
| `NullableUnionPtrDecode` | 968 → 961 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1101 → 1101 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1675 → 1680 | 9 → 9 | 0 → 0 |
| `RecursiveReadNext` | 2600510 → 2571984 | 738864 → 738870 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75077 → 75655 | 1600 → 1600 | 100 → 100 |
| `SkipRecursiveUnionDecode` | 5183 → 5180 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1609 → 1608 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3857 → 3861 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3198 → 3202 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39680 → 39997 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 4978 → 29130 **+485.2%** | 80 → 112 **+40.0%** | 3 → 1 **-66.7%** |
| `SuperheroReadNext` | 14937 → 14749 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2798 → 2798 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 80431 → 80092 | 8244 → 8239 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80612 → 80720 | 8233 → 8244 | 201 → 201 |
| `ocf/DeflateEncode` | 1514138 → 1520462 | 9526 → 9526 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66716 → 66835 | 36691 → 36691 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 105966 → 104738 | 24073 → 24073 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13355 → 13403 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53252 → 53305 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852717 → 847999 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53177 → 53136 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53224 → 53534 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1094 → 1095 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 854 → 854 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1286 → 1280 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1020 → 1025 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
