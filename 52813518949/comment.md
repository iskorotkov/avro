## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `d8028bb` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2892 → 2859 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6683 → 6687 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48460 → 48537 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2656 → 2673 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4358 → 4345 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26102 → 26155 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2709 → 2716 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4709 → 4686 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28672 → 28735 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2987 → 2978 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5382 → 5384 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34878 → 34919 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3155 → 3158 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8398 → 8403 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70452 → 70672 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3439 → 3480 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11989 → 11970 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110727 → 110768 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2930 → 2922 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5394 → 5399 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34407 → 34294 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3298 → 3333 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8593 → 8559 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72917 → 72818 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4285 → 4274 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20516 → 20516 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195523 → 195363 | 863 → 863 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4656 → 4643 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19975 → 20005 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181288 → 181260 | 9237 → 9237 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1653 → 1648 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3264 → 3260 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21902 → 21878 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1727 → 1728 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3917 → 3913 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28356 → 28433 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2036 → 2036 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7050 → 7035 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59436 → 59458 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1647 → 1645 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3263 → 3258 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21896 → 21873 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1720 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3941 → 3924 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28310 → 28375 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2487 → 2477 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11264 → 11259 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101108 → 101248 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48348 → 47957 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67116 → 67001 | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76643 → 76536 | 4180 → 4180 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66716 → 66659 | 7474 → 7474 | 7 → 7 |
| `DecodeReadBufSize/512` | 68466 → 68461 | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64100 → 64072 | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68568 → 68474 | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63709 → 63641 | 2625 → 2625 | 0 → 0 |
| `DecodeSlabSize/512` | 64634 → 64696 | 2702 → 2702 | 5 → 5 |
| `EmbeddedPtrDecode` | 1337 → 1338 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1219 → 1217 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1327 → 1331 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1214 → 1218 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49130 → 49061 | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49166 → 49141 | 9 → 9 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49018 → 49037 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49198 → 49049 | 7 → 7 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4885 → 4903 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36767 → 36823 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357415 → 357128 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1104 → 1105 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5310 → 5309 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1097 → 1100 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1190 → 1187 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5077 → 5047 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83202209 → 83203912 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2588056 → 2587610 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85705563 → 85639921 | 4784922 → 4784956 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27877336 → 27878658 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40865 → 40775 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 788769 → 790314 | 55933 → 55933 | 830 → 830 |
| `MapDecode/n=50` | 177960 → 178256 | 11508 → 11508 | 218 → 218 |
| `MapGenericDecode/n=10` | 120349 → 119922 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2275355 → 2271395 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 554225 → 549750 | 34952 → 34952 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9198 → 9246 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69099 → 69149 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 755417 → 755622 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18646 → 18587 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 166603 → 167512 | 4999 → 4999 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2108872 → 2120271 | 99100 → 99100 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11801 → 11770 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95235 → 94923 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 947170 → 948817 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2747 → 2748 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2716 → 2703 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 966 → 964 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1096 → 1104 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1670 → 1674 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241044 → 240867 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2470254 → 2488508 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75452 → 75154 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1857 → 1856 | 3 → 3 | 0 → 0 |
| `SchemaParse` | 516989 → 515986 | 40900 → 40885 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5173 → 5178 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1607 → 1609 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3864 → 3867 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3199 → 3195 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39382 → 39463 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29905 → 29449 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14965 → 14757 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2810 → 2800 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 570 → 567 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 429 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79695 → 79943 | 8247 → 8242 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 81353 → 80861 | 8246 → 8238 | 201 → 201 |
| `UnionGenericDecode` | 16225 → 16304 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10150 → 9994 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2612 → 2633 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2546 → 2563 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12860 → 13076 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3793 → 3762 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12188 → 12247 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1514890 → 1499402 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66497 → 65399 | 35190 → 35190 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104596 → 103989 | 22767 → 22767 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13384 → 13398 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53355 → 53224 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 853339 → 850403 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53141 → 53332 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53287 → 53295 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1097 → 1097 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 860 → 859 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1282 → 1282 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1028 → 1032 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
