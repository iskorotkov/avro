## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `ddf0165` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2893 → 2871 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6692 → 6723 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48420 → 48511 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2652 → 2697 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4363 → 4338 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26033 → 26094 | 816 → 816 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2715 → 2692 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4681 → 4684 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28833 → 28616 | 824 → 824 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2992 → 3004 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5376 → 5411 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34917 → 34878 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3139 → 3178 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8409 → 8425 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70527 → 70605 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3458 → 3444 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12020 → 11990 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 111042 → 110956 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2934 → 2929 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5397 → 5379 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34447 → 34397 | 822 → 822 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3332 → 3354 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8585 → 8577 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72992 → 73073 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4314 → 4323 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20519 → 20494 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195309 → 195526 | 867 → 867 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4629 → 4622 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19924 → 19918 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181375 → 181018 | 9280 → 9280 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1651 → 1640 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3271 → 3261 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21934 → 21846 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1721 → 1719 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3921 → 3917 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28423 → 28345 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2041 → 2044 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7071 → 7055 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59448 → 59621 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1647 → 1652 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3266 → 3259 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21966 → 21922 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1725 → 1726 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3921 → 3934 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28428 → 28343 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2481 → 2479 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11249 → 11264 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101323 → 101372 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48432 → 48366 | 3860 → 3860 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67039 → 67325 | 4436 → 4436 | 8 → 8 |
| `DecodeReadBufSize/128` | 76503 → 76432 | 4180 → 4180 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66742 → 66610 | 7474 → 7474 | 7 → 7 |
| `DecodeReadBufSize/512` | 68750 → 68757 | 4023 → 4023 | 11 → 11 |
| `DecodeSlabSize/1024` | 64239 → 64121 | 2636 → 2636 | 2 → 2 |
| `DecodeSlabSize/128` | 68810 → 68740 | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63671 → 63558 | 2629 → 2629 | 0 → 0 |
| `DecodeSlabSize/512` | 64678 → 64721 | 2707 → 2707 | 5 → 5 |
| `EmbeddedPtrDecode` | 1333 → 1336 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1219 → 1224 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1328 → 1327 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1223 → 1218 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49151 → 49052 | 11 → 11 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49119 → 49112 | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49062 → 49040 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49136 → 49036 | 14 → 14 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4903 → 4883 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36775 → 36906 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356302 → 356922 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1098 → 1102 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5291 → 5334 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1098 → 1102 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1188 → 1187 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5084 → 5051 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83149200 → 83161312 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2590983 → 2601681 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85708087 → 85688433 | 4784922 → 4784922 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27915214 → 27901238 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40982 → 40962 | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 793017 → 788769 | 55933 → 55933 | 830 → 830 |
| `MapDecode/n=50` | 177843 → 177397 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 120114 → 119814 | 7919 → 7919 | 176 → 176 |
| `MapGenericDecode/n=200` | 2265945 → 2269121 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 553424 → 551756 | 34950 → 34950 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9184 → 9239 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69459 → 69421 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 755006 → 759890 | 14362 → 14362 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18656 → 18812 | 641 → 641 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 167813 → 169995 | 4997 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2138127 → 2119116 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11851 → 11885 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 94867 → 95166 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 946827 → 949122 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2747 → 2754 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2718 → 2715 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 964 → 966 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1099 → 1105 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1675 → 1678 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241836 → 240896 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2457231 → 2486352 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75230 → 74722 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1870 → 1856 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 518559 → 518573 | 40896 → 40891 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5177 → 5175 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1612 → 1608 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3848 → 3863 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3193 → 3206 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39781 → 39493 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29743 → 29737 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14893 → 15057 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2810 → 2798 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 566 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79985 → 79815 | 8253 → 8237 | 202 → 201 |
| `UnionConverterEncoderBuild/32` | 80855 → 80343 | 8266 → 8266 | 202 → 202 |
| `UnionGenericDecode` | 16063 → 16148 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10020 → 9938 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2627 → 2614 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2553 → 2527 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12982 → 12808 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3774 → 3769 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12303 → 12261 | 894 → 894 | 17 → 17 |
| `ocf/DeflateEncode` | 1513522 → 1507178 | 9524 → 9524 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66411 → 66114 | 35446 → 35446 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104611 → 104424 | 22697 → 22697 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13306 → 13307 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53453 → 53389 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 853290 → 852844 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53186 → 53302 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53048 → 53271 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1096 → 1093 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 855 → 859 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1283 → 1284 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1027 → 1024 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
