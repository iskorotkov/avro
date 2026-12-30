## Benchmark report

**Of 133 benchmarks, 4 do more work (up to +16.7%)**

`ddf0165` (base) vs `cc14cb0` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `SchemaParse` | 518336 → 556573 **+7.4%** | 40888 → 40895 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5186 → 5882 **+13.4%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1610 → 1713 **+6.4%** | 2 → 2 | 0 → 0 |
| `SuperheroReadNext` | 14832 → 17309 **+16.7%** | 1663 → 1663 | 28 → 28 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2877 → 2858 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6701 → 6683 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48557 → 48469 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2651 → 2645 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4363 → 4344 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26148 → 26011 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2684 → 2719 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4674 → 4684 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28667 → 28822 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2996 → 2994 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5399 → 5404 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34929 → 34922 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3152 → 3140 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8439 → 8441 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70641 → 70777 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3475 → 3468 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11991 → 12015 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110716 → 110949 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2947 → 2922 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5397 → 5372 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34326 → 34320 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3331 → 3313 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8583 → 8594 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72874 → 72849 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4362 → 4337 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20551 → 20533 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195553 → 195400 | 879 → 879 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4651 → 4638 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19938 → 19988 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180947 → 181787 | 9295 → 9295 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1653 → 1655 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3264 → 3259 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21986 → 21813 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1726 → 1721 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3930 → 3932 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28351 → 28366 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2046 → 2041 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7024 → 7030 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59444 → 59239 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1644 → 1647 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3267 → 3254 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21899 → 21948 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1719 → 1740 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3921 → 3928 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28443 → 28434 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2488 → 2483 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11223 → 11277 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101479 → 101066 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48278 → 48067 | 3860 → 3860 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67185 → 67063 | 4438 → 4438 | 8 → 8 |
| `DecodeReadBufSize/128` | 76676 → 76541 | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66880 → 66759 | 7473 → 7473 | 7 → 7 |
| `DecodeReadBufSize/512` | 68577 → 68555 | 4022 → 4022 | 11 → 11 |
| `DecodeSlabSize/1024` | 64307 → 64093 | 2638 → 2638 | 2 → 2 |
| `DecodeSlabSize/128` | 68290 → 68708 | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63641 → 63577 | 2626 → 2626 | 0 → 0 |
| `DecodeSlabSize/512` | 64620 → 64614 | 2707 → 2707 | 5 → 5 |
| `EmbeddedPtrDecode` | 1332 → 1338 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1224 → 1226 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1326 → 1329 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1215 → 1215 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49054 → 49006 | 14 → 14 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49116 → 48964 | 16 → 16 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49091 → 49090 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49005 → 49084 | 14 → 14 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4906 → 4869 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36732 → 36770 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357430 → 357433 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1101 → 1097 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5340 → 5318 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1108 → 1100 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1188 → 1189 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5133 → 5060 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83258016 → 83167726 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2618100 → 2604859 | 802856 → 802856 | 2 → 2 |
| `LargeBlockDecode/map` | 85658415 → 85726655 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27883239 → 27926608 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 41051 → 41116 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 796918 → 794724 | 55947 → 55947 | 830 → 830 |
| `MapDecode/n=50` | 178129 → 178289 | 11508 → 11508 | 218 → 218 |
| `MapGenericDecode/n=10` | 120575 → 119786 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2276406 → 2264914 | 153072 → 153072 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 560540 → 555978 | 34958 → 34958 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9230 → 9176 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69661 → 69234 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 755339 → 750875 | 14362 → 14362 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18996 → 18962 | 641 → 641 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 165001 → 166248 | 4999 → 4999 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2101495 → 2137123 | 99124 → 99124 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11804 → 11803 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95008 → 94625 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 948409 → 947953 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2767 → 2761 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2716 → 2687 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 963 → 962 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1100 → 1100 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1674 → 1671 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241856 → 240770 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2516441 → 2685346 | 738864 → 738870 | 4398 → 4398 |
| `RecursiveRecordDecode` | 74967 → 74939 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1857 → 1861 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 518336 → 556573 **+7.4%** | 40888 → 40895 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5186 → 5882 **+13.4%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1610 → 1713 **+6.4%** | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3860 → 3854 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3203 → 3193 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 40187 → 40080 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 29346 → 29195 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14832 → 17309 **+16.7%** | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2806 → 2798 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 569 → 565 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 429 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 80106 → 80389 | 8246 → 8246 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 81011 → 80779 | 8238 → 8226 | 201 → 201 |
| `UnionGenericDecode` | 16262 → 16197 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 9859 → 9909 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2624 → 2615 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2581 → 2593 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12836 → 13080 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3787 → 3786 | 110 → 110 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12246 → 12436 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1507888 → 1508779 | 9526 → 9526 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66755 → 65808 | 37169 → 37169 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 105310 → 104082 | 23055 → 23055 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13474 → 13435 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53279 → 53126 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852842 → 848095 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53382 → 53592 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53481 → 53275 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1093 → 1098 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 860 → 859 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1283 → 1276 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1029 → 1025 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
