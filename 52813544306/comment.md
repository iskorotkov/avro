## Benchmark report

**Of 117 benchmarks, 1 does more work (up to +487.6%), 1 uses more memory (up to +40.0%), 1 allocates less objects (up to -66.7%)**

`448fc27` (base) vs `5090a2e` (head), 117 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `SuperheroGenericEncode` | 4959 → 29136 **+487.6%** | 80 → 112 **+40.0%** | 3 → 1 **-66.7%** |

New, nothing to compare with: `CodecBuildDisableCaching`, `GenericDecodeWithConverter`, `NullableUnionConverterDecode/ptr`, `NullableUnionConverterDecode/slice`, `RecursiveArrayDecode`, `ResolvedRecordDecode`, `SchemaParse`, `TypeConvertersDecode/hit`, `TypeConvertersDecode/miss`, `UnionGenericDecode`, `UnionGenericEncode`, `UnionMapEncode/long`, `UnionMapEncode/string`, `UnionMapStructDecode`, `UnionResolvedStructDecode/registered`, `UnionResolvedStructDecode/unregistered`.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2868 → 2869 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6680 → 6671 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48523 → 48479 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2654 → 2668 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4352 → 4324 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26029 → 26049 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2745 → 2750 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4659 → 4670 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28743 → 28688 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2985 → 2981 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5407 → 5393 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34928 → 34845 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3138 → 3131 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8398 → 8412 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70676 → 70664 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3475 → 3530 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11965 → 11992 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110871 → 110898 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2931 → 2945 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5414 → 5387 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34304 → 34279 | 817 → 817 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3332 → 3312 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8634 → 8575 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72835 → 72888 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4288 → 4310 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20516 → 20497 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195240 → 195440 | 879 → 879 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4656 → 4647 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19980 → 19910 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181171 → 181098 | 9214 → 9214 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1643 → 1663 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3265 → 3259 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21972 → 21857 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1723 → 1720 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3920 → 3948 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28362 → 28363 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2043 → 2038 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7060 → 7046 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59200 → 59297 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1653 → 1647 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3273 → 3254 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21879 → 21846 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1730 → 1732 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3929 → 3943 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28342 → 28411 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2474 → 2479 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11306 → 11217 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101492 → 101313 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 66928 → 67232 | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76356 → 76387 | 4180 → 4180 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66499 → 66824 | 7479 → 7479 | 7 → 7 |
| `DecodeReadBufSize/512` | 68572 → 68476 | 4019 → 4019 | 11 → 11 |
| `DecodeSlabSize/1024` | 64043 → 64032 | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68587 → 68520 | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63806 → 63845 | 2634 → 2634 | 0 → 0 |
| `DecodeSlabSize/512` | 64713 → 64719 | 2704 → 2704 | 5 → 5 |
| `EmbeddedPtrDecode` | 1338 → 1335 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1214 → 1220 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1326 → 1321 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1221 → 1216 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49128 → 49133 | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49087 → 49143 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49149 → 49079 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49089 → 49112 | 10 → 10 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4879 → 4875 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36788 → 36704 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356660 → 358590 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1100 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5305 → 5303 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1095 → 1091 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1212 → 1201 | 17 → 17 | 2 → 2 |
| `LargeBlockDecode/generic_array` | 83193905 → 83168808 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2595895 → 2598491 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85696125 → 85671578 | 4784922 → 4784956 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27880168 → 27909079 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 41033 → 40945 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 788329 → 790446 | 55936 → 55936 | 830 → 830 |
| `MapDecode/n=50` | 177999 → 178352 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 121335 → 121674 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2281381 → 2305091 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 555981 → 553519 | 34952 → 34952 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9148 → 9211 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69205 → 69436 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 752601 → 758144 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18674 → 18727 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 169944 → 168097 | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2100505 → 2078862 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11900 → 11795 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95297 → 95252 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 946865 → 946926 | 24793 → 24793 | 4 → 4 |
| `NullableUnionPtrDecode` | 963 → 969 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1102 → 1104 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1677 → 1669 | 9 → 9 | 0 → 0 |
| `RecursiveReadNext` | 2474780 → 2506588 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75444 → 75410 | 1600 → 1600 | 100 → 100 |
| `SkipRecursiveUnionDecode` | 5168 → 5192 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1608 → 1607 | 1 → 1 | 0 → 0 |
| `SuperheroDecode` | 3864 → 3863 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3197 → 3200 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39801 → 39914 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 4959 → 29136 **+487.6%** | 80 → 112 **+40.0%** | 3 → 1 **-66.7%** |
| `SuperheroReadNext` | 15211 → 15243 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2805 → 2801 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79529 → 79078 | 8240 → 8229 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80059 → 80912 | 8247 → 8254 | 201 → 201 |
| `ocf/DeflateEncode` | 1508828 → 1514082 | 9522 → 9522 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66376 → 65583 | 37394 → 37394 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 105243 → 105347 | 24172 → 24172 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13356 → 13364 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53261 → 53370 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 850123 → 851820 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53348 → 53339 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53345 → 53134 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1097 → 1093 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 856 → 862 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1282 → 1281 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1029 → 1022 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
