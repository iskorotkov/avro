## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `d8028bb` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2902 → 2871 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6678 → 6691 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48580 → 48408 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2658 → 2673 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4358 → 4315 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26147 → 26083 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2722 → 2721 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4655 → 4685 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28767 → 28643 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2973 → 2963 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5371 → 5424 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34845 → 34810 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3172 → 3195 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8429 → 8431 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70357 → 70518 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3467 → 3465 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12026 → 12005 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110777 → 110863 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2939 → 2967 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5390 → 5397 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34277 → 34239 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3314 → 3309 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8587 → 8611 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72851 → 72757 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4323 → 4274 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20501 → 20463 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195449 → 195576 | 879 → 879 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4681 → 4654 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19956 → 19975 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181503 → 180963 | 9221 → 9221 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1645 → 1657 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3263 → 3268 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21862 → 21909 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1718 → 1720 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3929 → 3927 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28344 → 28332 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2038 → 2036 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7040 → 7042 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59558 → 59636 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1645 → 1648 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3263 → 3267 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21866 → 21871 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1720 → 1720 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3934 → 3929 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28319 → 28365 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2483 → 2479 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11294 → 11306 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101334 → 101333 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47972 → 47948 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67230 → 67158 | 4431 → 4431 | 8 → 8 |
| `DecodeReadBufSize/128` | 76621 → 76860 | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66926 → 66862 | 7474 → 7474 | 7 → 7 |
| `DecodeReadBufSize/512` | 68362 → 68343 | 4016 → 4016 | 11 → 11 |
| `DecodeSlabSize/1024` | 64132 → 64068 | 2632 → 2632 | 2 → 2 |
| `DecodeSlabSize/128` | 68556 → 68536 | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63666 → 63584 | 2626 → 2626 | 0 → 0 |
| `DecodeSlabSize/512` | 64450 → 64616 | 2701 → 2701 | 5 → 5 |
| `EmbeddedPtrDecode` | 1337 → 1338 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1230 → 1217 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1328 → 1327 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1215 → 1220 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49033 → 49103 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49024 → 49156 | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49073 → 49022 | 1 → 1 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49122 → 49049 | 7 → 7 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4889 → 4867 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36642 → 36535 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357091 → 356769 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1096 → 1096 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5305 → 5310 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1098 → 1093 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1195 → 1194 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5057 → 5041 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83186721 → 83179597 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2607167 → 2594389 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85720984 → 85663899 | 4784922 → 4784922 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27886763 → 27877603 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40848 → 40820 | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 797438 → 790842 | 55936 → 55936 | 830 → 830 |
| `MapDecode/n=50` | 177668 → 178229 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 119994 → 120239 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2292295 → 2258834 | 153068 → 153068 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 554770 → 555194 | 34958 → 34958 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9114 → 9207 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69404 → 69137 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 756789 → 755190 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19241 → 19312 | 641 → 641 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 167063 → 165362 | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2103549 → 2109397 | 99116 → 99116 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11751 → 11851 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95300 → 95085 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 950213 → 947704 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2762 → 2755 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2702 → 2699 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 962 → 967 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1100 → 1103 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1672 → 1672 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241359 → 241161 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2465203 → 2467145 | 738868 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75166 → 75149 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1853 → 1852 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 518179 → 516046 | 40898 → 40892 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5188 → 5194 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1605 → 1607 | 1 → 1 | 0 → 0 |
| `SuperheroDecode` | 3865 → 3862 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3195 → 3196 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39820 → 40111 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 30018 → 29816 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14834 → 14819 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2803 → 2799 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 562 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 424 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79560 → 80204 | 8241 → 8244 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80141 → 80865 | 8233 → 8248 | 201 → 201 |
| `UnionGenericDecode` | 16104 → 16132 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10000 → 10017 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2611 → 2618 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2519 → 2536 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 13126 → 12938 | 910 → 910 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3769 → 3761 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12287 → 12205 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1506093 → 1501560 | 9522 → 9522 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 67649 → 67111 | 37191 → 37191 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104672 → 104897 | 22572 → 22572 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13402 → 13332 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53390 → 53322 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 851856 → 854936 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53362 → 53264 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53398 → 53101 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1096 → 1094 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 855 → 859 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1278 → 1279 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1030 → 1025 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
