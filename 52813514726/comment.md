## Benchmark report

**Of 133 benchmarks, 16 do more work (up to +9.3%)**

`ddf0165` (base) vs `3828736` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `DecodeReadBufSize/1024` | 66974 → 71134 **+6.2%** | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76575 → 80620 **+5.3%** | 4186 → 4186 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66855 → 70943 **+6.1%** | 7475 → 7475 | 7 → 7 |
| `DecodeReadBufSize/512` | 68547 → 72633 **+6.0%** | 4020 → 4020 | 11 → 11 |
| `DecodeSlabSize/1024` | 64109 → 68041 **+6.1%** | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68612 → 72717 **+6.0%** | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63723 → 67707 **+6.3%** | 2627 → 2627 | 0 → 0 |
| `DecodeSlabSize/512` | 64530 → 68583 **+6.3%** | 2705 → 2705 | 5 → 5 |
| `EncodeWriteBufSize/1024` | 49093 → 53660 **+9.3%** | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49115 → 53697 **+9.3%** | 13 → 13 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49081 → 53623 **+9.3%** | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49134 → 53701 **+9.3%** | 11 → 11 | 0 → 0 |
| `LargeBlockDecode/record_array` | 27896430 → 29483715 **+5.7%** | 2400285 → 2400285 | 2 → 2 |
| `SuperheroDecode` | 3867 → 4038 **+4.4%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3201 → 3389 **+5.9%** | 112 → 112 | 1 → 1 |
| `SuperheroWriteFlush` | 2803 → 2992 **+6.7%** | 0 → 0 | 0 → 0 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2903 → 2874 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6707 → 6675 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48479 → 48285 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2638 → 2645 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4350 → 4328 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26101 → 26134 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2686 → 2736 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4681 → 4716 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28621 → 28666 | 824 → 824 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2975 → 2984 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5416 → 5450 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34928 → 34795 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3179 → 3161 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8403 → 8389 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70562 → 70530 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3446 → 3456 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11988 → 12030 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110810 → 110906 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2917 → 2944 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5401 → 5392 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34359 → 34346 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3314 → 3307 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8581 → 8605 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72862 → 73030 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4308 → 4297 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20537 → 20555 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195399 → 195656 | 887 → 887 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4645 → 4601 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19948 → 20044 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181192 → 180808 | 9237 → 9237 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1646 → 1644 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3261 → 3263 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21992 → 21936 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1717 → 1721 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3922 → 3921 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28343 → 28283 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2041 → 2041 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7022 → 7047 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59240 → 59471 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1648 → 1649 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3265 → 3268 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21865 → 21901 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1720 → 1729 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3925 → 3943 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28399 → 28377 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2477 → 2482 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11257 → 11284 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101114 → 101207 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47949 → 48577 | 3859 → 3859 | 70 → 70 |
| `DecodeReadBufSize/1024` | 66974 → 71134 **+6.2%** | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76575 → 80620 **+5.3%** | 4186 → 4186 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66855 → 70943 **+6.1%** | 7475 → 7475 | 7 → 7 |
| `DecodeReadBufSize/512` | 68547 → 72633 **+6.0%** | 4020 → 4020 | 11 → 11 |
| `DecodeSlabSize/1024` | 64109 → 68041 **+6.1%** | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68612 → 72717 **+6.0%** | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63723 → 67707 **+6.3%** | 2627 → 2627 | 0 → 0 |
| `DecodeSlabSize/512` | 64530 → 68583 **+6.3%** | 2705 → 2705 | 5 → 5 |
| `EmbeddedPtrDecode` | 1334 → 1367 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1220 → 1254 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1329 → 1355 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1218 → 1253 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49093 → 53660 **+9.3%** | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49115 → 53697 **+9.3%** | 13 → 13 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49081 → 53623 **+9.3%** | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49134 → 53701 **+9.3%** | 11 → 11 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4891 → 4930 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36648 → 36970 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356505 → 357283 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1093 → 1097 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5307 → 5315 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1103 → 1102 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1191 → 1192 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5130 → 5059 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83174946 → 83168035 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2601611 → 2589909 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85669078 → 85661530 | 4784922 → 4784956 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27896430 → 29483715 **+5.7%** | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40726 → 41075 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 793262 → 798027 | 55948 → 55948 | 830 → 830 |
| `MapDecode/n=50` | 177113 → 179165 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 120462 → 120998 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2282902 → 2299957 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 551589 → 560840 | 34945 → 34947 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9133 → 9271 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69214 → 69131 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754816 → 756479 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19449 → 19427 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 167684 → 167598 | 4999 → 4999 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2111094 → 2102931 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11821 → 11905 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 94929 → 95185 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 947408 → 947273 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2769 → 2760 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2703 → 2722 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 967 → 962 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1101 → 1099 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1677 → 1723 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241361 → 247072 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2487573 → 2487883 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75083 → 76461 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1861 → 1892 | 3 → 3 | 0 → 0 |
| `SchemaParse` | 522686 → 514167 | 40888 → 40892 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5180 → 5217 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1606 → 1618 | 1 → 1 | 0 → 0 |
| `SuperheroDecode` | 3867 → 4038 **+4.4%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3201 → 3389 **+5.9%** | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 40325 → 39739 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 29660 → 29640 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14895 → 15074 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2803 → 2992 **+6.7%** | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 570 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 430 → 429 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79653 → 79412 | 8243 → 8241 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80756 → 80004 | 8242 → 8241 | 201 → 201 |
| `UnionGenericDecode` | 16167 → 16153 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 9936 → 10119 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2646 → 2662 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2553 → 2542 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12928 → 12933 | 911 → 910 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3772 → 3823 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12217 → 12373 | 894 → 894 | 17 → 17 |
| `ocf/DeflateEncode` | 1522075 → 1508895 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66785 → 66671 | 37302 → 37302 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104566 → 104892 | 23227 → 23227 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13403 → 13372 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53390 → 53346 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 851135 → 856192 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53293 → 53318 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53226 → 53293 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1095 → 1117 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 858 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1281 → 1298 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1025 → 1026 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
