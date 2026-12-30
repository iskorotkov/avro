## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `d8028bb` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2894 → 2875 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6709 → 6686 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48480 → 48589 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2660 → 2652 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4367 → 4338 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26186 → 26017 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2725 → 2730 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4703 → 4683 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28693 → 28706 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2964 → 3009 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5382 → 5366 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34930 → 34865 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3170 → 3130 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8403 → 8392 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70707 → 70657 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3493 → 3503 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11994 → 12042 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110889 → 110850 | 822 → 822 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2939 → 2924 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5407 → 5409 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34326 → 34381 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3313 → 3320 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8579 → 8576 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72796 → 72908 | 835 → 835 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4283 → 4313 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20517 → 20521 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195344 → 195437 | 880 → 880 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4655 → 4678 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 20046 → 19938 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180731 → 181038 | 9231 → 9231 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1642 → 1652 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3274 → 3268 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21858 → 21973 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1727 → 1725 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3946 → 3936 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28383 → 28428 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2033 → 2041 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7045 → 7062 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59437 → 59349 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1658 → 1645 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3252 → 3257 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21872 → 21890 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1726 → 1728 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3926 → 3914 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28367 → 28366 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2483 → 2482 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11255 → 11246 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101351 → 101175 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 48164 → 48027 | 3859 → 3860 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67148 → 67311 | 4432 → 4432 | 8 → 8 |
| `DecodeReadBufSize/128` | 76678 → 76571 | 4185 → 4185 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66800 → 66775 | 7479 → 7479 | 7 → 7 |
| `DecodeReadBufSize/512` | 68789 → 68556 | 4023 → 4023 | 11 → 11 |
| `DecodeSlabSize/1024` | 64059 → 64036 | 2633 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68522 → 68458 | 3211 → 3211 | 25 → 25 |
| `DecodeSlabSize/4096` | 63716 → 63863 | 2630 → 2630 | 0 → 0 |
| `DecodeSlabSize/512` | 64639 → 64789 | 2707 → 2707 | 5 → 5 |
| `EmbeddedPtrDecode` | 1333 → 1337 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1227 → 1224 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1325 → 1322 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1215 → 1223 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49138 → 49129 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49169 → 49083 | 12 → 12 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49189 → 49175 | 4 → 4 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49171 → 49143 | 13 → 13 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4878 → 4899 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36950 → 36777 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 358395 → 357564 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1100 → 1107 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5306 → 5308 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1111 → 1106 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1192 → 1188 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5085 → 5040 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83169499 → 83170097 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2589795 → 2589972 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85768604 → 85598115 | 4784922 → 4784922 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27884074 → 27895299 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40657 → 40692 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 789663 → 791695 | 55933 → 55934 | 830 → 830 |
| `MapDecode/n=50` | 178559 → 178313 | 11508 → 11508 | 218 → 218 |
| `MapGenericDecode/n=10` | 121161 → 122090 | 7917 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2269571 → 2283625 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 558405 → 551327 | 34951 → 34951 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9196 → 9200 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69312 → 69624 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 753651 → 753830 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19334 → 18930 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 166565 → 167095 | 4998 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2132129 → 2083199 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11877 → 11876 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 94489 → 94965 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 944054 → 946786 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2751 → 2757 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2706 → 2707 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 969 → 968 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1100 → 1101 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1673 → 1673 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 240965 → 240911 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2498414 → 2510064 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75653 → 75102 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1857 → 1862 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 514916 → 518289 | 40889 → 40891 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5181 → 5184 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1612 → 1611 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3880 → 3861 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3200 → 3192 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 40093 → 39874 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 29861 → 29960 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14799 → 14787 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2802 → 2803 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 565 → 571 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 430 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79973 → 79714 | 8250 → 8253 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80078 → 81371 | 8243 → 8252 | 201 → 201 |
| `UnionGenericDecode` | 16179 → 16347 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10192 → 10064 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2637 → 2670 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2522 → 2523 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12868 → 12959 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3778 → 3810 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12378 → 12348 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1510294 → 1512556 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66327 → 66274 | 36784 → 36784 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 103042 → 103461 | 25967 → 25967 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13350 → 13320 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53486 → 53102 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852275 → 852155 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53477 → 53228 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53560 → 53287 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1094 → 1095 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 864 → 861 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1278 → 1281 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1028 → 1023 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
