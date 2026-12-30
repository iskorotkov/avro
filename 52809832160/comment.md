## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `d8028bb` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2894 → 2877 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6729 → 6692 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48515 → 48351 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2668 → 2631 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4370 → 4349 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26048 → 26082 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2723 → 2728 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4683 → 4750 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28758 → 28708 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2969 → 2977 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5378 → 5389 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34980 → 34859 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3155 → 3147 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8436 → 8402 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70485 → 70601 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3447 → 3485 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11978 → 11995 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110902 → 110838 | 824 → 824 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2941 → 2929 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5423 → 5400 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34294 → 34270 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3308 → 3303 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8622 → 8567 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 73015 → 72902 | 834 → 834 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4295 → 4361 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20513 → 20525 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195494 → 195284 | 867 → 867 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4688 → 4684 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19906 → 19990 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181004 → 181361 | 9257 → 9257 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1646 → 1654 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3258 → 3258 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21886 → 21890 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1720 → 1723 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3922 → 3918 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28345 → 28409 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2041 → 2040 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7055 → 7032 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59570 → 59672 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1651 → 1655 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3263 → 3259 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21930 → 21879 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1722 → 1721 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3932 → 3925 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28420 → 28362 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2476 → 2492 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11254 → 11311 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101317 → 101201 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47889 → 48119 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67471 → 67080 | 4435 → 4435 | 8 → 8 |
| `DecodeReadBufSize/128` | 76666 → 76685 | 4184 → 4184 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66783 → 66708 | 7477 → 7477 | 7 → 7 |
| `DecodeReadBufSize/512` | 68682 → 68554 | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64004 → 64161 | 2636 → 2636 | 2 → 2 |
| `DecodeSlabSize/128` | 68790 → 68739 | 3210 → 3210 | 25 → 25 |
| `DecodeSlabSize/4096` | 63600 → 63710 | 2629 → 2629 | 0 → 0 |
| `DecodeSlabSize/512` | 64777 → 64856 | 2702 → 2702 | 5 → 5 |
| `EmbeddedPtrDecode` | 1336 → 1332 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1220 → 1224 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1331 → 1323 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1217 → 1215 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49139 → 49152 | 9 → 9 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49039 → 49156 | 11 → 11 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49001 → 49173 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49128 → 49094 | 8 → 8 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4887 → 4894 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36907 → 36839 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357748 → 358087 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1103 → 1098 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5315 → 5310 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1097 → 1102 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1193 → 1192 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5079 → 5030 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83147486 → 83153591 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2630539 → 2581612 | 802852 → 802852 | 2 → 2 |
| `LargeBlockDecode/map` | 85638376 → 85779284 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27955637 → 27941392 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40727 → 40851 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 794305 → 790275 | 55932 → 55931 | 830 → 830 |
| `MapDecode/n=50` | 177750 → 178445 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 120672 → 120282 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2287604 → 2261394 | 153075 → 153075 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 553584 → 552846 | 34949 → 34949 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9277 → 9198 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69217 → 69258 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754745 → 755216 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19268 → 19075 | 641 → 641 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 166798 → 167225 | 5000 → 5000 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2123531 → 2098795 | 99110 → 99110 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11900 → 11879 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 94960 → 94863 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 948298 → 945177 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2758 → 2760 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2701 → 2715 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 959 → 961 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1101 → 1106 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1675 → 1674 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241435 → 241570 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2512313 → 2478103 | 738870 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75122 → 74927 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1856 → 1853 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 518609 → 517567 | 40888 → 40890 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5196 → 5186 | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1606 → 1606 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3860 → 3855 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3196 → 3199 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39857 → 39796 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29505 → 29726 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 15001 → 14932 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2806 → 2810 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 568 → 567 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 426 → 430 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 78565 → 79548 | 8243 → 8242 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80464 → 80502 | 8252 → 8232 | 201 → 201 |
| `UnionGenericDecode` | 16074 → 15902 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10255 → 10268 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2606 → 2601 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2541 → 2529 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12861 → 12762 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3802 → 3766 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12292 → 12099 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1512849 → 1506039 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 67060 → 66337 | 36531 → 36531 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 105855 → 105176 | 24873 → 24873 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13366 → 13387 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53371 → 53327 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852886 → 853000 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53572 → 53153 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53068 → 53409 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1093 → 1094 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 857 → 861 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1282 → 1282 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1029 → 1028 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
