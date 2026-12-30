## Benchmark report

**Of 133 benchmarks, 16 do more work (up to +9.3%)**

`ddf0165` (base) vs `3828736` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `DecodeReadBufSize/1024` | 67050 → 71133 **+6.1%** | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76599 → 80611 **+5.2%** | 4180 → 4180 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66847 → 70963 **+6.2%** | 7478 → 7478 | 7 → 7 |
| `DecodeReadBufSize/512` | 68700 → 72608 **+5.7%** | 4018 → 4018 | 11 → 11 |
| `DecodeSlabSize/1024` | 64033 → 68181 **+6.5%** | 2634 → 2634 | 2 → 2 |
| `DecodeSlabSize/128` | 68601 → 72575 **+5.8%** | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63734 → 67714 **+6.2%** | 2630 → 2630 | 0 → 0 |
| `DecodeSlabSize/512` | 64573 → 68736 **+6.4%** | 2704 → 2703 | 5 → 5 |
| `EncodeWriteBufSize/1024` | 49070 → 53642 **+9.3%** | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49118 → 53634 **+9.2%** | 9 → 9 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49121 → 53655 **+9.2%** | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49103 → 53665 **+9.3%** | 9 → 9 | 0 → 0 |
| `LargeBlockDecode/record_array` | 27904391 → 29450687 **+5.5%** | 2400300 → 2400300 | 2 → 2 |
| `SuperheroDecode` | 3861 → 4031 **+4.4%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3198 → 3396 **+6.2%** | 112 → 112 | 1 → 1 |
| `SuperheroWriteFlush` | 2800 → 2990 **+6.8%** | 0 → 0 | 0 → 0 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2931 → 2882 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6699 → 6687 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48460 → 48356 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2659 → 2676 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4324 → 4327 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26065 → 26095 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2685 → 2720 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4691 → 4661 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28760 → 28775 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2964 → 2985 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5381 → 5387 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34884 → 34901 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3174 → 3122 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8436 → 8386 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70513 → 70577 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3475 → 3448 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11998 → 11984 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110641 → 110824 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2931 → 2926 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5403 → 5403 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34314 → 34339 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3313 → 3333 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8570 → 8575 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72757 → 72851 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4295 → 4309 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20546 → 20543 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195260 → 195581 | 863 → 863 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4643 → 4602 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19953 → 20004 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180743 → 181694 | 9237 → 9237 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1651 → 1649 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3266 → 3264 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21878 → 21882 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1724 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3921 → 3924 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28433 → 28446 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2042 → 2041 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7047 → 7020 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59551 → 59452 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1658 → 1643 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3267 → 3265 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21952 → 21849 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1720 → 1725 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3915 → 3921 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28292 → 28392 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2478 → 2484 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11237 → 11250 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101522 → 101338 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47861 → 47869 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67050 → 71133 **+6.1%** | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76599 → 80611 **+5.2%** | 4180 → 4180 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66847 → 70963 **+6.2%** | 7478 → 7478 | 7 → 7 |
| `DecodeReadBufSize/512` | 68700 → 72608 **+5.7%** | 4018 → 4018 | 11 → 11 |
| `DecodeSlabSize/1024` | 64033 → 68181 **+6.5%** | 2634 → 2634 | 2 → 2 |
| `DecodeSlabSize/128` | 68601 → 72575 **+5.8%** | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63734 → 67714 **+6.2%** | 2630 → 2630 | 0 → 0 |
| `DecodeSlabSize/512` | 64573 → 68736 **+6.4%** | 2704 → 2703 | 5 → 5 |
| `EmbeddedPtrDecode` | 1336 → 1363 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1223 → 1255 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1328 → 1357 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1217 → 1252 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49070 → 53642 **+9.3%** | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49118 → 53634 **+9.2%** | 9 → 9 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49121 → 53655 **+9.2%** | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49103 → 53665 **+9.3%** | 9 → 9 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4900 → 4917 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36835 → 36939 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357287 → 355994 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1095 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5321 → 5305 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1099 → 1100 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1190 → 1180 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5044 → 5055 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83175090 → 83106315 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2595315 → 2580243 | 802851 → 802851 | 2 → 2 |
| `LargeBlockDecode/map` | 85708246 → 85695366 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27904391 → 29450687 **+5.5%** | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40881 → 41151 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 793867 → 797158 | 55936 → 55936 | 830 → 830 |
| `MapDecode/n=50` | 176924 → 179227 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 120632 → 122091 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2274910 → 2280150 | 153056 → 153056 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 554377 → 555057 | 34953 → 34953 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9105 → 9248 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69307 → 69151 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 756762 → 751857 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19120 → 18902 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 166376 → 166098 | 4999 → 4999 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2096702 → 2077856 | 99135 → 99135 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11811 → 11800 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95273 → 95140 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 944070 → 947000 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2751 → 2762 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2710 → 2714 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 966 → 963 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1097 → 1099 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1672 → 1721 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241236 → 247049 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2388584 → 2543294 | 738868 → 738868 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75191 → 76742 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1855 → 1885 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 518174 → 516664 | 40891 → 40894 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5182 → 5195 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1608 → 1623 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3861 → 4031 **+4.4%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3198 → 3396 **+6.2%** | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 40049 → 40132 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29800 → 29340 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14777 → 14978 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2800 → 2990 **+6.8%** | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 569 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79438 → 78985 | 8235 → 8245 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80677 → 79993 | 8244 → 8239 | 201 → 201 |
| `UnionGenericDecode` | 16127 → 16038 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10057 → 10116 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2622 → 2615 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2528 → 2566 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12886 → 12854 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3783 → 3806 | 110 → 110 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12230 → 12341 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1512233 → 1505234 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 65739 → 65707 | 35524 → 35524 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104760 → 105033 | 24222 → 24222 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13376 → 13462 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53326 → 53336 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852729 → 852766 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53365 → 53364 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53437 → 53336 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1093 → 1113 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 859 → 862 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1277 → 1296 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1026 → 1030 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
