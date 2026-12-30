## Benchmark report

**Of 109 benchmarks, 39 do more work (up to +31.9%), 2 do less work (up to -7.3%), 36 use more memory (up to +16.1%), 2 allocate more objects (up to +1.0%)**

`d448ba2` (base) vs `baf1754` (head), 109 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2542 → 2894 **+13.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6298 → 6696 **+6.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 45769 → 48449 **+5.9%** | 697 → 809 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2313 → 2655 **+14.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 3946 → 4334 **+9.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 23361 → 26047 **+11.5%** | 701 → 813 **+16.0%** | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2338 → 2696 **+15.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4280 → 4673 **+9.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 25916 → 28674 **+10.6%** | 704 → 816 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2643 → 2981 **+12.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 4991 → 5379 **+7.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 32192 → 34890 **+8.4%** | 700 → 812 **+16.0%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 2824 → 3151 **+11.6%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8023 → 8408 **+4.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 67772 → 70563 **+4.1%** | 702 → 814 **+16.0%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3126 → 3465 **+10.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11612 → 11994 **+3.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 108164 → 110847 | 711 → 823 **+15.8%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2919 → 2929 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5308 → 5402 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 32903 → 34305 **+4.3%** | 703 → 815 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 2943 → 3327 **+13.0%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8148 → 8575 **+5.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 68203 → 72843 **+6.8%** | 716 → 828 **+15.6%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 3921 → 4287 **+9.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 19786 → 20536 **+3.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 186386 → 195385 **+4.8%** | 734 → 846 **+15.3%** | 4 → 4 |
| `ArrayDecode_String/n=10` | 4475 → 4674 **+4.5%** | 1720 → 1832 **+6.5%** | 5 → 5 |
| `ArrayDecode_String/n=100` | 21271 → 20011 **-5.9%** | 1728 → 1840 **+6.5%** | 6 → 6 |
| `ArrayDecode_String/n=1000` | 195009 → 180749 **-7.3%** | 9146 → 9258 **+1.2%** | 27 → 27 |
| `DecodeReadBufSize/1024` | 66934 → 66969 | 4320 → 4432 **+2.6%** | 8 → 8 |
| `DecodeReadBufSize/128` | 75483 → 76514 | 4070 → 4183 **+2.8%** | 28 → 28 |
| `DecodeReadBufSize/4096` | 66625 → 66727 | 7361 → 7473 **+1.5%** | 7 → 7 |
| `DecodeReadBufSize/512` | 68202 → 68626 | 3906 → 4019 **+2.9%** | 11 → 11 |
| `MapDecode/n=10` | 39586 → 40805 **+3.1%** | 2782 → 2782 | 56 → 56 |
| `MapTextMarshalerEncode/10` | 8737 → 9136 **+4.6%** | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 64617 → 69295 **+7.2%** | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 709967 → 755730 **+6.4%** | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 17041 → 18778 **+10.2%** | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 149887 → 167696 **+11.9%** | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 1889647 → 2100923 **+11.2%** | 99102 → 99102 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11223 → 11790 **+5.0%** | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 89124 → 94993 **+6.6%** | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 889987 → 947098 **+6.4%** | 24793 → 24793 | 4 → 4 |
| `NullableUnionPtrDecode` | 904 → 965 **+6.8%** | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1013 → 1104 **+8.9%** | 5 → 5 | 0 → 0 |
| `SkipRecursiveUnionDecode` | 3924 → 5178 **+31.9%** | 1 → 1 | 0 → 0 |
| `SuperheroDecode` | 3560 → 3868 **+8.6%** | 47 → 47 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 78739 → 79533 | 8019 → 8226 **+2.6%** | 199 → 201 **+1.0%** |
| `UnionConverterEncoderBuild/32` | 79317 → 80518 | 8020 → 8242 **+2.8%** | 199 → 201 **+1.0%** |

New, nothing to compare with: `LargeBlockDecode/generic_array`, `LargeBlockDecode/long_array`, `LargeBlockDecode/map`, `LargeBlockDecode/record_array`, `RecursiveReadNext`, `RecursiveRecordDecode`, `SuperheroReadNext`.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2542 → 2894 **+13.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6298 → 6696 **+6.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 45769 → 48449 **+5.9%** | 697 → 809 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2313 → 2655 **+14.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 3946 → 4334 **+9.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 23361 → 26047 **+11.5%** | 701 → 813 **+16.0%** | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2338 → 2696 **+15.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4280 → 4673 **+9.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 25916 → 28674 **+10.6%** | 704 → 816 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2643 → 2981 **+12.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 4991 → 5379 **+7.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 32192 → 34890 **+8.4%** | 700 → 812 **+16.0%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 2824 → 3151 **+11.6%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8023 → 8408 **+4.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 67772 → 70563 **+4.1%** | 702 → 814 **+16.0%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3126 → 3465 **+10.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11612 → 11994 **+3.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 108164 → 110847 | 711 → 823 **+15.8%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2919 → 2929 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5308 → 5402 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 32903 → 34305 **+4.3%** | 703 → 815 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 2943 → 3327 **+13.0%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8148 → 8575 **+5.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 68203 → 72843 **+6.8%** | 716 → 828 **+15.6%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 3921 → 4287 **+9.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 19786 → 20536 **+3.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 186386 → 195385 **+4.8%** | 734 → 846 **+15.3%** | 4 → 4 |
| `ArrayDecode_String/n=10` | 4475 → 4674 **+4.5%** | 1720 → 1832 **+6.5%** | 5 → 5 |
| `ArrayDecode_String/n=100` | 21271 → 20011 **-5.9%** | 1728 → 1840 **+6.5%** | 6 → 6 |
| `ArrayDecode_String/n=1000` | 195009 → 180749 **-7.3%** | 9146 → 9258 **+1.2%** | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1647 → 1641 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3263 → 3258 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21915 → 21866 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1731 → 1726 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3923 → 3916 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28419 → 28373 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2042 → 2043 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7029 → 7049 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59401 → 59412 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1654 → 1657 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3266 → 3262 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21895 → 21871 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1722 → 1725 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3923 → 3919 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28370 → 28373 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2486 → 2489 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11218 → 11288 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101456 → 101237 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 66934 → 66969 | 4320 → 4432 **+2.6%** | 8 → 8 |
| `DecodeReadBufSize/128` | 75483 → 76514 | 4070 → 4183 **+2.8%** | 28 → 28 |
| `DecodeReadBufSize/4096` | 66625 → 66727 | 7361 → 7473 **+1.5%** | 7 → 7 |
| `DecodeReadBufSize/512` | 68202 → 68626 | 3906 → 4019 **+2.9%** | 11 → 11 |
| `DecodeSlabSize/1024` | 63988 → 63949 | 2632 → 2633 | 2 → 2 |
| `DecodeSlabSize/128` | 68512 → 68538 | 3209 → 3209 | 25 → 25 |
| `DecodeSlabSize/4096` | 63610 → 63729 | 2625 → 2625 | 0 → 0 |
| `DecodeSlabSize/512` | 64515 → 64645 | 2703 → 2704 | 5 → 5 |
| `EmbeddedPtrDecode` | 1336 → 1337 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1214 → 1226 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1325 → 1327 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1209 → 1216 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 47989 → 49097 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/128` | 47945 → 49075 | 11 → 11 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 47916 → 49075 | 1 → 1 | 0 → 0 |
| `EncodeWriteBufSize/512` | 47994 → 49090 | 10 → 10 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4896 → 4882 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36940 → 36771 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 358313 → 356840 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1101 → 1103 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5307 → 5328 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1102 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1188 → 1192 | 17 → 17 | 2 → 2 |
| `MapDecode/n=10` | 39586 → 40805 **+3.1%** | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 770586 → 790590 | 55940 → 55940 | 830 → 830 |
| `MapDecode/n=50` | 173661 → 177794 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 119302 → 120596 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2244528 → 2277519 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 545791 → 550489 | 34953 → 34953 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 8737 → 9136 **+4.6%** | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 64617 → 69295 **+7.2%** | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 709967 → 755730 **+6.4%** | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 17041 → 18778 **+10.2%** | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 149887 → 167696 **+11.9%** | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 1889647 → 2100923 **+11.2%** | 99102 → 99102 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11223 → 11790 **+5.0%** | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 89124 → 94993 **+6.6%** | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 889987 → 947098 **+6.4%** | 24793 → 24793 | 4 → 4 |
| `NullableUnionPtrDecode` | 904 → 965 **+6.8%** | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1013 → 1104 **+8.9%** | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1637 → 1665 | 9 → 9 | 0 → 0 |
| `SkipRecursiveUnionDecode` | 3924 → 5178 **+31.9%** | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1574 → 1607 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3560 → 3868 **+8.6%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3154 → 3187 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 38991 → 39787 | 2042 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 4829 → 4939 | 80 → 80 | 3 → 3 |
| `SuperheroWriteFlush` | 2754 → 2805 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 78739 → 79533 | 8019 → 8226 **+2.6%** | 199 → 201 **+1.0%** |
| `UnionConverterEncoderBuild/32` | 79317 → 80518 | 8020 → 8242 **+2.8%** | 199 → 201 **+1.0%** |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66373 → 67316 | 35209 → 35209 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 101665 → 101614 | 23872 → 23872 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13382 → 13387 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53253 → 53487 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 854518 → 849476 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53245 → 53064 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53445 → 53196 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1087 → 1096 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 859 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1275 → 1279 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1025 → 1035 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
