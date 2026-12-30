## Benchmark report

**Of 109 benchmarks, 38 do more work (up to +31.9%), 2 do less work (up to -7.1%), 36 use more memory (up to +16.1%), 2 make more allocations (up to +1.0%)**

`d448ba2` (base) vs `baf1754` (head), 109 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2544 → 2880 **+13.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6287 → 6697 **+6.5%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 45779 → 48496 **+5.9%** | 698 → 810 **+16.0%** | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2324 → 2643 **+13.7%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 3938 → 4339 **+10.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 23312 → 26091 **+11.9%** | 701 → 813 **+16.0%** | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2345 → 2703 **+15.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4282 → 4671 **+9.1%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 25924 → 28643 **+10.5%** | 703 → 815 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2648 → 2976 **+12.4%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 4987 → 5380 **+7.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 32193 → 34916 **+8.5%** | 699 → 811 **+16.0%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 2810 → 3139 **+11.7%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8018 → 8411 **+4.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 67834 → 70616 **+4.1%** | 705 → 817 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3129 → 3459 **+10.5%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11603 → 12004 **+3.5%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 108113 → 110858 | 712 → 824 **+15.7%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2896 → 2922 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5341 → 5375 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 32902 → 34322 **+4.3%** | 703 → 815 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 2944 → 3303 **+12.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8153 → 8584 **+5.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 68225 → 72840 **+6.8%** | 709 → 821 **+15.8%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 3913 → 4294 **+9.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 19773 → 20551 **+3.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 186768 → 195382 **+4.6%** | 752 → 864 **+14.9%** | 4 → 4 |
| `ArrayDecode_String/n=10` | 4484 → 4676 **+4.3%** | 1720 → 1832 **+6.5%** | 5 → 5 |
| `ArrayDecode_String/n=100` | 21239 → 19990 **-5.9%** | 1728 → 1840 **+6.5%** | 6 → 6 |
| `ArrayDecode_String/n=1000` | 194932 → 181057 **-7.1%** | 9139 → 9251 **+1.2%** | 27 → 27 |
| `DecodeReadBufSize/1024` | 66927 → 66967 | 4319 → 4431 **+2.6%** | 8 → 8 |
| `DecodeReadBufSize/128` | 75694 → 76324 | 4068 → 4181 **+2.8%** | 28 → 28 |
| `DecodeReadBufSize/4096` | 66604 → 67013 | 7364 → 7476 **+1.5%** | 7 → 7 |
| `DecodeReadBufSize/512` | 68041 → 68399 | 3903 → 4015 **+2.9%** | 11 → 11 |
| `MapTextMarshalerEncode/10` | 8732 → 9234 **+5.7%** | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 64874 → 69211 **+6.7%** | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 709994 → 754822 **+6.3%** | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 17095 → 18643 **+9.1%** | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 149882 → 166593 **+11.1%** | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 1896228 → 2104106 **+11.0%** | 99123 → 99123 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11205 → 11819 **+5.5%** | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 89326 → 94893 **+6.2%** | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 889334 → 947584 **+6.5%** | 24793 → 24793 | 4 → 4 |
| `NullableUnionPtrDecode` | 903 → 965 **+6.8%** | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1014 → 1100 **+8.6%** | 5 → 5 | 0 → 0 |
| `SkipRecursiveUnionDecode` | 3926 → 5180 **+31.9%** | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3558 → 3861 **+8.5%** | 47 → 47 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79381 → 80187 | 8014 → 8235 **+2.8%** | 199 → 201 **+1.0%** |
| `UnionConverterEncoderBuild/32` | 80003 → 80069 | 8016 → 8251 **+2.9%** | 199 → 201 **+1.0%** |

New, nothing to compare with: `LargeBlockDecode/generic_array`, `LargeBlockDecode/long_array`, `LargeBlockDecode/map`, `LargeBlockDecode/record_array`, `RecursiveReadNext`, `RecursiveRecordDecode`, `SuperheroReadNext`.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2544 → 2880 **+13.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6287 → 6697 **+6.5%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 45779 → 48496 **+5.9%** | 698 → 810 **+16.0%** | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2324 → 2643 **+13.7%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 3938 → 4339 **+10.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 23312 → 26091 **+11.9%** | 701 → 813 **+16.0%** | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2345 → 2703 **+15.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4282 → 4671 **+9.1%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 25924 → 28643 **+10.5%** | 703 → 815 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2648 → 2976 **+12.4%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 4987 → 5380 **+7.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 32193 → 34916 **+8.5%** | 699 → 811 **+16.0%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 2810 → 3139 **+11.7%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8018 → 8411 **+4.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 67834 → 70616 **+4.1%** | 705 → 817 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3129 → 3459 **+10.5%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11603 → 12004 **+3.5%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 108113 → 110858 | 712 → 824 **+15.7%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2896 → 2922 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5341 → 5375 | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 32902 → 34322 **+4.3%** | 703 → 815 **+15.9%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 2944 → 3303 **+12.2%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8153 → 8584 **+5.3%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 68225 → 72840 **+6.8%** | 709 → 821 **+15.8%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 3913 → 4294 **+9.8%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 19773 → 20551 **+3.9%** | 696 → 808 **+16.1%** | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 186768 → 195382 **+4.6%** | 752 → 864 **+14.9%** | 4 → 4 |
| `ArrayDecode_String/n=10` | 4484 → 4676 **+4.3%** | 1720 → 1832 **+6.5%** | 5 → 5 |
| `ArrayDecode_String/n=100` | 21239 → 19990 **-5.9%** | 1728 → 1840 **+6.5%** | 6 → 6 |
| `ArrayDecode_String/n=1000` | 194932 → 181057 **-7.1%** | 9139 → 9251 **+1.2%** | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1651 → 1644 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3264 → 3261 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21942 → 21853 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1726 → 1718 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3916 → 3916 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28485 → 28381 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2039 → 2042 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7070 → 7039 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59441 → 59316 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1650 → 1648 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3259 → 3266 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21932 → 21887 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1718 → 1720 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3926 → 3915 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28421 → 28380 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2480 → 2484 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11279 → 11311 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101119 → 101261 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 66927 → 66967 | 4319 → 4431 **+2.6%** | 8 → 8 |
| `DecodeReadBufSize/128` | 75694 → 76324 | 4068 → 4181 **+2.8%** | 28 → 28 |
| `DecodeReadBufSize/4096` | 66604 → 67013 | 7364 → 7476 **+1.5%** | 7 → 7 |
| `DecodeReadBufSize/512` | 68041 → 68399 | 3903 → 4015 **+2.9%** | 11 → 11 |
| `DecodeSlabSize/1024` | 63861 → 63905 | 2631 → 2632 | 2 → 2 |
| `DecodeSlabSize/128` | 68334 → 68584 | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63601 → 63709 | 2628 → 2629 | 0 → 0 |
| `DecodeSlabSize/512` | 64537 → 64792 | 2701 → 2701 | 5 → 5 |
| `EmbeddedPtrDecode` | 1334 → 1336 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1211 → 1221 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1325 → 1332 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1206 → 1219 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 47994 → 49072 | 7 → 6 | 0 → 0 |
| `EncodeWriteBufSize/128` | 48004 → 49101 | 10 → 10 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 47968 → 49108 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 47971 → 49061 | 7 → 7 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4893 → 4902 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36872 → 36752 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 358764 → 357870 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1102 → 1096 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5299 → 5307 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1103 → 1095 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1197 → 1190 | 17 → 17 | 2 → 2 |
| `MapDecode/n=10` | 39698 → 40771 | 2782 → 2782 | 56 → 56 |
| `MapDecode/n=200` | 768017 → 789474 | 55940 → 55940 | 830 → 830 |
| `MapDecode/n=50` | 174601 → 178064 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 119438 → 120507 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2247965 → 2268492 | 153061 → 153061 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 546022 → 551530 | 34950 → 34950 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 8732 → 9234 **+5.7%** | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 64874 → 69211 **+6.7%** | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 709994 → 754822 **+6.3%** | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 17095 → 18643 **+9.1%** | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 149882 → 166593 **+11.1%** | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 1896228 → 2104106 **+11.0%** | 99123 → 99123 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11205 → 11819 **+5.5%** | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 89326 → 94893 **+6.2%** | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 889334 → 947584 **+6.5%** | 24793 → 24793 | 4 → 4 |
| `NullableUnionPtrDecode` | 903 → 965 **+6.8%** | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1014 → 1100 **+8.6%** | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1641 → 1672 | 9 → 9 | 0 → 0 |
| `SkipRecursiveUnionDecode` | 3926 → 5180 **+31.9%** | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1575 → 1609 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3558 → 3861 **+8.5%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3151 → 3198 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 38869 → 39608 | 2041 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 4843 → 4936 | 80 → 80 | 3 → 3 |
| `SuperheroWriteFlush` | 2754 → 2803 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79381 → 80187 | 8014 → 8235 **+2.8%** | 199 → 201 **+1.0%** |
| `UnionConverterEncoderBuild/32` | 80003 → 80069 | 8016 → 8251 **+2.9%** | 199 → 201 **+1.0%** |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 67709 → 67724 | 37021 → 37021 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 101319 → 101534 | 22310 → 22310 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13342 → 13374 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53269 → 53319 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 855461 → 850311 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53082 → 53458 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53424 → 53063 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1092 → 1097 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 858 → 860 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1270 → 1280 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1025 → 1026 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
