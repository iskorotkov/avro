## Benchmark report

**No change in the work avro does or the memory it uses**

`9921cca` (base) vs `6c76a30` (head), 117 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2896 → 2855 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6687 → 6675 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48390 → 48544 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2644 → 2648 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4345 → 4327 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26134 → 26074 | 816 → 816 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2717 → 2705 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4672 → 4662 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28782 → 28651 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 3004 → 2978 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5382 → 5412 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34877 → 34861 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3181 → 3146 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8403 → 8426 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70470 → 70815 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3484 → 3470 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12020 → 12005 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110893 → 111013 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2936 → 2967 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5388 → 5405 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34339 → 34298 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3314 → 3331 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8589 → 8576 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 73030 → 72917 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4307 → 4360 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20505 → 20500 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195351 → 195473 | 878 → 878 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4684 → 4662 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19923 → 19996 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180951 → 181386 | 9274 → 9274 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1648 → 1643 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3263 → 3259 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21871 → 21933 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1717 → 1732 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3940 → 3926 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28413 → 28343 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2042 → 2040 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7060 → 7076 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59582 → 59381 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1650 → 1646 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3258 → 3260 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21883 → 21860 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1721 → 1723 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3926 → 3917 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28429 → 28442 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2476 → 2478 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11266 → 11332 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101356 → 101192 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 67302 → 67130 | 4435 → 4435 | 8 → 8 |
| `DecodeReadBufSize/128` | 76228 → 76243 | 4185 → 4185 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66737 → 66686 | 7480 → 7480 | 7 → 7 |
| `DecodeReadBufSize/512` | 68476 → 68449 | 4018 → 4018 | 11 → 11 |
| `DecodeSlabSize/1024` | 63957 → 64111 | 2635 → 2635 | 2 → 2 |
| `DecodeSlabSize/128` | 68506 → 68520 | 3211 → 3211 | 25 → 25 |
| `DecodeSlabSize/4096` | 63713 → 63648 | 2632 → 2632 | 0 → 0 |
| `DecodeSlabSize/512` | 64500 → 64634 | 2702 → 2702 | 5 → 5 |
| `EmbeddedPtrDecode` | 1334 → 1335 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1219 → 1217 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1329 → 1329 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1217 → 1215 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49079 → 49034 | 9 → 9 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49054 → 48958 | 13 → 13 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49099 → 49163 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49054 → 49149 | 8 → 8 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4918 → 4907 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36669 → 36867 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356720 → 356159 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1102 → 1097 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5302 → 5306 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1101 → 1100 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1193 → 1189 | 17 → 17 | 2 → 2 |
| `LargeBlockDecode/generic_array` | 83174752 → 83174596 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2594590 → 2597147 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85735241 → 85626296 | 4784922 → 4784922 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27904680 → 27874732 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40927 → 40877 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 793761 → 790928 | 55935 → 55935 | 830 → 830 |
| `MapDecode/n=50` | 178514 → 177675 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 122517 → 120324 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2273351 → 2278094 | 153067 → 153067 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 554402 → 549701 | 34951 → 34951 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9251 → 9167 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69504 → 69363 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 753850 → 754445 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19026 → 19367 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 169620 → 169613 | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2103075 → 2103612 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11885 → 11817 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95433 → 95095 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 944883 → 943283 | 24794 → 24794 | 4 → 4 |
| `NullableUnionPtrDecode` | 974 → 968 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1098 → 1100 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1676 → 1671 | 9 → 9 | 0 → 0 |
| `RecursiveReadNext` | 2490562 → 2487474 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75101 → 75439 | 1600 → 1600 | 100 → 100 |
| `SkipRecursiveUnionDecode` | 5189 → 5170 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1603 → 1611 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3852 → 3864 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3217 → 3191 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39754 → 39665 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 4966 → 4926 | 80 → 80 | 3 → 3 |
| `SuperheroReadNext` | 14873 → 14784 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2819 → 2802 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 80058 → 79563 | 8253 → 8257 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 81159 → 80971 | 8238 → 8240 | 201 → 201 |
| `ocf/DeflateEncode` | 1511929 → 1507648 | 9524 → 9524 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66666 → 66255 | 36940 → 36940 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104397 → 104729 | 23239 → 23239 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13387 → 13377 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53445 → 53344 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 848658 → 852419 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53500 → 53164 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53314 → 53327 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1094 → 1093 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 861 → 860 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1279 → 1279 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1024 → 1025 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
