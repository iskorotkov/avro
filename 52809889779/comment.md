## Benchmark report

**No change in the work avro does or the memory it uses**

`9921cca` (base) vs `6c76a30` (head), 117 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2878 → 2882 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6697 → 6680 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48497 → 48457 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2674 → 2661 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4335 → 4341 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26209 → 26050 | 816 → 816 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2752 → 2699 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4656 → 4674 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28691 → 28711 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2983 → 2965 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5369 → 5401 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34904 → 34954 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3124 → 3158 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8464 → 8446 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70542 → 70663 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3490 → 3441 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11984 → 11976 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110999 → 110734 | 829 → 829 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2924 → 2963 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5417 → 5402 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34250 → 34305 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3317 → 3317 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8615 → 8624 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72834 → 72929 | 834 → 834 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4297 → 4323 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20552 → 20641 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195563 → 195687 | 880 → 880 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4645 → 4652 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 20048 → 19911 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181202 → 180935 | 9301 → 9301 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1643 → 1641 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3263 → 3289 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21894 → 21860 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1726 → 1726 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3927 → 3927 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28395 → 28351 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2037 → 2038 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7012 → 7055 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59420 → 59325 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1654 → 1646 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3259 → 3255 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21885 → 21906 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1722 → 1736 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3922 → 3922 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28448 → 28363 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2492 → 2480 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11230 → 11267 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101332 → 101176 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 66974 → 67139 | 4431 → 4431 | 8 → 8 |
| `DecodeReadBufSize/128` | 76894 → 76939 | 4191 → 4191 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66964 → 67002 | 7479 → 7479 | 7 → 7 |
| `DecodeReadBufSize/512` | 68530 → 68581 | 4020 → 4020 | 11 → 11 |
| `DecodeSlabSize/1024` | 63892 → 63991 | 2632 → 2632 | 2 → 2 |
| `DecodeSlabSize/128` | 68482 → 68258 | 3214 → 3214 | 25 → 25 |
| `DecodeSlabSize/4096` | 63780 → 63534 | 2632 → 2632 | 0 → 0 |
| `DecodeSlabSize/512` | 64680 → 64610 | 2705 → 2705 | 5 → 5 |
| `EmbeddedPtrDecode` | 1340 → 1336 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1223 → 1215 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1323 → 1329 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1213 → 1217 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49083 → 49137 | 6 → 6 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49130 → 49148 | 16 → 16 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49053 → 49153 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49131 → 49093 | 11 → 11 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4876 → 4888 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36894 → 36987 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357222 → 357240 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1096 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5327 → 5338 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1104 → 1098 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1197 → 1184 | 17 → 17 | 2 → 2 |
| `LargeBlockDecode/generic_array` | 83133481 → 83213505 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2594373 → 2586432 | 802850 → 802850 | 2 → 2 |
| `LargeBlockDecode/map` | 85666554 → 85831068 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27936368 → 27923049 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40861 → 40710 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 791405 → 788762 | 55942 → 55942 | 830 → 830 |
| `MapDecode/n=50` | 179698 → 177994 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 120659 → 119940 | 7919 → 7919 | 176 → 176 |
| `MapGenericDecode/n=200` | 2315097 → 2273365 | 153074 → 153074 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 551558 → 553211 | 34952 → 34952 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9252 → 9134 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69495 → 69442 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 752951 → 759472 | 14362 → 14362 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18843 → 18810 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 170115 → 169389 | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2142997 → 2133803 | 99115 → 99115 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11800 → 11823 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95026 → 94941 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 954097 → 951061 | 24794 → 24794 | 4 → 4 |
| `NullableUnionPtrDecode` | 963 → 964 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1102 → 1104 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1670 → 1676 | 9 → 9 | 0 → 0 |
| `RecursiveReadNext` | 2546011 → 2458750 | 738870 → 738870 | 4398 → 4398 |
| `RecursiveRecordDecode` | 74983 → 75940 | 1600 → 1600 | 100 → 100 |
| `SkipRecursiveUnionDecode` | 5186 → 5174 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1605 → 1606 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3864 → 3860 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3204 → 3193 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39696 → 39664 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 4933 → 4948 | 80 → 80 | 3 → 3 |
| `SuperheroReadNext` | 15055 → 14797 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2809 → 2801 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79719 → 79809 | 8239 → 8242 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80056 → 80729 | 8252 → 8250 | 201 → 201 |
| `ocf/DeflateEncode` | 1507143 → 1506681 | 9526 → 9526 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66556 → 66074 | 37126 → 37126 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 105342 → 104104 | 24726 → 24726 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13387 → 13419 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53340 → 53316 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852603 → 850976 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53244 → 53300 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53299 → 53249 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1099 → 1091 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 853 → 857 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1275 → 1280 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1025 → 1023 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
