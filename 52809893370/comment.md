## Benchmark report

**No change in the work avro does or the memory it uses**

`ddf0165` (base) vs `d8028bb` (head), 133 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2915 → 2932 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6675 → 6696 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48437 → 48391 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2647 → 2674 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4357 → 4348 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 25974 → 26060 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2701 → 2694 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4683 → 4722 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28601 → 28750 | 823 → 823 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2984 → 2959 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5382 → 5419 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34990 → 34966 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3179 → 3162 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8422 → 8402 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70478 → 70557 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3517 → 3458 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12021 → 12016 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110793 → 110721 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2934 → 2943 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5420 → 5392 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34334 → 34273 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3320 → 3313 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8576 → 8596 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 73016 → 72802 | 835 → 835 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4309 → 4299 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20523 → 20485 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195357 → 195412 | 875 → 875 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4624 → 4600 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19978 → 19950 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181110 → 181021 | 9221 → 9221 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1653 → 1645 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3251 → 3259 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21890 → 21847 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1727 → 1720 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3931 → 3931 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28322 → 28416 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2049 → 2051 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7035 → 7090 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59608 → 59342 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1648 → 1648 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3271 → 3268 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21907 → 21858 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1727 → 1728 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3946 → 3954 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28485 → 28472 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2481 → 2477 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11252 → 11270 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101327 → 101121 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47874 → 47972 | 3860 → 3860 | 70 → 70 |
| `DecodeReadBufSize/1024` | 66845 → 67201 | 4431 → 4431 | 8 → 8 |
| `DecodeReadBufSize/128` | 76628 → 76634 | 4184 → 4184 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66770 → 66656 | 7480 → 7480 | 7 → 7 |
| `DecodeReadBufSize/512` | 68138 → 68388 | 4022 → 4022 | 11 → 11 |
| `DecodeSlabSize/1024` | 64061 → 64113 | 2632 → 2632 | 2 → 2 |
| `DecodeSlabSize/128` | 68612 → 68715 | 3211 → 3211 | 25 → 25 |
| `DecodeSlabSize/4096` | 63545 → 63651 | 2635 → 2635 | 0 → 0 |
| `DecodeSlabSize/512` | 64677 → 64825 | 2707 → 2707 | 5 → 5 |
| `EmbeddedPtrDecode` | 1334 → 1335 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1217 → 1226 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1326 → 1334 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1220 → 1212 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49071 → 49066 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49003 → 49075 | 11 → 11 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 48933 → 49144 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49121 → 49091 | 14 → 14 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4907 → 4876 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36908 → 36820 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 355531 → 358102 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1101 → 1108 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5333 → 5314 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1100 → 1099 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1191 → 1186 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5050 → 5055 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83095260 → 83174175 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2572589 → 2598955 | 802853 → 802853 | 2 → 2 |
| `LargeBlockDecode/map` | 85583179 → 85523494 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27958224 → 27936994 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40869 → 40905 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 796600 → 791939 | 55946 → 55946 | 830 → 830 |
| `MapDecode/n=50` | 178259 → 178127 | 11509 → 11509 | 218 → 218 |
| `MapGenericDecode/n=10` | 121071 → 121375 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2288326 → 2269182 | 153068 → 153068 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 553179 → 552767 | 34947 → 34947 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9196 → 9217 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69172 → 68882 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754818 → 752520 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19258 → 19286 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 166261 → 169555 | 4999 → 4999 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2137659 → 2156946 | 99124 → 99124 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11808 → 11781 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 94990 → 95372 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 945068 → 946896 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2764 → 2773 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2707 → 2715 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 968 → 963 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1101 → 1103 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1671 → 1675 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241025 → 241753 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2534066 → 2528343 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 74695 → 74954 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1852 → 1851 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 515448 → 515048 | 40893 → 40899 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5213 → 5160 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1611 → 1605 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3857 → 3870 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3197 → 3196 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39873 → 39713 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29698 → 30005 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14942 → 14774 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2803 → 2810 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 567 → 566 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 429 → 429 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79883 → 79258 | 8230 → 8241 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80488 → 79693 | 8241 → 8240 | 201 → 201 |
| `UnionGenericDecode` | 16235 → 16551 | 1278 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10092 → 10172 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2690 → 2714 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2518 → 2546 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12906 → 12948 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3753 → 3774 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12301 → 12345 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1510100 → 1513311 | 9522 → 9522 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66785 → 65885 | 36380 → 36380 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 102846 → 102580 | 28684 → 28684 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13378 → 13401 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53075 → 53318 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 854341 → 848454 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53430 → 53393 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53155 → 53338 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1095 → 1097 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 853 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1287 → 1283 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1021 → 1024 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
