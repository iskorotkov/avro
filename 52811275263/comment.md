## Benchmark report

**Of 133 benchmarks, 17 do more work (up to +9.3%)**

`ddf0165` (base) vs `3828736` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `DecodeReadBufSize/1024` | 67191 → 71161 **+5.9%** | 4434 → 4434 | 8 → 8 |
| `DecodeReadBufSize/128` | 76544 → 80576 **+5.3%** | 4181 → 4181 | 28 → 28 |
| `DecodeReadBufSize/4096` | 67078 → 70862 **+5.6%** | 7480 → 7480 | 7 → 7 |
| `DecodeReadBufSize/512` | 68482 → 72561 **+6.0%** | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64000 → 68087 **+6.4%** | 2635 → 2635 | 2 → 2 |
| `DecodeSlabSize/128` | 68498 → 72521 **+5.9%** | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63736 → 67707 **+6.2%** | 2633 → 2633 | 0 → 0 |
| `DecodeSlabSize/512` | 64684 → 68641 **+6.1%** | 2703 → 2703 | 5 → 5 |
| `EmbeddedValEncode` | 1214 → 1253 **+3.2%** | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49119 → 53647 **+9.2%** | 10 → 10 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49055 → 53599 **+9.3%** | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49145 → 53701 **+9.3%** | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49098 → 53654 **+9.3%** | 8 → 8 | 0 → 0 |
| `LargeBlockDecode/record_array` | 27892380 → 29466091 **+5.6%** | 2400300 → 2400300 | 2 → 2 |
| `SuperheroDecode` | 3862 → 4034 **+4.5%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3195 → 3389 **+6.1%** | 112 → 112 | 1 → 1 |
| `SuperheroWriteFlush` | 2798 → 2989 **+6.8%** | 0 → 0 | 0 → 0 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2870 → 2906 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6709 → 6677 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48481 → 48453 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2674 → 2681 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4324 → 4331 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26048 → 26086 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2707 → 2704 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4683 → 4657 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28673 → 28840 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2971 → 2980 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5413 → 5404 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34963 → 34975 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3168 → 3150 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8399 → 8419 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70576 → 70460 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3456 → 3473 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12004 → 12028 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110725 → 110913 | 824 → 824 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2928 → 2948 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5420 → 5446 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34291 → 34367 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3306 → 3306 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8582 → 8565 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72985 → 72787 | 836 → 836 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4289 → 4315 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20545 → 20583 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195245 → 195337 | 849 → 849 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4705 → 4656 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19931 → 19970 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180551 → 180842 | 9255 → 9255 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1643 → 1646 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3283 → 3283 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21860 → 21852 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1718 → 1719 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3927 → 3929 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28354 → 28424 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2036 → 2045 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7055 → 7036 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59527 → 59449 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1649 → 1646 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3261 → 3283 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21878 → 21850 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1720 → 1718 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3916 → 3918 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28374 → 28359 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2484 → 2476 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11247 → 11269 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101325 → 100945 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47847 → 47962 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67191 → 71161 **+5.9%** | 4434 → 4434 | 8 → 8 |
| `DecodeReadBufSize/128` | 76544 → 80576 **+5.3%** | 4181 → 4181 | 28 → 28 |
| `DecodeReadBufSize/4096` | 67078 → 70862 **+5.6%** | 7480 → 7480 | 7 → 7 |
| `DecodeReadBufSize/512` | 68482 → 72561 **+6.0%** | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64000 → 68087 **+6.4%** | 2635 → 2635 | 2 → 2 |
| `DecodeSlabSize/128` | 68498 → 72521 **+5.9%** | 3208 → 3208 | 25 → 25 |
| `DecodeSlabSize/4096` | 63736 → 67707 **+6.2%** | 2633 → 2633 | 0 → 0 |
| `DecodeSlabSize/512` | 64684 → 68641 **+6.1%** | 2703 → 2703 | 5 → 5 |
| `EmbeddedPtrDecode` | 1338 → 1364 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1220 → 1252 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1332 → 1353 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1214 → 1253 **+3.2%** | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49119 → 53647 **+9.2%** | 10 → 10 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49055 → 53599 **+9.3%** | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49145 → 53701 **+9.3%** | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49098 → 53654 **+9.3%** | 8 → 8 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4914 → 4899 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36759 → 36785 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 358191 → 354800 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1100 → 1101 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5322 → 5301 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1100 → 1098 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1189 → 1190 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5039 → 5090 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83268048 → 83192561 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2597451 → 2602587 | 802851 → 802851 | 2 → 2 |
| `LargeBlockDecode/map` | 85751527 → 85799263 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27892380 → 29466091 **+5.6%** | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40843 → 41180 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 788622 → 795623 | 55933 → 55933 | 830 → 830 |
| `MapDecode/n=50` | 178371 → 178915 | 11507 → 11507 | 218 → 218 |
| `MapGenericDecode/n=10` | 121870 → 121339 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2297217 → 2283085 | 153075 → 153075 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 553009 → 553202 | 34946 → 34947 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9165 → 9196 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69220 → 69301 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754057 → 756195 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18725 → 18567 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 170165 → 167728 | 4997 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2106809 → 2087430 | 99110 → 99110 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11869 → 11736 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 94872 → 94929 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 950081 → 947609 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2751 → 2768 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2723 → 2711 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 964 → 966 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1100 → 1102 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1674 → 1722 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241566 → 247218 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2493555 → 2531029 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75553 → 76806 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1858 → 1889 | 3 → 3 | 0 → 0 |
| `SchemaParse` | 518534 → 521979 | 40895 → 40896 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5207 → 5198 | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1603 → 1626 | 1 → 1 | 0 → 0 |
| `SuperheroDecode` | 3862 → 4034 **+4.5%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3195 → 3389 **+6.1%** | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39910 → 39625 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 29703 → 30004 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14817 → 14773 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2798 → 2989 **+6.8%** | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 569 → 567 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 80310 → 79248 | 8248 → 8246 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 81190 → 80432 | 8256 → 8240 | 202 → 201 |
| `UnionGenericDecode` | 16004 → 16101 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10172 → 10112 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2591 → 2616 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2600 → 2548 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12781 → 12984 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3793 → 3821 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12256 → 12295 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1506138 → 1512835 | 9523 → 9523 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66054 → 65874 | 35229 → 35229 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 103510 → 101835 | 25516 → 25516 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13395 → 13402 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53159 → 53419 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852800 → 856672 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53225 → 53266 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53466 → 53298 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1093 → 1111 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 859 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1285 → 1300 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1024 → 1023 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
