## Benchmark report

**Of 133 benchmarks, 17 do more work (up to +9.4%)**

`ddf0165` (base) vs `3828736` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `DecodeReadBufSize/1024` | 67017 → 71118 **+6.1%** | 4432 → 4432 | 8 → 8 |
| `DecodeReadBufSize/128` | 76561 → 80649 **+5.3%** | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66835 → 70745 **+5.9%** | 7478 → 7478 | 7 → 7 |
| `DecodeReadBufSize/512` | 68516 → 72539 **+5.9%** | 4016 → 4016 | 11 → 11 |
| `DecodeSlabSize/1024` | 64039 → 68136 **+6.4%** | 2632 → 2632 | 2 → 2 |
| `DecodeSlabSize/128` | 68470 → 72709 **+6.2%** | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63597 → 67821 **+6.6%** | 2630 → 2630 | 0 → 0 |
| `DecodeSlabSize/512` | 64627 → 68652 **+6.2%** | 2701 → 2701 | 5 → 5 |
| `EncodeWriteBufSize/1024` | 49059 → 53624 **+9.3%** | 6 → 6 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49070 → 53685 **+9.4%** | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49139 → 53646 **+9.2%** | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49115 → 53643 **+9.2%** | 7 → 7 | 0 → 0 |
| `LargeBlockDecode/record_array` | 27870773 → 29505301 **+5.9%** | 2400300 → 2400300 | 2 → 2 |
| `PartialSuperheroDecode` | 1672 → 1723 **+3.0%** | 9 → 9 | 0 → 0 |
| `SuperheroDecode` | 3859 → 4032 **+4.5%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3197 → 3385 **+5.9%** | 112 → 112 | 1 → 1 |
| `SuperheroWriteFlush` | 2799 → 2988 **+6.8%** | 0 → 0 | 0 → 0 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2854 → 2874 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6706 → 6684 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48512 → 48454 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2657 → 2697 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4331 → 4335 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26002 → 26058 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2710 → 2708 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4657 → 4665 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28594 → 28646 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2960 → 2974 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5390 → 5367 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 35035 → 34857 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3132 → 3144 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8423 → 8430 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70579 → 70688 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3500 → 3459 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12021 → 11981 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110727 → 110893 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2953 → 2958 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5389 → 5407 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34313 → 34259 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3307 → 3321 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8567 → 8596 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 73032 → 72885 | 835 → 835 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4280 → 4310 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20512 → 20502 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 194961 → 195301 | 879 → 879 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4673 → 4658 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19988 → 19979 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180926 → 181244 | 9217 → 9217 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1647 → 1657 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3280 → 3269 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21882 → 21849 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1720 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3928 → 3921 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28366 → 28398 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2037 → 2040 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7055 → 7023 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59490 → 59577 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1646 → 1654 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3260 → 3263 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21898 → 21871 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1717 → 1715 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3923 → 3938 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28322 → 28311 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2483 → 2479 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11295 → 11261 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101492 → 101377 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47530 → 47745 | 3858 → 3858 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67017 → 71118 **+6.1%** | 4432 → 4432 | 8 → 8 |
| `DecodeReadBufSize/128` | 76561 → 80649 **+5.3%** | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66835 → 70745 **+5.9%** | 7478 → 7478 | 7 → 7 |
| `DecodeReadBufSize/512` | 68516 → 72539 **+5.9%** | 4016 → 4016 | 11 → 11 |
| `DecodeSlabSize/1024` | 64039 → 68136 **+6.4%** | 2632 → 2632 | 2 → 2 |
| `DecodeSlabSize/128` | 68470 → 72709 **+6.2%** | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63597 → 67821 **+6.6%** | 2630 → 2630 | 0 → 0 |
| `DecodeSlabSize/512` | 64627 → 68652 **+6.2%** | 2701 → 2701 | 5 → 5 |
| `EmbeddedPtrDecode` | 1335 → 1364 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1223 → 1256 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1327 → 1355 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1219 → 1250 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49059 → 53624 **+9.3%** | 6 → 6 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49070 → 53685 **+9.4%** | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49139 → 53646 **+9.2%** | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49115 → 53643 **+9.2%** | 7 → 7 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4888 → 4895 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36767 → 36887 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 356273 → 360159 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1103 → 1095 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5310 → 5307 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1105 → 1102 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1195 → 1194 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5061 → 5069 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83172429 → 83255400 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2607160 → 2597827 | 802857 → 802857 | 2 → 2 |
| `LargeBlockDecode/map` | 85735657 → 85661704 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27870773 → 29505301 **+5.9%** | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40825 → 41166 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 793068 → 801293 | 55936 → 55936 | 830 → 830 |
| `MapDecode/n=50` | 177245 → 179669 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 120422 → 120562 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2279105 → 2269537 | 153061 → 153061 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 558766 → 552162 | 34947 → 34945 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9234 → 9216 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69294 → 69226 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 753958 → 752177 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19530 → 19464 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 169689 → 171330 | 4997 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2094319 → 2092806 | 99111 → 99111 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11782 → 11793 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95539 → 95333 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 945693 → 948588 | 24794 → 24794 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2754 → 2754 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2709 → 2697 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 965 → 967 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1100 → 1104 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1672 → 1723 **+3.0%** | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 241103 → 246935 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2472496 → 2465993 | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75383 → 76642 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1853 → 1889 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 518972 → 516847 | 40894 → 40897 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5198 → 5214 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1606 → 1623 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3859 → 4032 **+4.5%** | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3197 → 3385 **+5.9%** | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 40184 → 40282 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 30256 → 30353 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14697 → 14810 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2799 → 2988 **+6.8%** | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 570 → 570 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 428 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79441 → 79615 | 8246 → 8240 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80547 → 80516 | 8233 → 8249 | 201 → 201 |
| `UnionGenericDecode` | 16362 → 16049 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 10272 → 10188 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2603 → 2609 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2546 → 2514 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12993 → 12872 | 911 → 910 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3780 → 3806 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12212 → 12366 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1506031 → 1511341 | 9522 → 9522 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 63966 → 65160 | 37662 → 37662 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104877 → 105223 | 24916 → 24916 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13387 → 13404 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53270 → 53312 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852794 → 851741 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53341 → 52987 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53367 → 53368 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1096 → 1113 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 856 → 855 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1275 → 1301 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1032 → 1027 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
