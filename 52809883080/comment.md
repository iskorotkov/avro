## Benchmark report

**No change in the work avro does or the memory it uses**

`9921cca` (base) vs `c5f1b1f` (head), 117 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2882 → 2885 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6672 → 6689 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48341 → 48531 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2641 → 2653 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4380 → 4369 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26035 → 26182 | 814 → 814 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2713 → 2717 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4715 → 4660 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28657 → 28661 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2969 → 3006 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5408 → 5400 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34929 → 34883 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3161 → 3167 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8430 → 8404 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70502 → 70641 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3447 → 3450 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12042 → 11990 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110732 → 111079 | 829 → 828 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2926 → 2903 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5407 → 5396 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34309 → 34246 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3311 → 3352 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8582 → 8611 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72900 → 72776 | 830 → 830 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4318 → 4300 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20621 → 20500 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195304 → 195462 | 878 → 878 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4609 → 4662 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 20015 → 19934 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180831 → 181623 | 9300 → 9300 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1654 → 1645 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3256 → 3265 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21889 → 21870 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1734 → 1728 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3923 → 3917 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28358 → 28470 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2042 → 2033 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7052 → 7049 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59519 → 59644 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1650 → 1647 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3264 → 3282 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21876 → 21915 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1721 → 1726 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3919 → 3923 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28354 → 28420 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2476 → 2482 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11282 → 11208 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101104 → 101381 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 67140 → 66978 | 4434 → 4434 | 8 → 8 |
| `DecodeReadBufSize/128` | 76426 → 76669 | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66858 → 67217 | 7480 → 7480 | 7 → 7 |
| `DecodeReadBufSize/512` | 68428 → 68667 | 4017 → 4017 | 11 → 11 |
| `DecodeSlabSize/1024` | 64058 → 64033 | 2636 → 2636 | 2 → 2 |
| `DecodeSlabSize/128` | 68636 → 68874 | 3213 → 3213 | 25 → 25 |
| `DecodeSlabSize/4096` | 63674 → 63776 | 2633 → 2633 | 0 → 0 |
| `DecodeSlabSize/512` | 64629 → 64769 | 2703 → 2703 | 5 → 5 |
| `EmbeddedPtrDecode` | 1331 → 1338 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1219 → 1221 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1327 → 1330 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1216 → 1214 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49086 → 49101 | 10 → 10 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49130 → 48996 | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49223 → 49149 | 3 → 3 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49158 → 49094 | 8 → 8 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4901 → 4897 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36797 → 36829 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 355349 → 358042 | 4377 → 4377 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1100 → 1105 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5298 → 5332 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1095 → 1096 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1190 → 1198 | 17 → 17 | 2 → 2 |
| `LargeBlockDecode/generic_array` | 83183806 → 83226922 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2622415 → 2585738 | 802853 → 802853 | 2 → 2 |
| `LargeBlockDecode/map` | 85630367 → 85740527 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27879409 → 27899983 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40784 → 40910 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 790255 → 797063 | 55943 → 55943 | 830 → 830 |
| `MapDecode/n=50` | 178213 → 178072 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 121197 → 120429 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2281503 → 2286591 | 153056 → 153056 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 554529 → 550807 | 34946 → 34947 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9236 → 9383 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69067 → 69357 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 755710 → 756755 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 18949 → 18778 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 164979 → 164439 | 5000 → 5000 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2141633 → 2117584 | 99124 → 99124 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11797 → 11843 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95419 → 94926 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 955883 → 949052 | 24794 → 24794 | 4 → 4 |
| `NullableUnionPtrDecode` | 968 → 965 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1103 → 1100 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1678 → 1682 | 9 → 9 | 0 → 0 |
| `RecursiveReadNext` | 2510892 → 2467542 | 738870 → 738870 | 4398 → 4398 |
| `RecursiveRecordDecode` | 74722 → 75069 | 1600 → 1600 | 100 → 100 |
| `SkipRecursiveUnionDecode` | 5181 → 5187 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1605 → 1609 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3869 → 3860 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3196 → 3205 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39682 → 39586 | 2040 → 2040 | 60 → 60 |
| `SuperheroGenericEncode` | 4953 → 4938 | 80 → 80 | 3 → 3 |
| `SuperheroReadNext` | 15025 → 14754 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2805 → 2802 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 80547 → 79890 | 8238 → 8234 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 81229 → 80903 | 8245 → 8241 | 201 → 201 |
| `ocf/DeflateEncode` | 1505911 → 1508200 | 9526 → 9526 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66176 → 67173 | 37084 → 37084 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104358 → 104190 | 22613 → 22613 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13397 → 13401 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53306 → 53399 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 857091 → 854314 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53134 → 53273 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53029 → 53344 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1105 → 1103 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 856 → 863 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1278 → 1277 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1026 → 1026 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
