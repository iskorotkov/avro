## Benchmark report

**No change in the work avro does or the memory it uses**

`9921cca` (base) vs `780f81a` (head), 117 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2905 → 2889 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6731 → 6676 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48581 → 48466 | 810 → 810 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2665 → 2643 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4344 → 4370 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26148 → 26011 | 816 → 816 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2704 → 2737 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4674 → 4683 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28659 → 28699 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2962 → 2989 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5371 → 5373 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34977 → 34906 | 815 → 815 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3143 → 3148 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8412 → 8456 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70434 → 70559 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3464 → 3446 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11985 → 11997 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110898 → 110824 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2942 → 2916 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5426 → 5411 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34306 → 34300 | 817 → 817 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3335 → 3321 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8588 → 8578 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72980 → 72860 | 835 → 835 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4320 → 4298 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20525 → 20537 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195471 → 195368 | 866 → 866 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4710 → 4712 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 19889 → 19951 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 181159 → 181380 | 9276 → 9276 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1646 → 1649 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3260 → 3274 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21879 → 21863 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1726 → 1718 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3926 → 3921 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28370 → 28396 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2042 → 2041 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7070 → 7075 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59409 → 59502 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1642 → 1642 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3264 → 3262 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21871 → 21914 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1719 → 1729 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3934 → 3948 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28350 → 28501 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2483 → 2472 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11262 → 11348 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101151 → 101551 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 67164 → 66977 | 4433 → 4433 | 8 → 8 |
| `DecodeReadBufSize/128` | 76466 → 76657 | 4185 → 4185 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66779 → 66740 | 7477 → 7477 | 7 → 7 |
| `DecodeReadBufSize/512` | 68633 → 68727 | 4023 → 4023 | 11 → 11 |
| `DecodeSlabSize/1024` | 64137 → 64104 | 2634 → 2634 | 2 → 2 |
| `DecodeSlabSize/128` | 68594 → 68486 | 3211 → 3211 | 25 → 25 |
| `DecodeSlabSize/4096` | 63944 → 63734 | 2628 → 2628 | 0 → 0 |
| `DecodeSlabSize/512` | 64691 → 64589 | 2707 → 2707 | 5 → 5 |
| `EmbeddedPtrDecode` | 1335 → 1335 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1219 → 1230 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1331 → 1328 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1214 → 1220 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49132 → 49109 | 8 → 8 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49026 → 49222 | 13 → 13 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49115 → 49163 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49106 → 49140 | 14 → 14 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4882 → 4887 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36664 → 36810 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357128 → 358489 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1107 → 1104 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5325 → 5313 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1096 → 1097 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1190 → 1193 | 17 → 17 | 2 → 2 |
| `LargeBlockDecode/generic_array` | 83203303 → 83163683 | 2405692 → 2405692 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2570061 → 2608894 | 802850 → 802850 | 2 → 2 |
| `LargeBlockDecode/map` | 85796374 → 85714852 | 4784980 → 4784980 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27857138 → 27885548 | 2400300 → 2400300 | 2 → 2 |
| `MapDecode/n=10` | 40970 → 40870 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 790933 → 791569 | 55933 → 55933 | 830 → 830 |
| `MapDecode/n=50` | 179382 → 178739 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 120951 → 119752 | 7919 → 7919 | 176 → 176 |
| `MapGenericDecode/n=200` | 2277869 → 2273552 | 153072 → 153072 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 553980 → 554626 | 34952 → 34952 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9186 → 9211 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69146 → 69536 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 757676 → 752965 | 14362 → 14362 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19006 → 18813 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 173221 → 169843 | 4997 → 4997 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2125869 → 2132422 | 99123 → 99125 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11876 → 11795 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95539 → 95134 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 951100 → 951830 | 24794 → 24794 | 4 → 4 |
| `NullableUnionPtrDecode` | 966 → 962 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1105 → 1097 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1677 → 1677 | 9 → 9 | 0 → 0 |
| `RecursiveReadNext` | 2548730 → 2574595 | 738870 → 738870 | 4398 → 4398 |
| `RecursiveRecordDecode` | 75645 → 75049 | 1600 → 1600 | 100 → 100 |
| `SkipRecursiveUnionDecode` | 5178 → 5191 | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1608 → 1608 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3869 → 3871 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3194 → 3197 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39848 → 40235 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 4948 → 4945 | 80 → 80 | 3 → 3 |
| `SuperheroReadNext` | 14858 → 14903 | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2803 → 2797 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 80046 → 79609 | 8241 → 8247 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80014 → 80412 | 8223 → 8241 | 201 → 201 |
| `ocf/DeflateEncode` | 1507042 → 1504155 | 9525 → 9525 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 66403 → 65613 | 36566 → 36566 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 102696 → 102599 | 25937 → 25937 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13377 → 13395 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53226 → 53154 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 852552 → 850193 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53284 → 53563 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53215 → 53150 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1097 → 1093 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 859 → 858 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1288 → 1287 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1024 → 1031 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
