## Benchmark report

**No change in the work avro does or the memory it uses**

`9fc1c41` (base) vs `f509924` (head), 109 benchmarks compared.

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2556 → 2547 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6289 → 6296 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 45882 → 45754 | 698 → 698 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2320 → 2309 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 3949 → 3938 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 23396 → 23259 | 702 → 702 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2339 → 2333 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4280 → 4300 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 25983 → 25893 | 713 → 713 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2647 → 2662 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 4993 → 5010 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 32197 → 32199 | 700 → 700 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 2836 → 2835 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8006 → 7998 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 67838 → 67752 | 705 → 705 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3130 → 3128 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 11602 → 11656 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 108193 → 107991 | 716 → 716 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2916 → 2909 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5314 → 5302 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 32911 → 32900 | 708 → 708 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 2961 → 2948 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8144 → 8174 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 68276 → 68225 | 715 → 715 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 3919 → 3929 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 19728 → 19788 | 696 → 696 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 186321 → 186671 | 752 → 752 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4431 → 4489 | 1720 → 1720 | 5 → 5 |
| `ArrayDecode_String/n=100` | 21262 → 21181 | 1728 → 1728 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 195450 → 195674 | 9182 → 9182 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1645 → 1649 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3262 → 3261 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 22017 → 21875 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1727 → 1726 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3927 → 3949 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28457 → 28381 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2052 → 2049 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7053 → 7116 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59542 → 59501 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1653 → 1661 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3275 → 3258 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21926 → 21931 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1721 → 1733 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3940 → 3923 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28386 → 28437 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2479 → 2478 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11277 → 11228 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101305 → 101325 | 8216 → 8216 | 2 → 2 |
| `DecodeReadBufSize/1024` | 67024 → 66901 | 4323 → 4323 | 8 → 8 |
| `DecodeReadBufSize/128` | 75329 → 75243 | 4075 → 4075 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66485 → 66325 | 7364 → 7364 | 7 → 7 |
| `DecodeReadBufSize/512` | 68228 → 68243 | 3906 → 3906 | 11 → 11 |
| `DecodeSlabSize/1024` | 64035 → 63827 | 2636 → 2636 | 2 → 2 |
| `DecodeSlabSize/128` | 68519 → 68240 | 3212 → 3212 | 25 → 25 |
| `DecodeSlabSize/4096` | 63688 → 63634 | 2629 → 2629 | 0 → 0 |
| `DecodeSlabSize/512` | 64685 → 64497 | 2703 → 2703 | 5 → 5 |
| `EmbeddedPtrDecode` | 1333 → 1334 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1217 → 1209 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1324 → 1324 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1216 → 1208 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 48023 → 47937 | 12 → 12 | 0 → 0 |
| `EncodeWriteBufSize/128` | 48045 → 47939 | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 47998 → 48097 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 48020 → 47947 | 10 → 10 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4903 → 4899 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36801 → 36841 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 359046 → 357777 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1099 → 1093 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5322 → 5312 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1105 → 1103 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1192 → 1189 | 17 → 17 | 2 → 2 |
| `MapDecode/n=10` | 39873 → 39729 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 776057 → 772966 | 55931 → 55932 | 830 → 830 |
| `MapDecode/n=50` | 173772 → 174086 | 11511 → 11511 | 218 → 218 |
| `MapGenericDecode/n=10` | 120424 → 118482 | 7918 → 7918 | 176 → 176 |
| `MapGenericDecode/n=200` | 2255806 → 2244354 | 153065 → 153065 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 549927 → 545848 | 34952 → 34952 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 8856 → 8801 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 64670 → 64479 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 708653 → 709227 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 16987 → 16758 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 152047 → 151321 | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 1896191 → 1902071 | 99103 → 99103 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11233 → 11211 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 89466 → 89157 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 889508 → 886464 | 24794 → 24794 | 4 → 4 |
| `NullableUnionPtrDecode` | 910 → 905 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1016 → 1015 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1641 → 1643 | 9 → 9 | 0 → 0 |
| `SkipRecursiveUnionDecode` | 3924 → 3933 | 2 → 2 | 0 → 0 |
| `SkipUnionRecordDecode` | 1571 → 1574 | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3570 → 3562 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3154 → 3153 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 38906 → 39288 | 2043 → 2043 | 60 → 60 |
| `SuperheroGenericEncode` | 4803 → 4873 | 80 → 80 | 3 → 3 |
| `SuperheroWriteFlush` | 2757 → 2758 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79981 → 78667 | 8018 → 8028 | 199 → 200 |
| `UnionConverterEncoderBuild/32` | 79976 → 79487 | 8046 → 8040 | 200 → 200 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 68092 → 66908 | 37325 → 37325 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 102509 → 104631 | 24138 → 24139 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13521 → 13381 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53297 → 53105 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 851020 → 847308 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53173 → 53136 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 52838 → 53228 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1090 → 1085 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 859 → 856 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1278 → 1279 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1026 → 1029 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
