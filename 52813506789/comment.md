## Benchmark report

**Of 133 benchmarks, 5 do more work (up to +16.0%)**

`ddf0165` (base) vs `cc14cb0` (head), 133 benchmarks compared.

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `RecursiveReadNext` | 2463011 → 2721446 **+10.5%** | 738864 → 738864 | 4398 → 4398 |
| `SchemaParse` | 516572 → 557562 **+7.9%** | 40894 → 40887 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5183 → 5879 **+13.4%** | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1609 → 1712 **+6.4%** | 2 → 2 | 0 → 0 |
| `SuperheroReadNext` | 14867 → 17248 **+16.0%** | 1663 → 1663 | 28 → 28 |

<details>
<summary>All benchmarks</summary>

| Benchmark | Instructions | B/op | Allocs/op |
|---|--:|--:|--:|
| `ArrayDecode_Bool/n=10` | 2899 → 2905 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=100` | 6695 → 6673 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Bool/n=1000` | 48460 → 48559 | 811 → 811 | 4 → 4 |
| `ArrayDecode_Float32/n=10` | 2626 → 2638 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=100` | 4333 → 4324 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float32/n=1000` | 26108 → 26064 | 812 → 812 | 4 → 4 |
| `ArrayDecode_Float64/n=10` | 2712 → 2691 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=100` | 4655 → 4670 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Float64/n=1000` | 28696 → 28756 | 819 → 819 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=10` | 2982 → 2977 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=100` | 5411 → 5453 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_1B/n=1000` | 34903 → 34904 | 813 → 813 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=10` | 3149 → 3145 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=100` | 8424 → 8413 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_2B/n=1000` | 70652 → 70572 | 821 → 821 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=10` | 3467 → 3445 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=100` | 12045 → 12027 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int32_Wide/n=1000` | 110765 → 110905 | 820 → 820 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=10` | 2925 → 2940 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=100` | 5393 → 5394 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_1B/n=1000` | 34300 → 34319 | 818 → 818 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=10` | 3305 → 3331 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=100` | 8570 → 8593 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_2B/n=1000` | 72916 → 72945 | 828 → 828 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=10` | 4316 → 4291 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=100` | 20568 → 20481 | 808 → 808 | 4 → 4 |
| `ArrayDecode_Int64_Wide/n=1000` | 195312 → 195266 | 879 → 879 | 4 → 4 |
| `ArrayDecode_String/n=10` | 4657 → 4653 | 1832 → 1832 | 5 → 5 |
| `ArrayDecode_String/n=100` | 20007 → 19934 | 1840 → 1840 | 6 → 6 |
| `ArrayDecode_String/n=1000` | 180919 → 180772 | 9222 → 9222 | 27 → 27 |
| `ArrayEncode_Int32_1B/n=10` | 1638 → 1652 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=100` | 3262 → 3266 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int32_1B/n=1000` | 21921 → 21878 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=10` | 1724 → 1732 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=100` | 3923 → 3926 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int32_2B/n=1000` | 28504 → 28368 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=10` | 2040 → 2043 | 72 → 72 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=100` | 7035 → 7051 | 440 → 440 | 2 → 2 |
| `ArrayEncode_Int32_Wide/n=1000` | 59302 → 59647 | 4120 → 4120 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=10` | 1647 → 1644 | 40 → 40 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=100` | 3266 → 3260 | 136 → 136 | 2 → 2 |
| `ArrayEncode_Int64_1B/n=1000` | 21856 → 21899 | 1176 → 1176 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=10` | 1714 → 1724 | 48 → 48 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=100` | 3930 → 3925 | 232 → 232 | 2 → 2 |
| `ArrayEncode_Int64_2B/n=1000` | 28348 → 28367 | 2072 → 2072 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=10` | 2488 → 2485 | 120 → 120 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=100` | 11230 → 11283 | 920 → 920 | 2 → 2 |
| `ArrayEncode_Int64_Wide/n=1000` | 101283 → 101367 | 8216 → 8216 | 2 → 2 |
| `CodecBuildDisableCaching` | 47738 → 47962 | 3859 → 3859 | 70 → 70 |
| `DecodeReadBufSize/1024` | 67376 → 67122 | 4432 → 4432 | 8 → 8 |
| `DecodeReadBufSize/128` | 76706 → 76669 | 4189 → 4189 | 28 → 28 |
| `DecodeReadBufSize/4096` | 66676 → 66542 | 7474 → 7474 | 7 → 7 |
| `DecodeReadBufSize/512` | 68488 → 68783 | 4020 → 4020 | 11 → 11 |
| `DecodeSlabSize/1024` | 64040 → 63966 | 2632 → 2632 | 2 → 2 |
| `DecodeSlabSize/128` | 68492 → 68654 | 3215 → 3215 | 25 → 25 |
| `DecodeSlabSize/4096` | 63706 → 63491 | 2626 → 2626 | 0 → 0 |
| `DecodeSlabSize/512` | 64629 → 64463 | 2704 → 2704 | 5 → 5 |
| `EmbeddedPtrDecode` | 1334 → 1334 | 6 → 6 | 0 → 0 |
| `EmbeddedPtrEncode` | 1219 → 1223 | 16 → 16 | 1 → 1 |
| `EmbeddedValDecode` | 1326 → 1327 | 6 → 6 | 0 → 0 |
| `EmbeddedValEncode` | 1214 → 1221 | 16 → 16 | 1 → 1 |
| `EncodeWriteBufSize/1024` | 49030 → 49121 | 7 → 7 | 0 → 0 |
| `EncodeWriteBufSize/128` | 49038 → 49223 | 15 → 15 | 0 → 0 |
| `EncodeWriteBufSize/4096` | 49045 → 49066 | 2 → 2 | 0 → 0 |
| `EncodeWriteBufSize/512` | 49174 → 49074 | 10 → 10 | 0 → 0 |
| `EnumArrayTextMarshalerEncode/10` | 4917 → 4881 | 72 → 72 | 12 → 12 |
| `EnumArrayTextMarshalerEncode/100` | 36829 → 36804 | 456 → 456 | 102 → 102 |
| `EnumArrayTextMarshalerEncode/1000` | 357761 → 358834 | 4376 → 4376 | 1002 → 1002 |
| `EnumEncode/symbols=100/index=0` | 1099 → 1095 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=100/index=99` | 5310 → 5295 | 18 → 18 | 2 → 2 |
| `EnumEncode/symbols=3/index=0` | 1102 → 1105 | 17 → 17 | 2 → 2 |
| `EnumEncode/symbols=3/index=2` | 1189 → 1190 | 17 → 17 | 2 → 2 |
| `GenericDecodeWithConverter` | 5062 → 5083 | 413 → 413 | 8 → 8 |
| `LargeBlockDecode/generic_array` | 83161325 → 83166262 | 2405677 → 2405677 | 100003 → 100003 |
| `LargeBlockDecode/long_array` | 2587790 → 2593841 | 802845 → 802845 | 2 → 2 |
| `LargeBlockDecode/map` | 85632595 → 85693584 | 4784922 → 4785005 | 100738 → 100738 |
| `LargeBlockDecode/record_array` | 27889833 → 27885461 | 2400285 → 2400285 | 2 → 2 |
| `MapDecode/n=10` | 40779 → 40765 | 2781 → 2781 | 56 → 56 |
| `MapDecode/n=200` | 795334 → 789418 | 55942 → 55942 | 830 → 830 |
| `MapDecode/n=50` | 177903 → 178130 | 11510 → 11510 | 218 → 218 |
| `MapGenericDecode/n=10` | 120836 → 121541 | 7917 → 7917 | 176 → 176 |
| `MapGenericDecode/n=200` | 2267917 → 2261041 | 153076 → 153076 | 3040 → 3040 |
| `MapGenericDecode/n=50` | 558548 → 552530 | 34956 → 34956 | 778 → 778 |
| `MapTextMarshalerEncode/10` | 9268 → 9212 | 344 → 344 | 14 → 14 |
| `MapTextMarshalerEncode/100` | 69278 → 69131 | 1464 → 1464 | 104 → 104 |
| `MapTextMarshalerEncode/1000` | 754993 → 754972 | 14361 → 14361 | 1004 → 1004 |
| `MapTextUnmarshalerDecode/10` | 19262 → 19463 | 642 → 642 | 36 → 36 |
| `MapTextUnmarshalerDecode/100` | 166092 → 165766 | 4998 → 4998 | 306 → 306 |
| `MapTextUnmarshalerDecode/1000` | 2078546 → 2115845 | 99121 → 99121 | 3019 → 3019 |
| `MapTimeKeyEncode/10` | 11849 → 11813 | 440 → 440 | 4 → 4 |
| `MapTimeKeyEncode/100` | 95322 → 94831 | 2520 → 2520 | 4 → 4 |
| `MapTimeKeyEncode/1000` | 950472 → 949620 | 24793 → 24793 | 4 → 4 |
| `NullableUnionConverterDecode/ptr` | 2777 → 2746 | 24 → 24 | 3 → 3 |
| `NullableUnionConverterDecode/slice` | 2698 → 2702 | 53 → 53 | 2 → 2 |
| `NullableUnionPtrDecode` | 963 → 965 | 0 → 0 | 0 → 0 |
| `NullableUnionSliceDecode` | 1103 → 1103 | 5 → 5 | 0 → 0 |
| `PartialSuperheroDecode` | 1673 → 1673 | 9 → 9 | 0 → 0 |
| `RecursiveArrayDecode` | 240053 → 241240 | 11648 → 11648 | 122 → 122 |
| `RecursiveReadNext` | 2463011 → 2721446 **+10.5%** | 738864 → 738864 | 4398 → 4398 |
| `RecursiveRecordDecode` | 74881 → 75008 | 1600 → 1600 | 100 → 100 |
| `ResolvedRecordDecode` | 1860 → 1856 | 4 → 4 | 0 → 0 |
| `SchemaParse` | 516572 → 557562 **+7.9%** | 40894 → 40887 | 738 → 738 |
| `SkipRecursiveUnionDecode` | 5183 → 5879 **+13.4%** | 1 → 1 | 0 → 0 |
| `SkipUnionRecordDecode` | 1609 → 1712 **+6.4%** | 2 → 2 | 0 → 0 |
| `SuperheroDecode` | 3856 → 3860 | 47 → 47 | 0 → 0 |
| `SuperheroEncode` | 3205 → 3194 | 112 → 112 | 1 → 1 |
| `SuperheroGenericDecode` | 39665 → 40009 | 2041 → 2041 | 60 → 60 |
| `SuperheroGenericEncode` | 29536 → 29825 | 112 → 112 | 1 → 1 |
| `SuperheroReadNext` | 14867 → 17248 **+16.0%** | 1663 → 1663 | 28 → 28 |
| `SuperheroWriteFlush` | 2806 → 2799 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/hit` | 569 → 569 | 0 → 0 | 0 → 0 |
| `TypeConvertersDecode/miss` | 429 → 428 | 0 → 0 | 0 → 0 |
| `UnionConverterEncoderBuild/2` | 79946 → 79850 | 8238 → 8241 | 201 → 201 |
| `UnionConverterEncoderBuild/32` | 80603 → 81189 | 8229 → 8246 | 201 → 201 |
| `UnionGenericDecode` | 16159 → 16181 | 1279 → 1279 | 24 → 24 |
| `UnionGenericEncode` | 9963 → 10053 | 24 → 24 | 1 → 1 |
| `UnionMapEncode/long` | 2642 → 2613 | 2 → 2 | 1 → 1 |
| `UnionMapEncode/string` | 2586 → 2539 | 8 → 8 | 1 → 1 |
| `UnionMapStructDecode` | 12851 → 12741 | 911 → 911 | 19 → 19 |
| `UnionResolvedStructDecode/registered` | 3766 → 3776 | 111 → 111 | 3 → 3 |
| `UnionResolvedStructDecode/unregistered` | 12318 → 12194 | 895 → 895 | 17 → 17 |
| `ocf/DeflateEncode` | 1507567 → 1508721 | 9522 → 9522 | 2 → 2 |
| `ocf/ZstdEncodeDecodeHighEntropyLong` | 67183 → 66678 | 37418 → 37418 | 3 → 3 |
| `ocf/ZstdEncodeDecodeLowEntropyLong` | 104135 → 104478 | 22732 → 22732 | 2 → 2 |
| `pkg/crc64/Crc64/1KB` | 13373 → 13374 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/4KB` | 53499 → 53302 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Crc64/64KB` | 850679 → 852694 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/BigEndian` | 53394 → 53416 | 0 → 0 | 0 → 0 |
| `pkg/crc64/Sum/LittleEndian` | 53242 → 53313 | 0 → 0 | 0 → 0 |
| `soe/AppendEncodeRecord` | 1098 → 1096 | 8 → 8 | 1 → 1 |
| `soe/AppendEncodeSmall` | 855 → 865 | 1 → 1 | 1 → 1 |
| `soe/EncodeRecord` | 1278 → 1279 | 24 → 24 | 2 → 2 |
| `soe/EncodeSmall` | 1028 → 1027 | 16 → 16 | 2 → 2 |

</details>

> Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on.
