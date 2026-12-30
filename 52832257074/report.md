## Benchmark report

**Changes over 3%: 5 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +15.07% |
| `SkipUnionRecordDecode` | instructions/op | +6.28% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.47% |
| `RecursiveReadNext` | instructions/op | +8.22% |
| `SchemaParse` | instructions/op | +7.47% |

`ddf0165` (base) vs `cc14cb0` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                │
                                       │ instructions/op │ instructions/op  vs base               │
ArrayEncode_Int32_1B/n=10                    1.660k ± 0%       1.668k ± 3%        ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100                   3.273k ± 0%       3.276k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 0%       21.86k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10                    1.738k ± 1%       1.724k ± 0%        ~ (p=0.030 n=6)
ArrayEncode_Int32_2B/n=100                   3.924k ± 0%       3.919k ± 0%        ~ (p=0.128 n=6)
ArrayEncode_Int32_2B/n=1000                  28.36k ± 0%       28.37k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=10                  2.064k ± 1%       2.059k ± 1%        ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100                 7.038k ± 0%       7.038k ± 0%        ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=1000                59.38k ± 0%       59.41k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=10                    1.676k ± 3%       1.674k ± 3%        ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                   3.263k ± 1%       3.263k ± 0%        ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                  21.88k ± 0%       21.88k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=10                    1.735k ± 1%       1.727k ± 1%        ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=100                   3.926k ± 0%       3.920k ± 0%        ~ (p=0.050 n=6)
ArrayEncode_Int64_2B/n=1000                  28.35k ± 0%       28.32k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=10                  2.491k ± 1%       2.491k ± 0%        ~ (p=0.900 n=6)
ArrayEncode_Int64_Wide/n=100                 11.24k ± 0%       11.23k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%       101.0k ± 0%        ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=10                    3.045k ± 3%       3.100k ± 2%        ~ (p=0.093 n=6)
ArrayDecode_Int32_1B/n=100                   5.521k ± 0%       5.525k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000                  35.16k ± 1%       35.18k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10                    3.169k ± 1%       3.149k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=100                   8.553k ± 0%       8.548k ± 0%        ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                  70.92k ± 0%       70.80k ± 0%        ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=10                  3.459k ± 1%       3.455k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 1%       12.11k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000                111.0k ± 0%       111.3k ± 0%        ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=10                    2.913k ± 1%       2.929k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=100                   5.532k ± 1%       5.524k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=1000                  34.58k ± 1%       34.56k ± 0%        ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10                    3.332k ± 1%       3.323k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                   8.723k ± 0%       8.719k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=1000                  73.25k ± 0%       73.05k ± 1%        ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                  4.288k ± 1%       4.295k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                 20.62k ± 0%       20.65k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000                195.8k ± 0%       196.2k ± 0%        ~ (p=0.065 n=6)
ArrayDecode_Float32/n=10                     2.644k ± 1%       2.625k ± 1%        ~ (p=0.017 n=6)
ArrayDecode_Float32/n=100                    4.468k ± 1%       4.485k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000                   26.27k ± 0%       26.34k ± 1%        ~ (p=0.310 n=6)
ArrayDecode_Float64/n=10                     2.732k ± 1%       2.713k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Float64/n=100                    4.817k ± 1%       4.802k ± 1%        ~ (p=0.619 n=6)
ArrayDecode_Float64/n=1000                   28.98k ± 1%       28.96k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                        2.897k ± 1%       2.901k ± 1%        ~ (p=1.000 n=6)
ArrayDecode_Bool/n=100                       6.823k ± 0%       6.820k ± 0%        ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                      48.88k ± 1%       48.70k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_String/n=10                      4.630k ± 1%       4.628k ± 2%        ~ (p=0.699 n=6)
ArrayDecode_String/n=100                     20.16k ± 1%       20.15k ± 1%        ~ (p=0.180 n=6)
ArrayDecode_String/n=1000                    182.6k ± 0%       182.3k ± 0%        ~ (p=0.699 n=6)
UnionMapEncode/long                          2.903k ± 4%       3.014k ± 7%        ~ (p=0.180 n=6)
UnionMapEncode/string                        2.580k ± 4%       2.596k ± 6%        ~ (p=0.818 n=6)
TypeConvertersDecode/hit                      572.3 ± 0%        574.7 ± 1%        ~ (p=0.193 n=6)
TypeConvertersDecode/miss                     428.6 ± 0%        428.7 ± 0%        ~ (p=0.654 n=6)
GenericDecodeWithConverter                   5.076k ± 1%       5.066k ± 1%        ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr             2.768k ± 0%       2.762k ± 1%        ~ (p=0.589 n=6)
NullableUnionConverterDecode/slice           2.703k ± 1%       2.697k ± 0%        ~ (p=0.093 n=6)
EmbeddedValDecode                            1.345k ± 1%       1.338k ± 2%        ~ (p=1.000 n=6)
EmbeddedPtrDecode                            1.344k ± 2%       1.344k ± 2%        ~ (p=0.981 n=6)
EmbeddedValEncode                            1.241k ± 7%       1.240k ± 1%        ~ (p=0.937 n=6)
EmbeddedPtrEncode                            1.256k ± 4%       1.232k ± 2%        ~ (p=0.065 n=6)
EnumArrayTextMarshalerEncode/10              5.031k ± 2%       5.110k ± 2%        ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/100             36.85k ± 0%       36.86k ± 0%        ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000            357.6k ± 0%       357.4k ± 0%        ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                 1.159k ± 5%       1.148k ± 3%        ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2                 1.233k ± 3%       1.213k ± 2%        ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0               1.131k ± 2%       1.134k ± 2%        ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=99              5.370k ± 1%       5.387k ± 0%        ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10                  19.60k ± 2%       19.47k ± 1%        ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/100                 173.4k ± 3%       172.8k ± 4%        ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/1000                2.172M ± 5%       2.157M ± 4%        ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                    9.284k ± 1%       9.301k ± 1%        ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                   69.13k ± 0%       68.91k ± 0%        ~ (p=0.041 n=6)
MapTextMarshalerEncode/1000                  755.4k ± 0%       756.0k ± 0%        ~ (p=0.937 n=6)
MapTimeKeyEncode/10                          11.95k ± 1%       11.88k ± 3%        ~ (p=0.485 n=6)
MapTimeKeyEncode/100                         94.80k ± 0%       94.74k ± 0%        ~ (p=0.485 n=6)
MapTimeKeyEncode/1000                        943.7k ± 0%       943.5k ± 0%        ~ (p=0.818 n=6)
SuperheroDecode                              3.914k ± 1%       3.927k ± 1%        ~ (p=0.589 n=6)
SuperheroEncode                              3.251k ± 1%       3.254k ± 1%        ~ (p=0.416 n=6)
PartialSuperheroDecode                       1.686k ± 1%       1.686k ± 0%        ~ (p=0.623 n=6)
SuperheroGenericDecode                       40.64k ± 1%       40.62k ± 2%        ~ (p=0.818 n=6)
SuperheroReadNext                            15.37k ± 6%       17.68k ± 2%  +15.07% (p=0.002 n=6)
SuperheroGenericEncode                       30.59k ± 1%       30.21k ± 2%        ~ (p=0.132 n=6)
SuperheroWriteFlush                          2.849k ± 1%       2.837k ± 1%        ~ (p=1.000 n=6)
MapDecode/n=10                               41.48k ± 1%       41.45k ± 0%        ~ (p=0.093 n=6)
MapDecode/n=50                               182.6k ± 1%       181.0k ± 1%        ~ (p=0.065 n=6)
MapDecode/n=200                              811.5k ± 1%       811.4k ± 1%        ~ (p=0.394 n=6)
MapGenericDecode/n=10                        124.3k ± 2%       123.7k ± 1%        ~ (p=0.240 n=6)
MapGenericDecode/n=50                        571.0k ± 0%       569.4k ± 1%        ~ (p=0.394 n=6)
MapGenericDecode/n=200                       2.355M ± 1%       2.348M ± 1%        ~ (p=0.310 n=6)
DecodeSlabSize/128                           69.60k ± 1%       69.54k ± 0%        ~ (p=0.818 n=6)
DecodeSlabSize/512                           65.40k ± 0%       65.57k ± 1%        ~ (p=0.310 n=6)
DecodeSlabSize/1024                          64.82k ± 0%       64.92k ± 0%        ~ (p=0.394 n=6)
DecodeSlabSize/4096                          64.46k ± 0%       64.61k ± 0%        ~ (p=0.180 n=6)
EncodeWriteBufSize/128                       49.63k ± 0%       49.58k ± 0%        ~ (p=0.394 n=6)
EncodeWriteBufSize/512                       49.32k ± 0%       49.32k ± 0%        ~ (p=0.264 n=6)
EncodeWriteBufSize/1024                      49.31k ± 0%       49.31k ± 0%        ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                      49.30k ± 0%       49.30k ± 0%        ~ (p=0.818 n=6)
DecodeReadBufSize/128                        77.27k ± 0%       77.16k ± 0%        ~ (p=0.699 n=6)
DecodeReadBufSize/512                        69.50k ± 0%       69.25k ± 0%        ~ (p=0.015 n=6)
DecodeReadBufSize/1024                       67.98k ± 0%       67.88k ± 1%        ~ (p=0.485 n=6)
DecodeReadBufSize/4096                       67.70k ± 1%       67.68k ± 1%        ~ (p=1.000 n=6)
NullableUnionPtrDecode                        990.2 ± 2%        990.6 ± 2%        ~ (p=0.485 n=6)
NullableUnionSliceDecode                     1.129k ± 2%       1.128k ± 2%        ~ (p=0.513 n=6)
SkipUnionRecordDecode                        1.638k ± 1%       1.741k ± 1%   +6.28% (p=0.002 n=6)
SkipRecursiveUnionDecode                     5.210k ± 0%       5.912k ± 1%  +13.47% (p=0.002 n=6)
RecursiveRecordDecode                        75.47k ± 1%       75.15k ± 1%        ~ (p=0.394 n=6)
RecursiveArrayDecode                         243.7k ± 0%       242.8k ± 1%        ~ (p=0.041 n=6)
ResolvedRecordDecode                         1.881k ± 1%       1.881k ± 2%        ~ (p=0.846 n=6)
RecursiveReadNext                            2.496M ± 8%       2.701M ± 3%   +8.22% (p=0.009 n=6)
LargeBlockDecode/long_array                  2.600M ± 0%       2.600M ± 0%        ~ (p=0.937 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.22M ± 0%        ~ (p=0.240 n=6)
LargeBlockDecode/generic_array               83.41M ± 0%       83.33M ± 0%        ~ (p=0.310 n=6)
LargeBlockDecode/map                         85.68M ± 0%       85.82M ± 0%        ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2                 84.55k ± 2%       84.51k ± 3%        ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32                84.58k ± 3%       85.20k ± 2%        ~ (p=0.394 n=6)
UnionGenericDecode                           16.65k ± 1%       16.47k ± 1%        ~ (p=0.041 n=6)
UnionGenericEncode                           10.15k ± 2%       10.03k ± 1%        ~ (p=0.093 n=6)
UnionMapStructDecode                         13.32k ± 2%       13.36k ± 2%        ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered         3.850k ± 1%       3.829k ± 1%        ~ (p=0.310 n=6)
UnionResolvedStructDecode/unregistered       12.54k ± 2%       12.49k ± 1%        ~ (p=0.699 n=6)
CodecBuildDisableCaching                     49.99k ± 3%       50.14k ± 1%        ~ (p=0.818 n=6)
SchemaParse                                  538.1k ± 1%       578.3k ± 1%   +7.47% (p=0.002 n=6)
geomean                                      19.67k            19.73k        +0.32%

                                       │    base.txt     │               head.txt                │
                                       │      B/op       │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                829.0 ±  0%       829.0 ±  0%       ~ (p=0.455 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                846.5 ±  0%       846.0 ±  0%       ~ (p=0.790 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              859.0 ±  0%       859.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                850.0 ±  0%       850.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                887.5 ±  1%       888.0 ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              971.0 ±  1%       976.0 ±  2%       ~ (p=0.141 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 828.0 ±  0%       827.0 ±  0%       ~ (p=0.610 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 849.5 ±  0%       852.0 ±  1%       ~ (p=0.165 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    817.0 ±  0%       817.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.383Ki ±  0%     9.396Ki ±  0%       ~ (p=0.500 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.337Ki ±  0%     4.335Ki ±  0%       ~ (p=0.407 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            18.50 ±  3%       18.00 ±  6%       ~ (p=0.545 n=6)
MapTextUnmarshalerDecode/10                644.5 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.887Ki ±  0%     4.883Ki ±  0%       ~ (p=0.019 n=6)
MapTextUnmarshalerDecode/1000            96.83Ki ±  0%     96.82Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.19Ki ±  0%     15.19Ki ±  0%       ~ (p=0.706 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.497Ki ±  0%     2.497Ki ±  0%       ~ (p=0.706 n=6)
MapTimeKeyEncode/1000                    29.91Ki ±  1%     29.76Ki ±  1%       ~ (p=0.697 n=6)
SuperheroDecode                            49.00 ±  2%       50.00 ±  0%       ~ (p=0.061 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     9.500 ±  5%      10.000 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.007Ki ±  0%     2.008Ki ±  0%       ~ (p=0.955 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.731Ki ±  0%     2.733Ki ±  0%       ~ (p=0.258 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.922 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.758Ki ±  0%     7.762Ki ±  0%       ~ (p=0.361 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.12Ki ±  0%       ~ (p=0.024 n=6)
MapGenericDecode/n=200                   149.4Ki ±  0%     149.5Ki ±  0%       ~ (p=0.182 n=6)
DecodeSlabSize/128                       3.168Ki ±  0%     3.167Ki ±  0%       ~ (p=0.273 n=6)
DecodeSlabSize/512                       2.669Ki ±  0%     2.668Ki ±  0%       ~ (p=0.206 n=6)
DecodeSlabSize/1024                      2.601Ki ±  0%     2.602Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                      2.602Ki ±  0%     2.598Ki ±  0%       ~ (p=0.297 n=6)
EncodeWriteBufSize/128                     49.50 ±  3%       48.00 ±  6%       ~ (p=0.316 n=6)
EncodeWriteBufSize/512                     38.50 ±  4%       38.00 ±  3%       ~ (p=0.188 n=6)
EncodeWriteBufSize/1024                    36.00 ±  8%       36.50 ±  4%       ~ (p=0.762 n=6)
EncodeWriteBufSize/4096                    9.000 ± 11%       9.000 ± 33%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.116Ki ±  0%     4.115Ki ±  0%       ~ (p=0.987 n=6)
DecodeReadBufSize/512                    3.951Ki ±  0%     3.952Ki ±  0%       ~ (p=0.913 n=6)
DecodeReadBufSize/1024                   4.357Ki ±  0%     4.356Ki ±  0%       ~ (p=0.729 n=6)
DecodeReadBufSize/4096                   7.326Ki ±  0%     7.327Ki ±  0%       ~ (p=0.201 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.41Ki ±  0%       ~ (p=0.338 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=0.455 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.610 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.059Ki ±  0%     8.058Ki ±  0%       ~ (p=0.842 n=6)
UnionConverterEncoderBuild/32            8.141Ki ±  1%     8.149Ki ±  0%       ~ (p=0.190 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.252Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       914.5 ±  0%       914.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     898.0 ±  0%       898.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.775Ki ±  0%     3.775Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.784 n=6)
geomean                                                ²                  +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │              head.txt               │
                                       │   allocs/op   │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ± 0%      176.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        25.00 ± 0%      25.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      122.0 ± 0%      122.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 3%      52.00 ± 6%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.5 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 1%       1.508M ± 0%       ~ (p=0.589 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 0%       103.2k ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       66.84k ± 1%       66.81k ± 1%       ~ (p=0.699 n=6)
geomean                               218.4k            218.2k       -0.09%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     88.77Ki ± 10%   97.60Ki ± 9%       ~ (p=0.567 n=6)
ZstdEncodeDecodeLowEntropyLong    27.03Ki ±  2%   27.24Ki ± 3%       ~ (p=0.461 n=6)
ZstdEncodeDecodeHighEntropyLong   34.21Ki ±  2%   33.78Ki ± 2%       ~ (p=0.368 n=6)
geomean                           43.46Ki         44.78Ki       +3.05%

                                │  base.txt   │               head.txt               │
                                │  allocs/op  │  allocs/op   vs base                 │
DeflateEncode                     3.000 ± 33%   4.000 ± 25%        ~ (p=0.567 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%        ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%        ~ (p=1.000 n=6) ¹
geomean                           2.621         2.884        +10.06%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       853.0k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.36k ± 0%       53.35k ± 0%       ~ (p=0.139 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=1.000 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.093 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.907 n=6)
geomean                70.44k            70.44k       -0.00%

                 │   base.txt   │              head.txt              │
                 │     B/op     │    B/op     vs base                │
Crc64/64KB         0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/4KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/1KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/BigEndian      0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/LittleEndian   0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                       ²               +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                 │   base.txt   │              head.txt              │
                 │  allocs/op   │ allocs/op   vs base                │
Crc64/64KB         0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/4KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Crc64/1KB          0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/BigEndian      0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
Sum/LittleEndian   0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                       ²               +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/soe
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.029k ± 0%       1.030k ± 0%       ~ (p=0.102 n=6)
EncodeRecord             1.291k ± 2%       1.288k ± 1%       ~ (p=0.937 n=6)
AppendEncodeSmall         862.0 ± 3%        862.3 ± 0%       ~ (p=0.329 n=6)
AppendEncodeRecord       1.105k ± 2%       1.105k ± 0%       ~ (p=0.851 n=6)
geomean                  1.061k            1.060k       -0.03%

                   │  base.txt  │              head.txt              │
                   │    B/op    │    B/op     vs base                │
EncodeSmall          16.00 ± 0%   16.00 ± 0%       ~ (p=1.000 n=6) ¹
EncodeRecord         24.00 ± 0%   24.00 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeSmall    1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeRecord   8.000 ± 0%   8.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean              7.445        7.445       +0.00%
¹ all samples are equal

                   │  base.txt  │              head.txt              │
                   │ allocs/op  │ allocs/op   vs base                │
EncodeSmall          2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeRecord         2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeSmall    1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=6) ¹
AppendEncodeRecord   1.000 ± 0%   1.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean              1.414        1.414       +0.00%
¹ all samples are equal
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
