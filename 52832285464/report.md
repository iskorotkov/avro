## Benchmark report

**Changes over 3%: 2 up, 1 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroGenericEncode` | instructions/op | +494.66% |
| `SuperheroGenericEncode` | B/op | +38.27% |
| `SuperheroGenericEncode` | allocs/op | -66.67% |

`448fc27` (base) vs `d0125c9` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                 │
                                       │ instructions/op │ instructions/op  vs base                │
ArrayEncode_Int32_1B/n=10                    1.660k ± 5%       1.662k ± 1%         ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100                   3.274k ± 2%       3.274k ± 0%         ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 0%       21.87k ± 1%         ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10                    1.733k ± 1%       1.734k ± 1%         ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=100                   3.924k ± 0%       3.926k ± 0%         ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000                  28.35k ± 0%       28.33k ± 0%         ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=10                  2.059k ± 0%       2.060k ± 0%         ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100                 7.036k ± 0%       7.037k ± 0%         ~ (p=0.974 n=6)
ArrayEncode_Int32_Wide/n=1000                59.42k ± 0%       59.42k ± 0%         ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10                    1.663k ± 6%       1.675k ± 2%         ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                   3.263k ± 1%       3.270k ± 0%         ~ (p=0.784 n=6)
ArrayEncode_Int64_1B/n=1000                  21.87k ± 0%       21.88k ± 0%         ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=10                    1.735k ± 2%       1.740k ± 1%         ~ (p=0.974 n=6)
ArrayEncode_Int64_2B/n=100                   3.925k ± 1%       3.923k ± 1%         ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=1000                  28.33k ± 0%       28.31k ± 0%         ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.502k ± 1%       2.499k ± 1%         ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=100                 11.24k ± 0%       11.23k ± 0%         ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%       100.9k ± 1%         ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=10                    3.069k ± 1%       3.075k ± 2%         ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                   5.535k ± 1%       5.514k ± 0%         ~ (p=0.041 n=6)
ArrayDecode_Int32_1B/n=1000                  35.13k ± 0%       34.98k ± 0%         ~ (p=0.026 n=6)
ArrayDecode_Int32_2B/n=10                    3.163k ± 1%       3.159k ± 1%         ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100                   8.536k ± 0%       8.539k ± 0%         ~ (p=0.457 n=6)
ArrayDecode_Int32_2B/n=1000                  70.74k ± 0%       70.65k ± 0%         ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=10                  3.463k ± 0%       3.450k ± 1%         ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=100                 12.10k ± 0%       12.10k ± 0%         ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=1000                111.0k ± 0%       111.2k ± 0%         ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=10                    2.921k ± 1%       2.917k ± 1%         ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                   5.521k ± 1%       5.535k ± 0%         ~ (p=0.260 n=6)
ArrayDecode_Int64_1B/n=1000                  34.50k ± 0%       34.51k ± 0%         ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=10                    3.330k ± 1%       3.325k ± 2%         ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                   8.724k ± 0%       8.725k ± 0%         ~ (p=0.418 n=6)
ArrayDecode_Int64_2B/n=1000                  73.09k ± 0%       72.93k ± 0%         ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=10                  4.298k ± 1%       4.300k ± 1%         ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%       20.61k ± 0%         ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000                195.5k ± 0%       195.4k ± 0%         ~ (p=0.485 n=6)
ArrayDecode_Float32/n=10                     2.645k ± 1%       2.641k ± 2%         ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                    4.480k ± 1%       4.479k ± 1%         ~ (p=0.937 n=6)
ArrayDecode_Float32/n=1000                   26.36k ± 1%       26.27k ± 0%         ~ (p=0.180 n=6)
ArrayDecode_Float64/n=10                     2.741k ± 1%       2.737k ± 1%         ~ (p=0.485 n=6)
ArrayDecode_Float64/n=100                    4.812k ± 0%       4.798k ± 0%         ~ (p=0.037 n=6)
ArrayDecode_Float64/n=1000                   28.92k ± 1%       28.89k ± 0%         ~ (p=0.699 n=6)
ArrayDecode_Bool/n=10                        2.903k ± 1%       2.906k ± 1%         ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                       6.834k ± 0%       6.840k ± 1%         ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                      48.57k ± 1%       48.73k ± 0%         ~ (p=0.240 n=6)
ArrayDecode_String/n=10                      4.632k ± 2%       4.649k ± 1%         ~ (p=0.485 n=6)
ArrayDecode_String/n=100                     20.17k ± 0%       20.16k ± 0%         ~ (p=0.937 n=6)
ArrayDecode_String/n=1000                    182.6k ± 1%       182.5k ± 1%         ~ (p=0.818 n=6)
EmbeddedValDecode                            1.341k ± 2%       1.335k ± 2%         ~ (p=0.162 n=6)
EmbeddedPtrDecode                            1.356k ± 2%       1.343k ± 2%         ~ (p=0.022 n=6)
EmbeddedValEncode                            1.295k ± 5%       1.241k ± 3%         ~ (p=0.065 n=6)
EmbeddedPtrEncode                            1.248k ± 3%       1.256k ± 2%         ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/10              5.047k ± 1%       5.050k ± 1%         ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.85k ± 0%       36.86k ± 0%         ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000            357.8k ± 0%       357.9k ± 0%         ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                 1.169k ± 4%       1.205k ± 7%         ~ (p=0.132 n=6)
EnumEncode/symbols=3/index=2                 1.213k ± 2%       1.223k ± 5%         ~ (p=0.093 n=6)
EnumEncode/symbols=100/index=0               1.143k ± 3%       1.147k ± 6%         ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99              5.383k ± 0%       5.393k ± 1%         ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/10                  19.70k ± 1%       19.49k ± 2%         ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/100                 167.8k ± 2%       172.3k ± 4%         ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/1000                2.086M ± 1%       2.126M ± 3%         ~ (p=0.180 n=6)
MapTextMarshalerEncode/10                    9.263k ± 1%       9.285k ± 1%         ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                   69.02k ± 0%       69.10k ± 0%         ~ (p=0.310 n=6)
MapTextMarshalerEncode/1000                  756.1k ± 1%       755.7k ± 1%         ~ (p=0.485 n=6)
MapTimeKeyEncode/10                          11.87k ± 0%       11.96k ± 1%         ~ (p=0.041 n=6)
MapTimeKeyEncode/100                         94.68k ± 0%       94.66k ± 0%         ~ (p=0.818 n=6)
MapTimeKeyEncode/1000                        944.6k ± 0%       943.9k ± 0%         ~ (p=0.310 n=6)
SuperheroDecode                              3.907k ± 1%       3.907k ± 0%         ~ (p=0.485 n=6)
SuperheroEncode                              3.255k ± 0%       3.249k ± 0%         ~ (p=0.093 n=6)
PartialSuperheroDecode                       1.709k ± 2%       1.698k ± 1%         ~ (p=0.786 n=6)
SuperheroGenericDecode                       41.18k ± 2%       40.78k ± 2%         ~ (p=0.180 n=6)
SuperheroReadNext                            15.29k ± 2%       15.34k ± 1%         ~ (p=0.589 n=6)
SuperheroGenericEncode                       5.076k ± 1%      30.186k ± 2%  +494.66% (p=0.002 n=6)
SuperheroWriteFlush                          2.849k ± 0%       2.848k ± 0%         ~ (p=0.485 n=6)
MapDecode/n=10                               41.46k ± 0%       41.51k ± 0%         ~ (p=0.485 n=6)
MapDecode/n=50                               182.3k ± 1%       181.5k ± 1%         ~ (p=0.394 n=6)
MapDecode/n=200                              813.0k ± 1%       807.4k ± 1%         ~ (p=0.132 n=6)
MapGenericDecode/n=10                        124.0k ± 1%       123.6k ± 0%         ~ (p=0.589 n=6)
MapGenericDecode/n=50                        570.8k ± 1%       569.2k ± 1%         ~ (p=0.485 n=6)
MapGenericDecode/n=200                       2.350M ± 1%       2.345M ± 1%         ~ (p=0.485 n=6)
DecodeSlabSize/128                           69.63k ± 0%       69.59k ± 1%         ~ (p=1.000 n=6)
DecodeSlabSize/512                           65.47k ± 0%       65.43k ± 1%         ~ (p=0.818 n=6)
DecodeSlabSize/1024                          64.77k ± 0%       64.97k ± 0%         ~ (p=0.041 n=6)
DecodeSlabSize/4096                          64.35k ± 0%       64.57k ± 1%    +0.34% (p=0.002 n=6)
EncodeWriteBufSize/128                       49.60k ± 0%       49.62k ± 0%         ~ (p=0.370 n=6)
EncodeWriteBufSize/512                       49.33k ± 0%       49.34k ± 0%         ~ (p=0.818 n=6)
EncodeWriteBufSize/1024                      49.33k ± 0%       49.33k ± 0%         ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                      49.30k ± 0%       49.33k ± 0%         ~ (p=0.240 n=6)
DecodeReadBufSize/128                        77.23k ± 0%       77.25k ± 0%         ~ (p=0.589 n=6)
DecodeReadBufSize/512                        69.42k ± 0%       69.37k ± 0%         ~ (p=0.485 n=6)
DecodeReadBufSize/1024                       68.10k ± 1%       67.97k ± 0%         ~ (p=0.818 n=6)
DecodeReadBufSize/4096                       67.67k ± 0%       67.52k ± 1%         ~ (p=0.699 n=6)
NullableUnionPtrDecode                        991.6 ± 2%        990.7 ± 2%         ~ (p=0.232 n=6)
NullableUnionSliceDecode                     1.120k ± 1%       1.119k ± 2%         ~ (p=0.784 n=6)
SkipUnionRecordDecode                        1.624k ± 1%       1.635k ± 2%         ~ (p=0.781 n=6)
SkipRecursiveUnionDecode                     5.209k ± 0%       5.212k ± 1%         ~ (p=0.589 n=6)
RecursiveRecordDecode                        75.55k ± 1%       74.97k ± 2%         ~ (p=0.589 n=6)
RecursiveReadNext                            2.451M ± 4%       2.448M ± 3%         ~ (p=0.818 n=6)
LargeBlockDecode/long_array                  2.600M ± 0%       2.602M ± 0%         ~ (p=0.589 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.22M ± 0%         ~ (p=0.180 n=6)
LargeBlockDecode/generic_array               83.39M ± 0%       83.37M ± 0%         ~ (p=0.394 n=6)
LargeBlockDecode/map                         85.74M ± 0%       85.65M ± 0%         ~ (p=0.310 n=6)
UnionConverterEncoderBuild/2                 85.34k ± 2%       85.19k ± 2%         ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32                84.71k ± 2%       86.49k ± 4%         ~ (p=0.394 n=6)
UnionMapEncode/long                                            2.975k ± 6%
UnionMapEncode/string                                          2.632k ± 5%
TypeConvertersDecode/hit                                        572.9 ± 0%
TypeConvertersDecode/miss                                       428.7 ± 0%
GenericDecodeWithConverter                                     5.062k ± 1%
NullableUnionConverterDecode/ptr                               2.768k ± 0%
NullableUnionConverterDecode/slice                             2.700k ± 2%
RecursiveArrayDecode                                           243.1k ± 1%
ResolvedRecordDecode                                           1.881k ± 0%
UnionGenericDecode                                             16.54k ± 1%
UnionGenericEncode                                             10.06k ± 2%
UnionMapStructDecode                                           13.34k ± 2%
UnionResolvedStructDecode/registered                           3.844k ± 1%
UnionResolvedStructDecode/unregistered                         12.51k ± 1%
CodecBuildDisableCaching                                       50.72k ± 2%
SchemaParse                                                    537.1k ± 1%
geomean                                      22.41k            19.67k         +1.73%

                                       │    base.txt     │                head.txt                │
                                       │      B/op       │     B/op       vs base                 │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                828.5 ±  0%       829.0 ±  0%        ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                845.5 ±  0%       845.5 ±  0%        ~ (p=0.535 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              857.5 ±  0%       857.5 ±  0%        ~ (p=0.602 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                850.0 ±  0%       849.0 ±  0%        ~ (p=0.431 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                888.5 ± 14%       885.5 ±  0%        ~ (p=0.093 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              970.0 ±  1%       968.5 ±  1%        ~ (p=0.463 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 828.0 ±  0%       827.0 ±  0%        ~ (p=0.366 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 850.5 ±  0%       849.5 ±  0%        ~ (p=0.647 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    816.5 ±  0%       816.0 ±  0%        ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%        ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.379Ki ±  0%     9.379Ki ±  0%        ~ (p=0.537 n=6)
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  1%        ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.336Ki ±  0%     4.332Ki ±  0%        ~ (p=0.450 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            18.00 ±  6%       18.00 ±  6%        ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                645.0 ±  0%       644.5 ±  0%        ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.886Ki ±  0%     4.882Ki ±  0%        ~ (p=0.366 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.83Ki ±  0%        ~ (p=0.299 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.19Ki ±  0%     15.16Ki ±  1%        ~ (p=0.188 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.497Ki ±  0%     2.497Ki ±  0%        ~ (p=0.729 n=6)
MapTimeKeyEncode/1000                    29.91Ki ±  1%     29.76Ki ±  1%        ~ (p=0.545 n=6)
SuperheroDecode                            49.00 ±  2%       50.00 ±  0%        ~ (p=0.061 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%        ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     9.000 ±  0%       9.000 ± 11%        ~ (p=0.455 n=6)
SuperheroGenericDecode                   2.011Ki ±  0%     2.006Ki ±  0%   -0.27% (p=0.002 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%        ~ (p=1.000 n=6)
SuperheroGenericEncode                     81.00 ±  1%      112.00 ±  0%  +38.27% (p=0.002 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.732Ki ±  0%     2.731Ki ±  0%        ~ (p=0.264 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%        ~ (p=0.998 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%        ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.761Ki ±  0%     7.758Ki ±  0%        ~ (p=0.184 n=6)
MapGenericDecode/n=50                    34.12Ki ±  0%     34.14Ki ±  0%        ~ (p=0.071 n=6)
MapGenericDecode/n=200                   149.4Ki ±  0%     149.4Ki ±  0%        ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.167Ki ±  0%     3.167Ki ±  0%        ~ (p=0.656 n=6)
DecodeSlabSize/512                       2.668Ki ±  0%     2.668Ki ±  0%        ~ (p=0.719 n=6)
DecodeSlabSize/1024                      2.602Ki ±  0%     2.601Ki ±  0%        ~ (p=0.961 n=6)
DecodeSlabSize/4096                      2.600Ki ±  0%     2.604Ki ±  0%        ~ (p=0.203 n=6)
EncodeWriteBufSize/128                     47.50 ±  5%       50.00 ±  4%        ~ (p=0.056 n=6)
EncodeWriteBufSize/512                     38.00 ±  8%       38.50 ±  6%        ~ (p=0.656 n=6)
EncodeWriteBufSize/1024                    36.00 ±  6%       37.00 ±  5%        ~ (p=0.145 n=6)
EncodeWriteBufSize/4096                    9.000 ± 11%       9.500 ±  5%        ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.115Ki ±  0%     4.116Ki ±  0%        ~ (p=0.374 n=6)
DecodeReadBufSize/512                    3.951Ki ±  0%     3.951Ki ±  0%        ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.356Ki ±  0%     4.355Ki ±  0%        ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.325Ki ±  0%     7.325Ki ±  0%        ~ (p=0.857 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%        ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%        ~ (p=0.364 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%        ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%        ~ (p=0.212 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%        ~ (p=0.567 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%        ~ (p=0.448 n=6)
UnionConverterEncoderBuild/2             8.062Ki ±  0%     8.062Ki ±  0%        ~ (p=0.457 n=6)
UnionConverterEncoderBuild/32            8.154Ki ±  0%     8.141Ki ±  2%        ~ (p=0.589 n=6)
UnionMapEncode/long                                          2.000 ±  0%
UnionMapEncode/string                                        8.000 ±  0%
TypeConvertersDecode/hit                                     0.000 ±  0%
TypeConvertersDecode/miss                                    0.000 ±  0%
GenericDecodeWithConverter                                   414.0 ±  0%
NullableUnionConverterDecode/ptr                             24.00 ±  0%
NullableUnionConverterDecode/slice                           53.00 ±  0%
RecursiveArrayDecode                                       11.42Ki ±  0%
ResolvedRecordDecode                                         4.000 ± 25%
UnionGenericDecode                                         1.252Ki ±  0%
UnionGenericEncode                                           25.00 ±  4%
UnionMapStructDecode                                         914.0 ±  0%
UnionResolvedStructDecode/registered                         112.0 ±  1%
UnionResolvedStructDecode/unregistered                       897.5 ±  0%
CodecBuildDisableCaching                                   3.775Ki ±  0%
SchemaParse                                                39.93Ki ±  0%
geomean                                                ²                   +0.45%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt                │
                                       │   allocs/op   │  allocs/op    vs base                 │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ±  0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%        ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    3.000 ± 0%      1.000 ±  0%  -66.67% (p=0.002 n=6)
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ± 0%      176.0 ±  0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ±  0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        25.00 ± 0%      25.00 ±  0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        5.000 ± 0%      5.000 ±  0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     28.00 ± 0%      28.00 ±  0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ±  0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ±  0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%        ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%        ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%        ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 2%      52.50 ± 49%        ~ (p=0.212 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%        ~ (p=0.567 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%        ~ (p=0.448 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ±  0%        ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ±  0%        ~ (p=1.000 n=6)
UnionMapEncode/long                                       1.000 ±  0%
UnionMapEncode/string                                     1.000 ±  0%
TypeConvertersDecode/hit                                  0.000 ±  0%
TypeConvertersDecode/miss                                 0.000 ±  0%
GenericDecodeWithConverter                                8.000 ±  0%
NullableUnionConverterDecode/ptr                          3.000 ±  0%
NullableUnionConverterDecode/slice                        2.000 ±  0%
RecursiveArrayDecode                                      122.0 ±  0%
ResolvedRecordDecode                                      0.000 ±  0%
UnionGenericDecode                                        24.00 ±  0%
UnionGenericEncode                                        1.000 ±  0%
UnionMapStructDecode                                      19.00 ±  0%
UnionResolvedStructDecode/registered                      3.000 ±  0%
UnionResolvedStructDecode/unregistered                    17.00 ±  0%
CodecBuildDisableCaching                                  70.00 ±  0%
SchemaParse                                               738.0 ±  0%
geomean                                              ²                  -1.05%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 1%       1.512M ± 0%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong        103.6k ± 1%       103.8k ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       66.57k ± 2%       66.92k ± 3%       ~ (p=0.394 n=6)
geomean                               218.2k            219.0k       +0.37%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     88.77Ki ± 10%   88.77Ki ± 49%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong    27.21Ki ±  3%   26.99Ki ± 16%       ~ (p=0.563 n=6)
ZstdEncodeDecodeHighEntropyLong   33.88Ki ±  1%   33.95Ki ± 21%       ~ (p=0.937 n=6)
geomean                           43.42Ki         43.33Ki        -0.20%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     3.000 ± 33%   3.000 ± 33%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.621         2.621        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       852.6k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.36k ± 0%       53.34k ± 0%       ~ (p=0.589 n=6)
Crc64/1KB              13.39k ± 0%       13.38k ± 0%       ~ (p=0.013 n=6)
Sum/BigEndian          53.35k ± 0%       53.32k ± 0%       ~ (p=0.223 n=6)
Sum/LittleEndian       53.35k ± 0%       53.33k ± 0%       ~ (p=0.589 n=6)
geomean                70.44k            70.41k       -0.04%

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
EncodeSmall              1.029k ± 0%       1.028k ± 0%       ~ (p=0.485 n=6)
EncodeRecord             1.287k ± 2%       1.292k ± 1%       ~ (p=0.310 n=6)
AppendEncodeSmall         862.5 ± 3%        861.3 ± 0%       ~ (p=0.039 n=6)
AppendEncodeRecord       1.106k ± 2%       1.105k ± 0%       ~ (p=0.195 n=6)
geomean                  1.060k            1.060k       +0.02%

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
