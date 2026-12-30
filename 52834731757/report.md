## Benchmark report

**Changes over 3%: 2 up, 1 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroGenericEncode` | instructions/op | +503.16% |
| `SuperheroGenericEncode` | B/op | +34.94% |
| `SuperheroGenericEncode` | allocs/op | -66.67% |

`448fc27` (base) vs `c9fb4f2` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                 │
                                       │ instructions/op │ instructions/op  vs base                │
ArrayEncode_Int32_1B/n=10                    1.677k ± 2%       1.675k ± 1%         ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100                   3.275k ± 0%       3.270k ± 0%         ~ (p=0.104 n=6)
ArrayEncode_Int32_1B/n=1000                  21.89k ± 0%       21.91k ± 0%         ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=10                    1.755k ± 2%       1.726k ± 2%         ~ (p=0.065 n=6)
ArrayEncode_Int32_2B/n=100                   3.925k ± 0%       3.919k ± 0%         ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=1000                  28.38k ± 0%       28.42k ± 0%         ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=10                  2.048k ± 1%       2.054k ± 1%         ~ (p=0.853 n=6)
ArrayEncode_Int32_Wide/n=100                 7.040k ± 0%       7.043k ± 0%         ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=1000                59.48k ± 0%       59.46k ± 0%         ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=10                    1.720k ± 3%       1.723k ± 3%         ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=100                   3.275k ± 2%       3.265k ± 0%         ~ (p=0.017 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%       21.89k ± 0%         ~ (p=0.853 n=6)
ArrayEncode_Int64_2B/n=10                    1.739k ± 1%       1.735k ± 1%         ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=100                   3.930k ± 0%       3.920k ± 0%         ~ (p=0.145 n=6)
ArrayEncode_Int64_2B/n=1000                  28.34k ± 0%       28.34k ± 0%         ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                  2.493k ± 1%       2.497k ± 1%         ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 1%       11.26k ± 0%         ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=1000                101.3k ± 0%       101.3k ± 0%         ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=10                    3.232k ± 6%       3.111k ± 7%         ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=100                   5.532k ± 1%       5.541k ± 2%         ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=1000                  35.15k ± 1%       35.21k ± 1%         ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                    3.181k ± 4%       3.185k ± 1%         ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                   8.550k ± 0%       8.513k ± 1%         ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=1000                  70.95k ± 0%       70.86k ± 0%         ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                  3.449k ± 1%       3.461k ± 1%         ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 1%       12.13k ± 0%         ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=1000                111.0k ± 0%       111.2k ± 0%         ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=10                    2.933k ± 2%       2.935k ± 1%         ~ (p=0.855 n=6)
ArrayDecode_Int64_1B/n=100                   5.525k ± 1%       5.520k ± 1%         ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000                  34.60k ± 0%       34.50k ± 0%         ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=10                    3.350k ± 1%       3.348k ± 1%         ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                   8.703k ± 0%       8.672k ± 1%         ~ (p=0.065 n=6)
ArrayDecode_Int64_2B/n=1000                  73.38k ± 1%       73.01k ± 0%         ~ (p=0.017 n=6)
ArrayDecode_Int64_Wide/n=10                  4.303k ± 1%       4.305k ± 0%         ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=100                 20.56k ± 0%       20.60k ± 0%         ~ (p=0.121 n=6)
ArrayDecode_Int64_Wide/n=1000                196.5k ± 0%       195.6k ± 1%         ~ (p=0.310 n=6)
ArrayDecode_Float32/n=10                     2.657k ± 1%       2.661k ± 1%         ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                    4.464k ± 1%       4.470k ± 1%         ~ (p=0.937 n=6)
ArrayDecode_Float32/n=1000                   26.40k ± 0%       26.33k ± 0%         ~ (p=0.093 n=6)
ArrayDecode_Float64/n=10                     2.769k ± 2%       2.753k ± 1%         ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100                    4.807k ± 1%       4.797k ± 1%         ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000                   29.08k ± 1%       29.03k ± 1%         ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                        2.947k ± 2%       2.927k ± 1%         ~ (p=0.240 n=6)
ArrayDecode_Bool/n=100                       6.814k ± 0%       6.810k ± 1%         ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                      48.82k ± 0%       48.91k ± 1%         ~ (p=0.818 n=6)
ArrayDecode_String/n=10                      4.624k ± 2%       4.703k ± 2%         ~ (p=0.093 n=6)
ArrayDecode_String/n=100                     20.21k ± 1%       20.08k ± 1%         ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                    183.2k ± 1%       182.9k ± 1%         ~ (p=0.394 n=6)
EmbeddedValDecode                            1.379k ± 2%       1.354k ± 1%         ~ (p=0.013 n=6)
EmbeddedPtrDecode                            1.352k ± 2%       1.354k ± 2%         ~ (p=0.667 n=6)
EmbeddedValEncode                            1.322k ± 6%       1.267k ± 5%         ~ (p=0.310 n=6)
EmbeddedPtrEncode                            1.259k ± 2%       1.249k ± 3%         ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10              5.108k ± 5%       5.105k ± 2%         ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100             36.95k ± 0%       36.95k ± 0%         ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000            358.6k ± 0%       359.0k ± 0%         ~ (p=0.240 n=6)
EnumEncode/symbols=3/index=0                 1.202k ± 6%       1.195k ± 7%         ~ (p=0.420 n=6)
EnumEncode/symbols=3/index=2                 1.232k ± 8%       1.256k ± 5%         ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0               1.147k ± 3%       1.151k ± 7%         ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99              5.418k ± 0%       5.434k ± 1%         ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/10                  19.96k ± 3%       19.83k ± 3%         ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100                 174.4k ± 2%       173.7k ± 1%         ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/1000                2.169M ± 5%       2.176M ± 1%         ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                    9.347k ± 1%       9.373k ± 3%         ~ (p=0.619 n=6)
MapTextMarshalerEncode/100                   69.05k ± 0%       69.06k ± 1%         ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000                  757.8k ± 1%       757.6k ± 0%         ~ (p=0.818 n=6)
MapTimeKeyEncode/10                          12.12k ± 2%       12.08k ± 2%         ~ (p=0.900 n=6)
MapTimeKeyEncode/100                         94.91k ± 1%       94.84k ± 0%         ~ (p=0.485 n=6)
MapTimeKeyEncode/1000                        947.2k ± 1%       945.8k ± 1%         ~ (p=0.093 n=6)
SuperheroDecode                              3.967k ± 1%       3.977k ± 1%         ~ (p=0.589 n=6)
SuperheroEncode                              3.267k ± 1%       3.282k ± 1%         ~ (p=0.180 n=6)
PartialSuperheroDecode                       1.711k ± 1%       1.721k ± 1%         ~ (p=0.240 n=6)
SuperheroGenericDecode                       42.14k ± 2%       41.31k ± 2%         ~ (p=0.180 n=6)
SuperheroReadNext                            15.72k ± 6%       15.43k ± 3%         ~ (p=0.093 n=6)
SuperheroGenericEncode                       5.099k ± 2%      30.757k ± 1%  +503.16% (p=0.002 n=6)
SuperheroWriteFlush                          2.842k ± 1%       2.854k ± 2%         ~ (p=0.132 n=6)
MapDecode/n=10                               41.93k ± 2%       42.09k ± 1%         ~ (p=0.589 n=6)
MapDecode/n=50                               181.7k ± 1%       181.4k ± 2%         ~ (p=0.937 n=6)
MapDecode/n=200                              813.7k ± 1%       814.1k ± 1%         ~ (p=0.818 n=6)
MapGenericDecode/n=10                        127.2k ± 1%       126.8k ± 1%         ~ (p=0.937 n=6)
MapGenericDecode/n=50                        569.7k ± 1%       574.4k ± 2%         ~ (p=0.180 n=6)
MapGenericDecode/n=200                       2.356M ± 1%       2.354M ± 1%         ~ (p=0.485 n=6)
DecodeSlabSize/128                           70.51k ± 0%       70.30k ± 1%         ~ (p=0.240 n=6)
DecodeSlabSize/512                           66.00k ± 1%       65.89k ± 0%         ~ (p=0.394 n=6)
DecodeSlabSize/1024                          65.35k ± 1%       65.43k ± 1%         ~ (p=0.485 n=6)
DecodeSlabSize/4096                          65.13k ± 1%       64.88k ± 0%         ~ (p=0.015 n=6)
EncodeWriteBufSize/128                       50.01k ± 0%       49.99k ± 1%         ~ (p=0.699 n=6)
EncodeWriteBufSize/512                       49.61k ± 0%       49.58k ± 0%         ~ (p=0.026 n=6)
EncodeWriteBufSize/1024                      49.59k ± 0%       49.57k ± 0%         ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                      49.54k ± 0%       49.54k ± 0%         ~ (p=0.937 n=6)
DecodeReadBufSize/128                        77.81k ± 0%       78.00k ± 0%         ~ (p=0.093 n=6)
DecodeReadBufSize/512                        69.72k ± 1%       70.03k ± 1%         ~ (p=0.699 n=6)
DecodeReadBufSize/1024                       68.51k ± 0%       68.47k ± 1%         ~ (p=0.937 n=6)
DecodeReadBufSize/4096                       68.07k ± 1%       68.06k ± 1%         ~ (p=1.000 n=6)
NullableUnionPtrDecode                        993.0 ± 2%        992.0 ± 2%         ~ (p=0.022 n=6)
NullableUnionSliceDecode                     1.133k ± 4%       1.121k ± 2%         ~ (p=0.310 n=6)
SkipUnionRecordDecode                        1.620k ± 1%       1.618k ± 1%         ~ (p=0.420 n=6)
SkipRecursiveUnionDecode                     5.211k ± 0%       5.204k ± 1%         ~ (p=0.699 n=6)
RecursiveRecordDecode                        76.47k ± 2%       75.01k ± 1%         ~ (p=0.065 n=6)
RecursiveReadNext                            2.504M ± 3%       2.455M ± 1%         ~ (p=0.065 n=6)
LargeBlockDecode/long_array                  2.600M ± 0%       2.599M ± 0%         ~ (p=0.699 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%         ~ (p=0.394 n=6)
LargeBlockDecode/generic_array               83.34M ± 0%       83.32M ± 0%         ~ (p=0.589 n=6)
LargeBlockDecode/map                         85.71M ± 0%       85.78M ± 0%         ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                 85.87k ± 3%       84.76k ± 2%         ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32                88.49k ± 2%       88.20k ± 2%         ~ (p=0.699 n=6)
UnionMapEncode/long                                            3.136k ± 8%
UnionMapEncode/string                                          2.749k ± 6%
TypeConvertersDecode/hit                                        580.0 ± 1%
TypeConvertersDecode/miss                                       429.1 ± 0%
GenericDecodeWithConverter                                     5.130k ± 1%
NullableUnionConverterDecode/ptr                               2.785k ± 4%
NullableUnionConverterDecode/slice                             2.724k ± 3%
RecursiveArrayDecode                                           243.1k ± 1%
ResolvedRecordDecode                                           1.883k ± 1%
UnionGenericDecode                                             16.91k ± 2%
UnionGenericEncode                                             10.35k ± 2%
UnionMapStructDecode                                           13.61k ± 2%
UnionResolvedStructDecode/registered                           3.926k ± 2%
UnionResolvedStructDecode/unregistered                         12.65k ± 1%
CodecBuildDisableCaching                                       50.24k ± 3%
SchemaParse                                                    541.7k ± 2%
geomean                                      22.56k            19.79k         +1.51%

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
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                854.5 ± 14%       847.0 ±  1%        ~ (p=0.773 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                879.5 ± 10%       879.5 ±  1%        ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              901.0 ±  0%       902.0 ±  0%        ~ (p=0.887 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                885.0 ±  0%       884.5 ±  1%        ~ (p=0.827 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                954.5 ±  0%       953.5 ±  2%        ~ (p=0.965 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.087Ki ±  1%     1.087Ki ±  2%        ~ (p=0.565 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 843.0 ±  0%       844.0 ±  0%        ~ (p=0.045 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 887.0 ±  1%       887.5 ±  0%        ~ (p=0.994 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6)
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.5 ±  0%       824.5 ±  3%        ~ (p=0.708 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%        ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%        ~ (p=0.455 n=6)
ArrayDecode_String/n=1000                9.827Ki ±  4%     9.827Ki ±  4%        ~ (p=0.833 n=6)
EmbeddedValDecode                          7.000 ± 14%       6.000 ±  0%        ~ (p=0.015 n=6)
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 17%        ~ (p=0.455 n=6)
EmbeddedValEncode                          16.00 ±  6%       16.00 ±  0%        ~ (p=1.000 n=6)
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            74.00 ±  4%       73.00 ±  1%        ~ (p=0.011 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.393Ki ±  0%        ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.0 ±  0%       648.0 ±  0%        ~ (p=0.286 n=6)
MapTextUnmarshalerDecode/100             4.882Ki ±  0%     4.875Ki ±  0%        ~ (p=0.628 n=6)
MapTextUnmarshalerDecode/1000            96.73Ki ±  0%     97.00Ki ±  0%        ~ (p=0.617 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.17Ki ±  1%     16.17Ki ±  1%        ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.528Ki ±  0%     2.530Ki ±  0%        ~ (p=0.234 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  3%     34.47Ki ±  3%        ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  2%        ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%        ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.50 ±  5%        ~ (p=0.182 n=6)
SuperheroGenericDecode                   2.034Ki ±  0%     2.021Ki ±  0%   -0.62% (p=0.002 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%        ~ (p=1.000 n=6)
SuperheroGenericEncode                     83.00 ±  1%      112.00 ±  0%  +34.94% (p=0.002 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.746Ki ±  1%     2.749Ki ±  0%        ~ (p=0.377 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.23Ki ±  0%        ~ (p=0.582 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%        ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.781Ki ±  0%     7.788Ki ±  0%        ~ (p=0.370 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.08Ki ±  0%        ~ (p=0.123 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%        ~ (p=0.455 n=6)
DecodeSlabSize/128                       3.206Ki ±  0%     3.201Ki ±  0%        ~ (p=0.110 n=6)
DecodeSlabSize/512                       2.702Ki ±  0%     2.701Ki ±  0%        ~ (p=0.320 n=6)
DecodeSlabSize/1024                      2.635Ki ±  0%     2.633Ki ±  0%        ~ (p=0.032 n=6)
DecodeSlabSize/4096                      2.628Ki ±  1%     2.633Ki ±  0%        ~ (p=0.634 n=6)
EncodeWriteBufSize/128                     92.50 ±  6%       90.00 ±  4%        ~ (p=0.437 n=6)
EncodeWriteBufSize/512                     73.00 ±  3%       72.00 ±  3%        ~ (p=0.193 n=6)
EncodeWriteBufSize/1024                    69.00 ±  3%       69.00 ±  3%        ~ (p=0.998 n=6)
EncodeWriteBufSize/4096                    18.00 ±  0%       18.00 ±  0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                    4.156Ki ±  0%     4.159Ki ±  0%        ~ (p=0.015 n=6)
DecodeReadBufSize/512                    3.985Ki ±  0%     3.985Ki ±  0%        ~ (p=0.903 n=6)
DecodeReadBufSize/1024                   4.388Ki ±  0%     4.390Ki ±  0%        ~ (p=0.056 n=6)
DecodeReadBufSize/4096                   7.357Ki ±  0%     7.357Ki ±  0%        ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.500 ± 20%        ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%        ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%        ~ (p=0.574 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%        ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%        ~ (p=0.680 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%        ~ (p=0.080 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%        ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2             8.067Ki ±  1%     8.064Ki ±  1%        ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32            8.206Ki ±  1%     8.193Ki ±  1%        ~ (p=0.699 n=6)
UnionMapEncode/long                                          3.000 ±  0%
UnionMapEncode/string                                        8.000 ±  0%
TypeConvertersDecode/hit                                     0.000 ±  0%
TypeConvertersDecode/miss                                    0.000 ±  0%
GenericDecodeWithConverter                                   415.0 ±  0%
NullableUnionConverterDecode/ptr                             24.00 ±  0%
NullableUnionConverterDecode/slice                           53.00 ±  0%
RecursiveArrayDecode                                       11.44Ki ±  0%
ResolvedRecordDecode                                         4.000 ± 25%
UnionGenericDecode                                         1.254Ki ±  0%
UnionGenericEncode                                           26.00 ±  4%
UnionMapStructDecode                                         917.5 ±  0%
UnionResolvedStructDecode/registered                         113.5 ±  1%
UnionResolvedStructDecode/unregistered                       900.0 ±  0%
CodecBuildDisableCaching                                   3.783Ki ±  0%
SchemaParse                                                39.92Ki ±  0%
geomean                                                ²                   -0.06%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt               │
                                       │   allocs/op   │  allocs/op   vs base                 │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ± 0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ± 0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ± 0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ± 0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ± 0%        ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ± 0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ± 0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ± 0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     5.000 ± 0%      5.000 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    3.000 ± 0%      1.000 ± 0%  -66.67% (p=0.002 n=6)
SuperheroWriteFlush                       0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.50 ± 1%      57.00 ± 2%        ~ (p=0.545 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%        ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%        ~ (p=0.455 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ± 0%        ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%        ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%        ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 2%      53.50 ± 5%        ~ (p=0.680 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%        ~ (p=0.080 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%        ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.5 ± 0%        ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32             202.5 ± 0%      202.0 ± 0%        ~ (p=0.545 n=6)
UnionMapEncode/long                                       1.000 ± 0%
UnionMapEncode/string                                     1.000 ± 0%
TypeConvertersDecode/hit                                  0.000 ± 0%
TypeConvertersDecode/miss                                 0.000 ± 0%
GenericDecodeWithConverter                                8.000 ± 0%
NullableUnionConverterDecode/ptr                          3.000 ± 0%
NullableUnionConverterDecode/slice                        2.000 ± 0%
RecursiveArrayDecode                                      123.0 ± 0%
ResolvedRecordDecode                                      0.000 ± 0%
UnionGenericDecode                                        24.00 ± 0%
UnionGenericEncode                                        1.000 ± 0%
UnionMapStructDecode                                      19.00 ± 0%
UnionResolvedStructDecode/registered                      3.000 ± 0%
UnionResolvedStructDecode/unregistered                    17.00 ± 0%
CodecBuildDisableCaching                                  70.00 ± 0%
SchemaParse                                               738.0 ± 0%
geomean                                              ²                 -1.03%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.502M ± 0%       1.504M ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        105.3k ± 2%       104.3k ± 3%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       67.67k ± 1%       67.23k ± 3%       ~ (p=0.180 n=6)
geomean                               220.4k            219.3k       -0.52%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 55%   168.2Ki ± 63%       ~ (p=0.652 n=6)
ZstdEncodeDecodeLowEntropyLong    36.46Ki ± 23%   36.59Ki ± 91%       ~ (p=0.970 n=6)
ZstdEncodeDecodeHighEntropyLong   36.37Ki ±  6%   36.23Ki ±  7%       ~ (p=0.848 n=6)
geomean                           60.65Ki         60.64Ki        -0.02%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     5.000 ± 40%   5.000 ± 60%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           3.107         3.107        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.416 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.394 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.792 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.900 n=6)
geomean                70.45k            70.45k       -0.00%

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
                   │    head.txt     │
                   │ instructions/op │
EncodeSmall              1.055k ± 4%
EncodeRecord             1.341k ± 5%
AppendEncodeSmall         869.5 ± 0%
AppendEncodeRecord       1.111k ± 0%
geomean                  1.081k

                   │  head.txt  │
                   │    B/op    │
EncodeSmall          16.00 ± 0%
EncodeRecord         24.00 ± 0%
AppendEncodeSmall    1.000 ± 0%
AppendEncodeRecord   8.000 ± 0%
geomean              7.445

                   │  head.txt  │
                   │ allocs/op  │
EncodeSmall          2.000 ± 0%
EncodeRecord         2.000 ± 0%
AppendEncodeSmall    1.000 ± 0%
AppendEncodeRecord   1.000 ± 0%
geomean              1.414
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
