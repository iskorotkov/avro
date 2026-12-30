## Benchmark report

**Changes over 3%: 1 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `EnumEncode/symbols=3/index=2` | instructions/op | +3.76% |

`ddf0165` (base) vs `d8028bb` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │               head.txt                │
                                       │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10                    1.682k ± 3%       1.674k ± 2%       ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=100                   3.262k ± 0%       3.278k ± 0%  +0.50% (p=0.004 n=6)
ArrayEncode_Int32_1B/n=1000                  21.92k ± 0%       21.85k ± 0%       ~ (p=0.065 n=6)
ArrayEncode_Int32_2B/n=10                    1.724k ± 1%       1.748k ± 2%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=100                   3.921k ± 1%       3.937k ± 0%       ~ (p=0.026 n=6)
ArrayEncode_Int32_2B/n=1000                  28.40k ± 0%       28.34k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=10                  2.053k ± 1%       2.050k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100                 7.048k ± 0%       7.047k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000                59.40k ± 1%       59.56k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=10                    1.716k ± 4%       1.701k ± 3%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=100                   3.278k ± 2%       3.271k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=1000                  21.93k ± 0%       21.92k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                    1.735k ± 2%       1.743k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                   3.920k ± 0%       3.929k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=1000                  28.39k ± 0%       28.39k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.500k ± 1%       2.494k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=100                 11.27k ± 0%       11.25k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%       101.2k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=10                    3.116k ± 3%       3.114k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=100                   5.539k ± 1%       5.513k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=1000                  35.22k ± 0%       35.27k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=10                    3.177k ± 2%       3.193k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=100                   8.519k ± 0%       8.557k ± 0%       ~ (p=0.015 n=6)
ArrayDecode_Int32_2B/n=1000                  71.19k ± 0%       71.15k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                  3.464k ± 1%       3.459k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 0%       12.10k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=1000                111.6k ± 1%       111.6k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                    2.916k ± 1%       2.954k ± 2%  +1.31% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100                   5.503k ± 1%       5.533k ± 1%  +0.55% (p=0.004 n=6)
ArrayDecode_Int64_1B/n=1000                  34.65k ± 1%       34.63k ± 1%       ~ (p=0.981 n=6)
ArrayDecode_Int64_2B/n=10                    3.350k ± 1%       3.335k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=100                   8.679k ± 1%       8.726k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=1000                  73.44k ± 1%       73.49k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=10                  4.302k ± 1%       4.298k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.65k ± 0%       20.60k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_Wide/n=1000                196.9k ± 1%       196.9k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                     2.664k ± 1%       2.650k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100                    4.481k ± 1%       4.460k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=1000                   26.36k ± 1%       26.38k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                     2.739k ± 2%       2.739k ± 1%       ~ (p=0.788 n=6)
ArrayDecode_Float64/n=100                    4.797k ± 1%       4.817k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                   29.04k ± 1%       29.10k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=10                        2.931k ± 2%       2.946k ± 2%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=100                       6.800k ± 2%       6.838k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                      48.97k ± 1%       49.01k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                      4.696k ± 1%       4.628k ± 1%  -1.44% (p=0.009 n=6)
ArrayDecode_String/n=100                     20.14k ± 1%       20.16k ± 0%       ~ (p=0.974 n=6)
ArrayDecode_String/n=1000                    183.3k ± 1%       183.8k ± 1%       ~ (p=0.310 n=6)
UnionMapEncode/long                          3.185k ± 6%       3.037k ± 7%       ~ (p=0.240 n=6)
UnionMapEncode/string                        2.744k ± 3%       2.744k ± 7%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                      572.5 ± 1%        576.9 ± 1%       ~ (p=0.180 n=6)
TypeConvertersDecode/miss                     429.1 ± 0%        429.1 ± 0%       ~ (p=0.844 n=6)
GenericDecodeWithConverter                   5.127k ± 1%       5.101k ± 1%       ~ (p=0.093 n=6)
NullableUnionConverterDecode/ptr             2.782k ± 3%       2.784k ± 3%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/slice           2.708k ± 1%       2.710k ± 3%       ~ (p=0.699 n=6)
EmbeddedValDecode                            1.340k ± 2%       1.342k ± 2%       ~ (p=0.180 n=6)
EmbeddedPtrDecode                            1.350k ± 0%       1.351k ± 2%       ~ (p=0.095 n=6)
EmbeddedValEncode                            1.259k ± 3%       1.258k ± 5%       ~ (p=0.623 n=6)
EmbeddedPtrEncode                            1.261k ± 2%       1.238k ± 2%       ~ (p=0.368 n=6)
EnumArrayTextMarshalerEncode/10              5.146k ± 2%       5.159k ± 3%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.94k ± 1%       36.96k ± 0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000            358.7k ± 0%       359.0k ± 0%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0                 1.157k ± 5%       1.200k ± 4%       ~ (p=0.180 n=6)
EnumEncode/symbols=3/index=2                 1.222k ± 2%       1.267k ± 4%  +3.76% (p=0.009 n=6)
EnumEncode/symbols=100/index=0               1.150k ± 2%       1.159k ± 6%       ~ (p=0.093 n=6)
EnumEncode/symbols=100/index=99              5.443k ± 1%       5.434k ± 1%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                  20.00k ± 4%       19.91k ± 1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100                 174.1k ± 1%       174.4k ± 0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/1000                2.178M ± 4%       2.173M ± 3%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                    9.363k ± 2%       9.373k ± 1%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/100                   69.22k ± 1%       69.12k ± 0%       ~ (p=0.223 n=6)
MapTextMarshalerEncode/1000                  760.4k ± 1%       757.7k ± 1%       ~ (p=0.485 n=6)
MapTimeKeyEncode/10                          12.04k ± 1%       12.11k ± 4%       ~ (p=0.394 n=6)
MapTimeKeyEncode/100                         94.85k ± 0%       94.91k ± 0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                        946.7k ± 0%       949.9k ± 0%       ~ (p=0.026 n=6)
SuperheroDecode                              3.968k ± 1%       3.985k ± 1%       ~ (p=0.589 n=6)
SuperheroEncode                              3.267k ± 1%       3.276k ± 1%       ~ (p=0.699 n=6)
PartialSuperheroDecode                       1.723k ± 1%       1.723k ± 1%       ~ (p=0.619 n=6)
SuperheroGenericDecode                       41.74k ± 1%       41.34k ± 1%       ~ (p=0.026 n=6)
SuperheroReadNext                            15.45k ± 3%       15.87k ± 2%       ~ (p=0.026 n=6)
SuperheroGenericEncode                       30.35k ± 2%       30.39k ± 3%       ~ (p=0.818 n=6)
SuperheroWriteFlush                          2.851k ± 1%       2.853k ± 1%       ~ (p=0.556 n=6)
MapDecode/n=10                               42.07k ± 1%       42.35k ± 1%       ~ (p=0.310 n=6)
MapDecode/n=50                               182.2k ± 1%       181.7k ± 1%       ~ (p=0.485 n=6)
MapDecode/n=200                              812.7k ± 1%       813.6k ± 2%       ~ (p=0.818 n=6)
MapGenericDecode/n=10                        126.8k ± 1%       126.7k ± 2%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                        567.6k ± 2%       572.9k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                       2.365M ± 0%       2.357M ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/128                           70.40k ± 1%       70.36k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/512                           66.00k ± 1%       66.02k ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                          65.29k ± 0%       65.50k ± 1%       ~ (p=0.093 n=6)
DecodeSlabSize/4096                          65.19k ± 1%       65.02k ± 1%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                       50.13k ± 1%       50.11k ± 1%       ~ (p=0.485 n=6)
EncodeWriteBufSize/512                       49.62k ± 0%       49.62k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/1024                      49.61k ± 0%       49.59k ± 0%       ~ (p=0.132 n=6)
EncodeWriteBufSize/4096                      49.56k ± 0%       49.55k ± 0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                        78.17k ± 0%       78.28k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/512                        69.92k ± 0%       69.94k ± 1%       ~ (p=0.818 n=6)
DecodeReadBufSize/1024                       68.48k ± 1%       68.63k ± 1%       ~ (p=0.589 n=6)
DecodeReadBufSize/4096                       68.42k ± 1%       68.16k ± 0%       ~ (p=0.240 n=6)
NullableUnionPtrDecode                        992.5 ± 0%        992.0 ± 2%       ~ (p=0.210 n=6)
NullableUnionSliceDecode                     1.134k ± 2%       1.135k ± 2%       ~ (p=0.420 n=6)
SkipUnionRecordDecode                        1.630k ± 1%       1.631k ± 1%       ~ (p=0.818 n=6)
SkipRecursiveUnionDecode                     5.224k ± 0%       5.212k ± 0%       ~ (p=0.485 n=6)
RecursiveRecordDecode                        75.28k ± 1%       76.50k ± 2%  +1.61% (p=0.002 n=6)
RecursiveArrayDecode                         245.2k ± 1%       244.0k ± 1%       ~ (p=0.589 n=6)
ResolvedRecordDecode                         1.883k ± 1%       1.884k ± 1%       ~ (p=0.310 n=6)
RecursiveReadNext                            2.504M ± 6%       2.546M ± 6%       ~ (p=0.310 n=6)
LargeBlockDecode/long_array                  2.603M ± 1%       2.602M ± 1%       ~ (p=0.589 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/generic_array               83.29M ± 0%       83.34M ± 0%       ~ (p=0.240 n=6)
LargeBlockDecode/map                         85.74M ± 0%       85.82M ± 0%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/2                 84.01k ± 2%       86.04k ± 1%       ~ (p=0.015 n=6)
UnionConverterEncoderBuild/32                88.56k ± 2%       88.86k ± 2%       ~ (p=0.818 n=6)
UnionGenericDecode                           16.88k ± 1%       16.84k ± 1%       ~ (p=1.000 n=6)
UnionGenericEncode                           10.36k ± 1%       10.48k ± 3%       ~ (p=0.180 n=6)
UnionMapStructDecode                         13.52k ± 1%       13.56k ± 1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/registered         3.916k ± 1%       3.903k ± 2%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered       12.63k ± 2%       12.71k ± 2%       ~ (p=0.485 n=6)
CodecBuildDisableCaching                     50.43k ± 4%       50.80k ± 2%       ~ (p=0.818 n=6)
SchemaParse                                  542.7k ± 3%       537.9k ± 3%       ~ (p=0.394 n=6)
geomean                                      19.80k            19.82k       +0.13%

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
ArrayDecode_Int32_1B/n=1000                850.0 ±  0%       850.5 ±  0%       ~ (p=0.242 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                882.5 ±  0%       886.0 ±  0%       ~ (p=0.013 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              909.5 ±  0%       912.0 ±  1%       ~ (p=0.219 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                892.5 ±  3%       892.0 ±  1%       ~ (p=0.950 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=1000                966.5 ±  6%       970.0 ±  1%       ~ (p=0.621 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.120Ki ±  5%     1.124Ki ±  4%       ~ (p=0.781 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 845.0 ±  0%       846.0 ±  0%       ~ (p=0.251 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 888.5 ±  1%       892.0 ±  3%       ~ (p=0.052 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    825.5 ±  0%       826.0 ±  0%       ~ (p=0.182 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.801Ki ±  0%     1.801Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.897Ki ±  0%     9.917Ki ±  2%       ~ (p=0.275 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ± 33%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       74.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.393Ki ±  0%     4.398Ki ±  0%       ~ (p=0.152 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            20.00 ±  5%       19.50 ±  3%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                648.5 ±  0%       648.5 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.888Ki ±  0%     4.889Ki ±  0%       ~ (p=0.340 n=6)
MapTextUnmarshalerDecode/1000            96.67Ki ±  0%     96.67Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.5 ±  0%       345.0 ±  0%       ~ (p=0.182 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  2%     16.36Ki ±  2%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.531Ki ±  0%       ~ (p=0.526 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  3%     35.61Ki ±  3%       ~ (p=0.567 n=6)
SuperheroDecode                            53.00 ±  0%       53.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     11.00 ±  9%       10.00 ± 10%       ~ (p=0.242 n=6)
SuperheroGenericDecode                   2.021Ki ±  0%     2.021Ki ±  0%       ~ (p=0.301 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=0.273 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.749Ki ±  0%     2.748Ki ±  0%       ~ (p=0.781 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.25Ki ±  0%       ~ (p=0.786 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=0.545 n=6)
MapGenericDecode/n=10                    7.779Ki ±  0%     7.781Ki ±  0%       ~ (p=0.630 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.15Ki ±  0%       ~ (p=0.383 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                       3.207Ki ±  0%     3.208Ki ±  0%       ~ (p=0.829 n=6)
DecodeSlabSize/512                       2.705Ki ±  0%     2.705Ki ±  0%       ~ (p=0.961 n=6)
DecodeSlabSize/1024                      2.638Ki ±  0%     2.636Ki ±  0%       ~ (p=0.745 n=6)
DecodeSlabSize/4096                      2.640Ki ±  0%     2.635Ki ±  0%       ~ (p=0.515 n=6)
EncodeWriteBufSize/128                     98.00 ±  8%       98.00 ±  4%       ~ (p=0.998 n=6)
EncodeWriteBufSize/512                     77.00 ±  6%       78.00 ±  6%       ~ (p=0.297 n=6)
EncodeWriteBufSize/1024                    73.00 ±  4%       72.00 ±  4%       ~ (p=0.610 n=6)
EncodeWriteBufSize/4096                    19.00 ±  5%       18.50 ±  3%       ~ (p=0.121 n=6)
DecodeReadBufSize/128                    4.162Ki ±  0%     4.162Ki ±  0%       ~ (p=0.448 n=6)
DecodeReadBufSize/512                    3.990Ki ±  0%     3.988Ki ±  0%       ~ (p=0.214 n=6)
DecodeReadBufSize/1024                   4.392Ki ±  0%     4.393Ki ±  0%       ~ (p=0.710 n=6)
DecodeReadBufSize/4096                   7.360Ki ±  0%     7.361Ki ±  0%       ~ (p=0.597 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.037 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.301 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.385 n=6)
UnionConverterEncoderBuild/2             8.025Ki ±  1%     8.078Ki ±  0%       ~ (p=0.028 n=6)
UnionConverterEncoderBuild/32            8.248Ki ±  1%     8.197Ki ±  1%       ~ (p=0.030 n=6)
UnionGenericDecode                       1.256Ki ±  0%     1.255Ki ±  0%       ~ (p=0.773 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       917.0 ±  0%       918.0 ±  0%       ~ (p=0.054 n=6)
UnionResolvedStructDecode/registered       114.0 ±  1%       113.0 ±  1%       ~ (p=0.242 n=6)
UnionResolvedStructDecode/unregistered     900.5 ±  0%       901.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.784Ki ±  0%     3.784Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.92Ki ±  0%     39.94Ki ±  0%       ~ (p=0.502 n=6)
geomean                                                ²                  -0.08%               ²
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
MapTimeKeyEncode/1000                     5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            57.00 ± 0%      57.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 2%      53.00 ± 4%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.385 n=6)
UnionConverterEncoderBuild/2              201.0 ± 0%      202.0 ± 0%       ~ (p=0.061 n=6)
UnionConverterEncoderBuild/32             203.0 ± 0%      202.0 ± 0%       ~ (p=0.242 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.514M ± 1%       1.514M ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong        104.3k ± 1%       104.2k ± 2%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       68.11k ± 4%       66.47k ± 3%       ~ (p=0.394 n=6)
geomean                               220.7k            218.8k       -0.83%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 24%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    37.30Ki ± 4%   36.78Ki ±  5%       ~ (p=0.846 n=6)
ZstdEncodeDecodeHighEntropyLong   36.61Ki ± 1%   36.92Ki ±  1%       ~ (p=0.121 n=6)
geomean                           61.25Ki        61.13Ki        -0.19%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     5.000 ± 0%   5.000 ± 20%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           3.107        3.107        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.848 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.937 n=6)
Sum/BigEndian          53.36k ± 0%       53.37k ± 0%       ~ (p=0.900 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.310 n=6)
geomean                70.46k            70.46k       -0.00%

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
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
