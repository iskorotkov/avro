## Benchmark report

**Changes over 4%: 16 worse, 0 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroDecode` | instructions/op | +4.46% |
| `SuperheroEncode` | instructions/op | +5.62% |
| `SuperheroWriteFlush` | instructions/op | +6.23% |
| `DecodeSlabSize/128` | instructions/op | +6.29% |
| `DecodeSlabSize/512` | instructions/op | +6.61% |
| `DecodeSlabSize/1024` | instructions/op | +6.71% |
| `DecodeSlabSize/4096` | instructions/op | +6.18% |
| `EncodeWriteBufSize/128` | instructions/op | +9.04% |
| `EncodeWriteBufSize/512` | instructions/op | +9.20% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.16% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.22% |
| `DecodeReadBufSize/128` | instructions/op | +5.36% |
| `DecodeReadBufSize/512` | instructions/op | +5.47% |
| `DecodeReadBufSize/1024` | instructions/op | +6.16% |
| `DecodeReadBufSize/4096` | instructions/op | +5.55% |
| `LargeBlockDecode/record_array` | instructions/op | +5.67% |

`ddf0165` (base) vs `3828736` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │               head.txt                │
                                       │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10                    1.677k ± 1%      1.657k ±  3%       ~ (p=0.180 n=6)
ArrayEncode_Int32_1B/n=100                   3.268k ± 0%      3.278k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 0%      21.88k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10                    1.734k ± 1%      1.752k ±  1%       ~ (p=0.026 n=6)
ArrayEncode_Int32_2B/n=100                   3.926k ± 0%      3.927k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000                  28.34k ± 1%      28.36k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                  2.056k ± 1%      2.060k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100                 7.032k ± 0%      7.039k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=1000                59.40k ± 0%      59.43k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10                    1.690k ± 4%      1.679k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=100                   3.262k ± 1%      3.272k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000                  21.92k ± 0%      21.88k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=10                    1.727k ± 1%      1.729k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=100                   3.915k ± 1%      3.922k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%      28.36k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.489k ± 0%      2.498k ±  1%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%      11.26k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%      101.2k ±  0%       ~ (p=0.026 n=6)
ArrayDecode_Int32_1B/n=10                    3.073k ± 2%      3.126k ±  4%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=100                   5.534k ± 1%      5.528k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000                  35.18k ± 0%      35.19k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                    3.160k ± 0%      3.186k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Int32_2B/n=100                   8.544k ± 0%      8.531k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=1000                  71.15k ± 0%      71.04k ±  1%       ~ (p=0.041 n=6)
ArrayDecode_Int32_Wide/n=10                  3.448k ± 0%      3.483k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Int32_Wide/n=100                 12.09k ± 1%      12.11k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000                111.3k ± 0%      111.5k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=10                    2.933k ± 1%      2.934k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100                   5.522k ± 1%      5.520k ±  1%       ~ (p=0.859 n=6)
ArrayDecode_Int64_1B/n=1000                  34.68k ± 0%      34.63k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                    3.349k ± 0%      3.342k ±  1%       ~ (p=0.372 n=6)
ArrayDecode_Int64_2B/n=100                   8.716k ± 0%      8.708k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000                  73.40k ± 1%      73.37k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                  4.304k ± 1%      4.322k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=100                 20.63k ± 0%      20.64k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=1000                196.4k ± 0%      196.3k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=10                     2.651k ± 1%      2.646k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=100                    4.461k ± 1%      4.490k ±  0%       ~ (p=0.065 n=6)
ArrayDecode_Float32/n=1000                   26.34k ± 0%      26.42k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Float64/n=10                     2.752k ± 2%      2.753k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=100                    4.826k ± 1%      4.804k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Float64/n=1000                   29.01k ± 1%      29.04k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=10                        2.925k ± 2%      2.935k ±  2%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=100                       6.836k ± 1%      6.826k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                      48.79k ± 0%      48.93k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=10                      4.645k ± 2%      4.652k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=100                     20.10k ± 0%      20.14k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                    182.9k ± 1%      182.9k ±  0%       ~ (p=0.818 n=6)
UnionMapEncode/long                          3.047k ± 6%      2.961k ±  5%       ~ (p=0.485 n=6)
UnionMapEncode/string                        2.626k ± 9%      2.610k ±  5%       ~ (p=0.699 n=6)
TypeConvertersDecode/hit                      575.3 ± 2%       575.9 ±  1%       ~ (p=0.784 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%       428.9 ± 15%       ~ (p=0.913 n=6)
GenericDecodeWithConverter                   5.088k ± 2%      5.148k ±  2%       ~ (p=0.180 n=6)
NullableUnionConverterDecode/ptr             2.779k ± 1%      2.774k ±  1%       ~ (p=0.240 n=6)
NullableUnionConverterDecode/slice           2.704k ± 2%      2.701k ±  0%       ~ (p=0.195 n=6)
EmbeddedValDecode                            1.338k ± 0%      1.369k ±  2%  +2.30% (p=0.002 n=6)
EmbeddedPtrDecode                            1.373k ± 2%      1.390k ±  1%       ~ (p=0.015 n=6)
EmbeddedValEncode                            1.255k ± 6%      1.265k ±  2%       ~ (p=0.065 n=6)
EmbeddedPtrEncode                            1.249k ± 2%      1.269k ±  6%       ~ (p=0.026 n=6)
EnumArrayTextMarshalerEncode/10              5.116k ± 1%      5.109k ±  2%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.91k ± 0%      36.90k ±  0%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/1000            358.6k ± 0%      358.3k ±  0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                 1.210k ± 5%      1.193k ±  6%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2                 1.279k ± 5%      1.217k ± 11%       ~ (p=0.180 n=6)
EnumEncode/symbols=100/index=0               1.149k ± 9%      1.140k ±  7%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=99              5.422k ± 2%      5.406k ±  1%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/10                  19.96k ± 2%      19.98k ±  2%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100                 173.7k ± 2%      173.3k ±  2%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/1000                2.129M ± 2%      2.167M ±  4%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                    9.359k ± 2%      9.313k ±  2%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/100                   69.13k ± 1%      69.02k ±  0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                  757.7k ± 1%      758.3k ±  0%       ~ (p=0.485 n=6)
MapTimeKeyEncode/10                          11.99k ± 1%      11.97k ±  5%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                         94.72k ± 0%      94.77k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                        944.8k ± 1%      944.6k ±  0%       ~ (p=0.937 n=6)
SuperheroDecode                              3.939k ± 1%      4.115k ±  1%  +4.46% (p=0.002 n=6)
SuperheroEncode                              3.270k ± 1%      3.454k ±  1%  +5.62% (p=0.002 n=6)
PartialSuperheroDecode                       1.693k ± 1%      1.753k ±  1%  +3.57% (p=0.002 n=6)
SuperheroGenericDecode                       41.19k ± 1%      41.42k ±  1%       ~ (p=0.310 n=6)
SuperheroReadNext                            15.58k ± 5%      15.59k ±  6%       ~ (p=0.699 n=6)
SuperheroGenericEncode                       30.75k ± 1%      30.57k ±  1%       ~ (p=0.041 n=6)
SuperheroWriteFlush                          2.854k ± 1%      3.032k ±  1%  +6.23% (p=0.002 n=6)
MapDecode/n=10                               42.07k ± 0%      42.10k ±  1%       ~ (p=0.818 n=6)
MapDecode/n=50                               181.7k ± 1%      183.8k ±  2%  +1.17% (p=0.009 n=6)
MapDecode/n=200                              809.1k ± 1%      815.8k ±  1%  +0.82% (p=0.004 n=6)
MapGenericDecode/n=10                        126.4k ± 1%      125.8k ±  2%       ~ (p=0.240 n=6)
MapGenericDecode/n=50                        569.6k ± 2%      575.1k ±  1%       ~ (p=0.041 n=6)
MapGenericDecode/n=200                       2.345M ± 1%      2.361M ±  1%       ~ (p=0.041 n=6)
DecodeSlabSize/128                           69.85k ± 0%      74.24k ±  1%  +6.29% (p=0.002 n=6)
DecodeSlabSize/512                           65.62k ± 1%      69.96k ±  1%  +6.61% (p=0.002 n=6)
DecodeSlabSize/1024                          65.05k ± 0%      69.41k ±  1%  +6.71% (p=0.002 n=6)
DecodeSlabSize/4096                          64.95k ± 1%      68.97k ±  0%  +6.18% (p=0.002 n=6)
EncodeWriteBufSize/128                       49.92k ± 1%      54.43k ±  0%  +9.04% (p=0.002 n=6)
EncodeWriteBufSize/512                       49.50k ± 0%      54.06k ±  0%  +9.20% (p=0.002 n=6)
EncodeWriteBufSize/1024                      49.50k ± 0%      54.04k ±  0%  +9.16% (p=0.002 n=6)
EncodeWriteBufSize/4096                      49.47k ± 0%      54.04k ±  0%  +9.22% (p=0.002 n=6)
DecodeReadBufSize/128                        77.73k ± 0%      81.89k ±  0%  +5.36% (p=0.002 n=6)
DecodeReadBufSize/512                        69.88k ± 1%      73.70k ±  1%  +5.47% (p=0.002 n=6)
DecodeReadBufSize/1024                       68.19k ± 0%      72.39k ±  1%  +6.16% (p=0.002 n=6)
DecodeReadBufSize/4096                       68.34k ± 1%      72.13k ±  1%  +5.55% (p=0.002 n=6)
NullableUnionPtrDecode                        991.7 ± 2%       979.6 ±  1%       ~ (p=0.242 n=6)
NullableUnionSliceDecode                     1.132k ± 2%      1.109k ±  2%       ~ (p=0.310 n=6)
SkipUnionRecordDecode                        1.640k ± 1%      1.657k ±  2%       ~ (p=0.229 n=6)
SkipRecursiveUnionDecode                     5.218k ± 0%      5.235k ±  1%       ~ (p=0.240 n=6)
RecursiveRecordDecode                        75.57k ± 2%      77.36k ±  1%  +2.36% (p=0.009 n=6)
RecursiveArrayDecode                         243.8k ± 0%      249.8k ±  1%  +2.45% (p=0.002 n=6)
ResolvedRecordDecode                         1.883k ± 1%      1.904k ±  2%  +1.12% (p=0.002 n=6)
RecursiveReadNext                            2.536M ± 4%      2.513M ±  7%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array                  2.596M ± 0%      2.598M ±  1%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      29.83M ±  0%  +5.67% (p=0.002 n=6)
LargeBlockDecode/generic_array               83.32M ± 0%      83.32M ±  0%       ~ (p=0.394 n=6)
LargeBlockDecode/map                         85.70M ± 0%      85.71M ±  0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                 85.23k ± 2%      86.14k ±  2%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/32                86.90k ± 3%      86.62k ±  5%       ~ (p=0.699 n=6)
UnionGenericDecode                           16.67k ± 1%      16.67k ±  1%       ~ (p=0.699 n=6)
UnionGenericEncode                           10.22k ± 3%      10.30k ±  3%       ~ (p=0.937 n=6)
UnionMapStructDecode                         13.52k ± 1%      13.59k ±  1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/registered         3.884k ± 1%      3.921k ±  1%       ~ (p=0.065 n=6)
UnionResolvedStructDecode/unregistered       12.70k ± 2%      12.74k ±  2%       ~ (p=0.589 n=6)
CodecBuildDisableCaching                     50.35k ± 2%      51.37k ±  3%       ~ (p=0.132 n=6)
SchemaParse                                  539.1k ± 1%      540.2k ±  1%       ~ (p=0.699 n=6)
geomean                                      19.76k           19.96k        +1.01%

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
ArrayDecode_Int32_1B/n=1000                840.5 ±  0%       840.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                866.0 ±  0%       866.0 ±  0%       ~ (p=0.368 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              885.5 ±  0%       886.0 ±  0%       ~ (p=0.238 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                871.0 ±  0%       871.0 ±  0%       ~ (p=0.688 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                930.5 ±  0%       930.5 ±  0%       ~ (p=0.994 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.039Ki ±  1%     1.042Ki ±  1%       ~ (p=0.524 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 837.0 ±  0%       838.0 ±  0%       ~ (p=0.275 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 872.5 ±  0%       871.5 ±  0%       ~ (p=0.472 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    821.5 ±  0%       822.0 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.688Ki ±  0%     9.688Ki ±  0%       ~ (p=0.864 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ± 50%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.372Ki ±  0%     4.372Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.0 ±  0%       647.5 ±  0%       ~ (p=0.022 n=6)
MapTextUnmarshalerDecode/100             4.884Ki ±  0%     4.882Ki ±  0%       ~ (p=0.223 n=6)
MapTextUnmarshalerDecode/1000            96.99Ki ±  0%     96.74Ki ±  0%       ~ (p=0.028 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.82Ki ±  0%     15.82Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.517Ki ±  0%     2.517Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±  2%     32.76Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.50 ±  1%       52.00 ±  2%       ~ (p=0.545 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.015Ki ±  0%     2.013Ki ±  0%       ~ (p=0.193 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.626Ki ±  0%       ~ (p=0.567 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.744Ki ±  0%     2.743Ki ±  0%       ~ (p=0.361 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=1.000 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.66Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.774Ki ±  0%     7.781Ki ±  0%       ~ (p=0.247 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.11Ki ±  0%       ~ (p=0.080 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.727 n=6)
DecodeSlabSize/128                       3.189Ki ±  0%     3.191Ki ±  0%       ~ (p=0.093 n=6)
DecodeSlabSize/512                       2.689Ki ±  0%     2.690Ki ±  0%       ~ (p=0.496 n=6)
DecodeSlabSize/1024                      2.621Ki ±  0%     2.622Ki ±  0%       ~ (p=0.284 n=6)
DecodeSlabSize/4096                      2.629Ki ±  1%     2.626Ki ±  0%       ~ (p=0.959 n=6)
EncodeWriteBufSize/128                     76.00 ± 43%       77.00 ±  3%       ~ (p=0.593 n=6)
EncodeWriteBufSize/512                     61.00 ± 10%       60.50 ±  7%       ~ (p=0.288 n=6)
EncodeWriteBufSize/1024                    59.00 ± 27%       58.00 ±  3%       ~ (p=0.169 n=6)
EncodeWriteBufSize/4096                    15.00 ± 33%       15.00 ± 27%       ~ (p=0.727 n=6)
DecodeReadBufSize/128                    4.143Ki ±  0%     4.142Ki ±  0%       ~ (p=0.366 n=6)
DecodeReadBufSize/512                    3.973Ki ±  0%     3.972Ki ±  0%       ~ (p=0.264 n=6)
DecodeReadBufSize/1024                   4.376Ki ±  0%     4.377Ki ±  0%       ~ (p=0.556 n=6)
DecodeReadBufSize/4096                   7.347Ki ±  0%     7.345Ki ±  0%       ~ (p=0.022 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.44Ki ±  0%     11.43Ki ±  0%       ~ (p=0.022 n=6)
ResolvedRecordDecode                       4.000 ±  0%       3.500 ± 14%       ~ (p=0.182 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.775 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.210 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.455 n=6)
UnionConverterEncoderBuild/2             8.033Ki ±  1%     8.064Ki ±  0%       ~ (p=0.221 n=6)
UnionConverterEncoderBuild/32            8.204Ki ±  1%     8.185Ki ±  1%       ~ (p=0.126 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.253Ki ±  0%       ~ (p=0.567 n=6)
UnionGenericEncode                         26.00 ±  4%       26.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       917.0 ±  0%       917.0 ±  0%       ~ (p=0.636 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ±  0%       ~ (p=0.515 n=6)
CodecBuildDisableCaching                 3.781Ki ±  0%     3.782Ki ±  0%       ~ (p=0.188 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.361 n=6)
geomean                                                ²                  -0.11%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt    │              head.txt               │
                                       │   allocs/op    │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±  0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±  0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±  0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±  0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±  0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±  0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±  0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±  0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ±  2%      56.00 ± 0%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ±  0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ±  0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ± 0%       ~ (p=0.455 n=6)
DecodeSlabSize/128                        26.00 ±  0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±  0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ±  0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 11%      9.000 ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                    8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ±  4%      53.50 ± 5%       ~ (p=0.210 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ± 0%       ~ (p=0.455 n=6)
UnionConverterEncoderBuild/2              201.0 ±  0%      202.0 ± 0%       ~ (p=0.061 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ± 0%       ~ (p=0.455 n=6)
UnionGenericDecode                        24.00 ±  0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                +0.03%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.513M ± 1%       1.517M ± 1%       ~ (p=0.589 n=6)
ZstdEncodeDecodeLowEntropyLong        103.6k ± 1%       104.2k ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       67.86k ± 2%       67.71k ± 3%       ~ (p=0.818 n=6)
geomean                               219.9k            220.4k       +0.19%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     141.8Ki ± 37%   141.8Ki ± 19%       ~ (p=0.636 n=6)
ZstdEncodeDecodeLowEntropyLong    34.42Ki ± 23%   34.81Ki ±  4%       ~ (p=0.716 n=6)
ZstdEncodeDecodeHighEntropyLong   35.73Ki ±  1%   35.54Ki ±  1%       ~ (p=0.558 n=6)
geomean                           55.86Ki         55.97Ki        +0.20%

                                │  base.txt   │              head.txt              │
                                │  allocs/op  │ allocs/op   vs base                │
DeflateEncode                     5.000 ± 40%   5.000 ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           3.107         3.107       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.37k ± 0%       53.36k ± 0%       ~ (p=0.853 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.855 n=6)
Sum/BigEndian          53.33k ± 0%       53.36k ± 0%       ~ (p=0.190 n=6)
Sum/LittleEndian       53.32k ± 0%       53.34k ± 0%       ~ (p=0.515 n=6)
geomean                70.43k            70.45k       +0.02%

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
