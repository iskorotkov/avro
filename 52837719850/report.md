## Benchmark report

**Changes over 4%: 2 worse, 1 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroGenericEncode` | instructions/op | +505.41% |
| `SuperheroGenericEncode` | B/op | +36.59% |
| `SuperheroGenericEncode` | allocs/op | -66.67% |

`448fc27` (base) vs `5cb1a3d` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                 │
                                       │ instructions/op │ instructions/op  vs base                │
ArrayEncode_Int32_1B/n=10                    1.671k ± 1%      1.671k ±  2%         ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100                   3.269k ± 0%      3.268k ±  0%         ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%      21.94k ±  0%         ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=10                    1.730k ± 1%      1.725k ±  1%         ~ (p=0.513 n=6)
ArrayEncode_Int32_2B/n=100                   3.919k ± 0%      3.921k ±  1%         ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000                  28.38k ± 0%      28.36k ±  0%         ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=10                  2.050k ± 1%      2.051k ±  1%         ~ (p=0.701 n=6)
ArrayEncode_Int32_Wide/n=100                 7.040k ± 0%      7.031k ±  0%         ~ (p=0.121 n=6)
ArrayEncode_Int32_Wide/n=1000                59.44k ± 0%      59.42k ±  0%         ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10                    1.682k ± 4%      1.692k ±  3%         ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=100                   3.268k ± 0%      3.267k ±  2%         ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=1000                  21.87k ± 0%      21.88k ±  0%         ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10                    1.728k ± 1%      1.729k ±  1%         ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=100                   3.925k ± 0%      3.924k ±  0%         ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000                  28.40k ± 0%      28.37k ±  0%         ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=10                  2.484k ± 1%      2.499k ±  1%         ~ (p=0.045 n=6)
ArrayEncode_Int64_Wide/n=100                 11.24k ± 0%      11.26k ±  0%         ~ (p=0.037 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%      101.0k ±  0%         ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                    3.095k ± 1%      3.099k ±  4%         ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=100                   5.512k ± 0%      5.510k ±  0%         ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=1000                  35.11k ± 0%      35.16k ±  1%         ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10                    3.178k ± 4%      3.181k ±  1%         ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                   8.533k ± 1%      8.519k ±  1%         ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                  70.88k ± 0%      71.02k ±  0%         ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=10                  3.463k ± 0%      3.455k ±  1%         ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 0%      12.12k ±  0%         ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000                111.2k ± 0%      111.4k ±  1%         ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                    2.918k ± 1%      2.928k ±  0%         ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=100                   5.520k ± 1%      5.526k ±  0%         ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000                  34.57k ± 0%      34.53k ±  0%         ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10                    3.332k ± 1%      3.346k ±  1%         ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=100                   8.718k ± 1%      8.701k ±  0%         ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=1000                  73.26k ± 0%      73.51k ±  1%         ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=10                  4.277k ± 0%      4.301k ±  1%         ~ (p=0.041 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%      20.64k ±  0%         ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=1000                196.1k ± 0%      196.2k ±  0%         ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                     2.657k ± 1%      2.641k ±  1%         ~ (p=0.180 n=6)
ArrayDecode_Float32/n=100                    4.466k ± 1%      4.470k ±  1%         ~ (p=0.818 n=6)
ArrayDecode_Float32/n=1000                   26.29k ± 1%      26.35k ±  1%         ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                     2.746k ± 1%      2.736k ±  1%         ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                    4.827k ± 1%      4.816k ±  0%         ~ (p=0.485 n=6)
ArrayDecode_Float64/n=1000                   29.03k ± 1%      29.05k ±  1%         ~ (p=0.485 n=6)
ArrayDecode_Bool/n=10                        2.927k ± 1%      2.926k ±  1%         ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                       6.823k ± 1%      6.832k ±  0%         ~ (p=1.000 n=6)
ArrayDecode_Bool/n=1000                      48.92k ± 1%      48.98k ±  1%         ~ (p=0.310 n=6)
ArrayDecode_String/n=10                      4.653k ± 2%      4.600k ±  2%         ~ (p=0.132 n=6)
ArrayDecode_String/n=100                     20.17k ± 1%      20.13k ±  0%         ~ (p=0.589 n=6)
ArrayDecode_String/n=1000                    182.9k ± 0%      182.9k ±  1%         ~ (p=0.937 n=6)
EmbeddedValDecode                            1.341k ± 2%      1.335k ±  0%    -0.46% (p=0.002 n=6)
EmbeddedPtrDecode                            1.350k ± 2%      1.346k ±  3%         ~ (p=0.310 n=6)
EmbeddedValEncode                            1.265k ± 2%      1.232k ±  2%         ~ (p=0.026 n=6)
EmbeddedPtrEncode                            1.233k ± 2%      1.256k ±  2%         ~ (p=0.132 n=6)
EnumArrayTextMarshalerEncode/10              5.099k ± 1%      5.076k ±  1%         ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100             36.91k ± 0%      36.89k ±  0%         ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000            358.2k ± 0%      357.8k ±  0%         ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                 1.207k ± 5%      1.182k ±  4%         ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2                 1.249k ± 5%      1.227k ±  2%         ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=0               1.147k ± 2%      1.158k ±  4%         ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99              5.407k ± 0%      5.405k ±  1%         ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10                  19.97k ± 4%      19.68k ±  1%         ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/100                 173.3k ± 5%      173.5k ±  3%         ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000                2.094M ± 4%      2.159M ±  4%         ~ (p=0.310 n=6)
MapTextMarshalerEncode/10                    9.304k ± 1%      9.283k ±  0%         ~ (p=0.394 n=6)
MapTextMarshalerEncode/100                   69.07k ± 0%      69.09k ±  0%         ~ (p=0.937 n=6)
MapTextMarshalerEncode/1000                  756.4k ± 0%      756.1k ±  0%         ~ (p=0.937 n=6)
MapTimeKeyEncode/10                          11.97k ± 1%      11.98k ±  1%         ~ (p=0.937 n=6)
MapTimeKeyEncode/100                         94.76k ± 0%      94.78k ±  0%         ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                        946.1k ± 0%      945.7k ±  0%         ~ (p=0.818 n=6)
SuperheroDecode                              3.946k ± 1%      3.924k ±  1%         ~ (p=0.394 n=6)
SuperheroEncode                              3.259k ± 1%      3.255k ±  1%         ~ (p=0.394 n=6)
PartialSuperheroDecode                       1.700k ± 1%      1.702k ±  1%         ~ (p=0.162 n=6)
SuperheroGenericDecode                       41.46k ± 3%      41.02k ±  1%         ~ (p=0.093 n=6)
SuperheroReadNext                            15.44k ± 2%      15.36k ±  5%         ~ (p=0.818 n=6)
SuperheroGenericEncode                       5.067k ± 1%     30.674k ±  1%  +505.41% (p=0.002 n=6)
SuperheroWriteFlush                          2.847k ± 1%      2.852k ±  1%         ~ (p=0.818 n=6)
MapDecode/n=10                               41.75k ± 1%      41.71k ±  0%         ~ (p=0.485 n=6)
MapDecode/n=50                               181.5k ± 1%      181.2k ±  1%         ~ (p=0.937 n=6)
MapDecode/n=200                              813.5k ± 1%      810.7k ±  1%         ~ (p=0.240 n=6)
MapGenericDecode/n=10                        125.0k ± 2%      125.7k ±  1%         ~ (p=0.394 n=6)
MapGenericDecode/n=50                        569.1k ± 1%      570.9k ±  2%         ~ (p=0.589 n=6)
MapGenericDecode/n=200                       2.341M ± 2%      2.350M ±  1%         ~ (p=0.394 n=6)
DecodeSlabSize/128                           69.99k ± 1%      69.74k ±  1%         ~ (p=0.310 n=6)
DecodeSlabSize/512                           65.60k ± 0%      65.50k ±  1%         ~ (p=0.699 n=6)
DecodeSlabSize/1024                          65.10k ± 1%      64.96k ±  1%         ~ (p=0.240 n=6)
DecodeSlabSize/4096                          64.70k ± 0%      64.64k ±  1%         ~ (p=0.818 n=6)
EncodeWriteBufSize/128                       49.77k ± 0%      49.66k ±  1%         ~ (p=0.310 n=6)
EncodeWriteBufSize/512                       49.44k ± 0%      49.42k ±  0%         ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                      49.43k ± 0%      49.41k ±  0%         ~ (p=0.132 n=6)
EncodeWriteBufSize/4096                      49.41k ± 0%      49.38k ±  0%         ~ (p=0.485 n=6)
DecodeReadBufSize/128                        77.66k ± 0%      77.50k ±  1%         ~ (p=0.240 n=6)
DecodeReadBufSize/512                        69.69k ± 1%      69.55k ±  0%         ~ (p=0.394 n=6)
DecodeReadBufSize/1024                       68.37k ± 0%      67.91k ±  1%         ~ (p=0.015 n=6)
DecodeReadBufSize/4096                       67.98k ± 0%      68.13k ±  1%         ~ (p=0.310 n=6)
NullableUnionPtrDecode                        992.8 ± 2%       978.8 ±  1%         ~ (p=0.058 n=6)
NullableUnionSliceDecode                     1.129k ± 2%      1.116k ±  1%         ~ (p=0.093 n=6)
SkipUnionRecordDecode                        1.625k ± 2%      1.635k ±  2%         ~ (p=0.816 n=6)
SkipRecursiveUnionDecode                     5.215k ± 1%      5.209k ±  0%         ~ (p=0.699 n=6)
RecursiveRecordDecode                        75.47k ± 1%      75.48k ±  1%         ~ (p=0.818 n=6)
RecursiveReadNext                            2.480M ± 5%      2.492M ±  6%         ~ (p=1.000 n=6)
LargeBlockDecode/long_array                  2.599M ± 0%      2.602M ±  0%         ~ (p=0.394 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%         ~ (p=0.180 n=6)
LargeBlockDecode/generic_array               83.33M ± 0%      83.34M ±  0%         ~ (p=0.699 n=6)
LargeBlockDecode/map                         85.67M ± 0%      85.71M ±  0%         ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                 85.82k ± 1%      85.38k ±  1%         ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32                86.85k ± 3%      86.51k ±  1%         ~ (p=0.937 n=6)
UnionMapEncode/long                                           2.957k ±  3%
UnionMapEncode/string                                         2.710k ±  5%
TypeConvertersDecode/hit                                       571.2 ±  2%
TypeConvertersDecode/miss                                      429.0 ± 15%
GenericDecodeWithConverter                                    5.081k ±  1%
NullableUnionConverterDecode/ptr                              2.776k ±  3%
NullableUnionConverterDecode/slice                            2.703k ±  3%
RecursiveArrayDecode                                          243.3k ±  0%
ResolvedRecordDecode                                          1.881k ±  1%
UnionGenericDecode                                            16.66k ±  1%
UnionGenericEncode                                            10.26k ±  2%
UnionMapStructDecode                                          13.45k ±  2%
UnionResolvedStructDecode/registered                          3.882k ±  3%
UnionResolvedStructDecode/unregistered                        12.53k ±  1%
CodecBuildDisableCaching                                      50.32k ±  2%
SchemaParse                                                   538.9k ±  2%
geomean                                      22.46k           19.72k          +1.65%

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
ArrayDecode_Int32_1B/n=1000                838.0 ±  3%       836.0 ±  2%        ~ (p=0.545 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.0 ±  1%       860.5 ± 11%        ~ (p=0.390 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              877.0 ±  0%       877.5 ±  0%        ~ (p=0.790 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                867.0 ±  1%       864.5 ±  0%        ~ (p=0.108 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                917.0 ±  0%       919.5 ±  6%        ~ (p=0.143 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       808.5 ±  0%        ~ (p=0.545 n=6)
ArrayDecode_Int64_Wide/n=1000            1.011Ki ±  5%     1.011Ki ±  1%        ~ (p=0.983 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  1%       834.0 ±  0%        ~ (p=0.913 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 864.5 ±  0%       866.0 ±  0%        ~ (p=0.284 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%        ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.612Ki ±  4%     9.594Ki ±  0%        ~ (p=0.093 n=6)
EmbeddedValDecode                          6.000 ± 17%       6.000 ±  0%        ~ (p=1.000 n=6)
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ±  0%        ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       73.00 ±  0%        ~ (p=0.182 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.361Ki ±  0%        ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       646.0 ±  0%        ~ (p=0.405 n=6)
MapTextUnmarshalerDecode/100             4.893Ki ±  0%     4.885Ki ±  0%        ~ (p=0.736 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.79Ki ±  0%        ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.58Ki ±  3%     15.64Ki ±  0%        ~ (p=0.545 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%        ~ (p=0.870 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  0%     32.11Ki ±  0%        ~ (p=1.000 n=6) ¹
SuperheroDecode                            51.00 ±  0%       51.00 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  1%        ~ (p=1.000 n=6)
PartialSuperheroDecode                     9.500 ±  5%      10.000 ±  0%        ~ (p=0.182 n=6)
SuperheroGenericDecode                   2.020Ki ±  0%     2.012Ki ±  0%   -0.36% (p=0.004 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%        ~ (p=1.000 n=6)
SuperheroGenericEncode                     82.00 ±  0%      112.00 ±  0%  +36.59% (p=0.002 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.738Ki ±  0%     2.739Ki ±  0%        ~ (p=0.329 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%        ~ (p=0.617 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%        ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.766Ki ±  0%     7.769Ki ±  0%        ~ (p=0.485 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.13Ki ±  0%        ~ (p=0.054 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%        ~ (p=0.545 n=6)
DecodeSlabSize/128                       3.183Ki ±  0%     3.182Ki ±  1%        ~ (p=0.498 n=6)
DecodeSlabSize/512                       2.682Ki ±  0%     2.682Ki ±  1%        ~ (p=0.589 n=6)
DecodeSlabSize/1024                      2.617Ki ±  0%     2.617Ki ±  1%        ~ (p=0.898 n=6)
DecodeSlabSize/4096                      2.617Ki ±  1%     2.618Ki ±  1%        ~ (p=0.918 n=6)
EncodeWriteBufSize/128                     67.00 ± 15%       66.00 ± 44%        ~ (p=0.208 n=6)
EncodeWriteBufSize/512                     54.00 ±  6%       53.50 ± 42%        ~ (p=0.141 n=6)
EncodeWriteBufSize/1024                    52.00 ±  2%       51.50 ± 44%        ~ (p=0.303 n=6)
EncodeWriteBufSize/4096                    14.00 ±  7%       14.00 ± 50%        ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.133Ki ±  0%     4.133Ki ±  1%        ~ (p=1.000 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.965Ki ±  1%        ~ (p=0.652 n=6)
DecodeReadBufSize/1024                   4.371Ki ±  0%     4.369Ki ±  0%        ~ (p=0.167 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.340Ki ±  0%        ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.500 ± 20%        ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%        ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%        ~ (p=0.121 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%        ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%        ~ (p=0.541 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%        ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%        ~ (p=0.152 n=6)
UnionConverterEncoderBuild/2             8.052Ki ±  0%     8.044Ki ±  0%        ~ (p=0.615 n=6)
UnionConverterEncoderBuild/32            8.167Ki ±  0%     8.145Ki ±  1%        ~ (p=0.223 n=6)
UnionMapEncode/long                                          2.000 ±  0%
UnionMapEncode/string                                        8.000 ±  0%
TypeConvertersDecode/hit                                     0.000 ±  0%
TypeConvertersDecode/miss                                    0.000 ±  0%
GenericDecodeWithConverter                                   414.0 ±  0%
NullableUnionConverterDecode/ptr                             24.00 ±  0%
NullableUnionConverterDecode/slice                           53.00 ±  0%
RecursiveArrayDecode                                       11.43Ki ±  0%
ResolvedRecordDecode                                         4.000 ± 25%
UnionGenericDecode                                         1.253Ki ±  0%
UnionGenericEncode                                           25.00 ±  0%
UnionMapStructDecode                                         916.0 ±  0%
UnionResolvedStructDecode/registered                         113.0 ±  1%
UnionResolvedStructDecode/unregistered                       899.0 ±  0%
CodecBuildDisableCaching                                   3.779Ki ±  0%
SchemaParse                                                39.93Ki ±  0%
geomean                                                ²                   +0.13%               ²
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
DecodeSlabSize/128                        26.00 ± 0%      26.00 ±  4%        ~ (p=1.000 n=6)
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 17%        ~ (p=1.000 n=6)
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ±  3%        ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             53.00 ± 4%      52.00 ±  4%        ~ (p=0.541 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%        ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%        ~ (p=0.152 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.5 ±  0%        ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ±  0%        ~ (p=1.000 n=6) ¹
UnionMapEncode/long                                       1.000 ±  0%
UnionMapEncode/string                                     1.000 ±  0%
TypeConvertersDecode/hit                                  0.000 ±  0%
TypeConvertersDecode/miss                                 0.000 ±  0%
GenericDecodeWithConverter                                8.000 ±  0%
NullableUnionConverterDecode/ptr                          3.000 ±  0%
NullableUnionConverterDecode/slice                        2.000 ±  0%
RecursiveArrayDecode                                      123.0 ±  1%
ResolvedRecordDecode                                      0.000 ±  0%
UnionGenericDecode                                        24.00 ±  0%
UnionGenericEncode                                        1.000 ±  0%
UnionMapStructDecode                                      19.00 ±  0%
UnionResolvedStructDecode/registered                      3.000 ±  0%
UnionResolvedStructDecode/unregistered                    17.00 ±  0%
CodecBuildDisableCaching                                  70.00 ±  0%
SchemaParse                                               738.0 ±  0%
geomean                                              ²                  -1.06%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.509M ± 0%       1.505M ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 1%       103.6k ± 2%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       67.65k ± 1%       67.89k ± 2%       ~ (p=0.699 n=6)
geomean                               219.4k            219.5k       +0.05%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 49%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    31.06Ki ± 4%   30.52Ki ± 19%       ~ (p=0.368 n=6)
ZstdEncodeDecodeHighEntropyLong   35.11Ki ± 2%   34.98Ki ±  5%       ~ (p=0.394 n=6)
geomean                           51.17Ki        50.80Ki        -0.72%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     4.000 ± 0%   4.000 ± 25%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.884        2.884        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.169 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.457 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.699 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.859 n=6)
geomean                70.45k            70.44k       -0.01%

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
EncodeSmall              1.042k ± 0%
EncodeRecord             1.318k ± 5%
AppendEncodeSmall         868.0 ± 0%
AppendEncodeRecord       1.110k ± 0%
geomean                  1.073k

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
