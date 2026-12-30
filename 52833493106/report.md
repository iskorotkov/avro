## Benchmark report

**No change over 3%**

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
ArrayEncode_Int32_1B/n=10                    1.665k ± 1%      1.667k ±  1%       ~ (p=0.970 n=6)
ArrayEncode_Int32_1B/n=100                   3.270k ± 1%      3.272k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 1%      21.88k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=10                    1.724k ± 0%      1.727k ±  2%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=100                   3.920k ± 0%      3.920k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000                  28.34k ± 0%      28.37k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=10                  2.060k ± 1%      2.066k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100                 7.038k ± 0%      7.036k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=1000                59.48k ± 0%      59.38k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=10                    1.684k ± 4%      1.698k ±  4%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=100                   3.270k ± 0%      3.267k ±  2%       ~ (p=0.558 n=6)
ArrayEncode_Int64_1B/n=1000                  21.88k ± 0%      21.89k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=10                    1.729k ± 0%      1.729k ±  1%       ~ (p=0.853 n=6)
ArrayEncode_Int64_2B/n=100                   3.920k ± 0%      3.925k ±  1%       ~ (p=0.026 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%      28.38k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10                  2.500k ± 0%      2.499k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=100                 11.23k ± 0%      11.25k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%      101.1k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                    3.057k ± 2%      3.104k ±  2%       ~ (p=0.093 n=6)
ArrayDecode_Int32_1B/n=100                   5.525k ± 0%      5.510k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000                  35.15k ± 0%      35.22k ±  0%       ~ (p=0.145 n=6)
ArrayDecode_Int32_2B/n=10                    3.171k ± 1%      3.181k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=100                   8.538k ± 0%      8.537k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=1000                  71.03k ± 1%      71.04k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                  3.446k ± 0%      3.469k ±  1%       ~ (p=0.041 n=6)
ArrayDecode_Int32_Wide/n=100                 12.13k ± 0%      12.10k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=1000                111.2k ± 0%      111.2k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10                    2.927k ± 1%      2.932k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=100                   5.537k ± 0%      5.522k ±  0%       ~ (p=0.087 n=6)
ArrayDecode_Int64_1B/n=1000                  34.60k ± 1%      34.63k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10                    3.341k ± 1%      3.349k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=100                   8.702k ± 0%      8.694k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000                  73.20k ± 0%      73.34k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=10                  4.289k ± 0%      4.285k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%      20.63k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000                196.0k ± 0%      196.3k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                     2.641k ± 1%      2.662k ±  1%       ~ (p=0.145 n=6)
ArrayDecode_Float32/n=100                    4.463k ± 1%      4.488k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=1000                   26.40k ± 1%      26.31k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=10                     2.749k ± 1%      2.746k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100                    4.792k ± 1%      4.820k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=1000                   29.03k ± 0%      29.01k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=10                        2.929k ± 1%      2.902k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=100                       6.821k ± 0%      6.788k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=1000                      48.91k ± 1%      48.75k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=10                      4.644k ± 1%      4.619k ±  2%       ~ (p=0.394 n=6)
ArrayDecode_String/n=100                     20.15k ± 0%      20.12k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_String/n=1000                    183.0k ± 1%      182.4k ±  0%       ~ (p=0.065 n=6)
UnionMapEncode/long                          2.962k ± 4%      2.990k ± 12%       ~ (p=0.394 n=6)
UnionMapEncode/string                        2.592k ± 7%      2.657k ±  6%       ~ (p=0.589 n=6)
TypeConvertersDecode/hit                      574.1 ± 3%       573.4 ±  1%       ~ (p=0.855 n=6)
TypeConvertersDecode/miss                     428.6 ± 0%       428.9 ±  0%       ~ (p=0.045 n=6)
GenericDecodeWithConverter                   5.080k ± 1%      5.072k ±  2%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr             2.770k ± 0%      2.782k ±  3%       ~ (p=0.041 n=6)
NullableUnionConverterDecode/slice           2.698k ± 0%      2.702k ±  1%       ~ (p=0.026 n=6)
EmbeddedValDecode                            1.347k ± 1%      1.337k ±  2%       ~ (p=0.699 n=6)
EmbeddedPtrDecode                            1.347k ± 0%      1.346k ±  3%       ~ (p=0.799 n=6)
EmbeddedValEncode                            1.231k ± 2%      1.234k ±  4%       ~ (p=0.513 n=6)
EmbeddedPtrEncode                            1.258k ± 2%      1.257k ±  2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10              5.071k ± 2%      5.078k ±  3%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100             36.88k ± 0%      36.87k ±  0%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/1000            358.1k ± 0%      358.1k ±  0%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=0                 1.195k ± 4%      1.203k ±  6%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2                 1.228k ± 2%      1.239k ±  5%       ~ (p=0.699 n=6)
EnumEncode/symbols=100/index=0               1.136k ± 2%      1.154k ±  8%       ~ (p=0.165 n=6)
EnumEncode/symbols=100/index=99              5.392k ± 0%      5.413k ±  1%       ~ (p=0.015 n=6)
MapTextUnmarshalerDecode/10                  19.80k ± 3%      19.74k ±  2%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100                 173.4k ± 2%      173.5k ±  3%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000                2.170M ± 4%      2.127M ±  3%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/10                    9.303k ± 1%      9.337k ±  1%       ~ (p=0.180 n=6)
MapTextMarshalerEncode/100                   69.02k ± 0%      69.17k ±  0%       ~ (p=0.132 n=6)
MapTextMarshalerEncode/1000                  755.8k ± 0%      756.2k ±  0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/10                          11.99k ± 1%      11.96k ±  4%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                         94.82k ± 0%      94.71k ±  0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/1000                        945.7k ± 0%      945.2k ±  0%       ~ (p=1.000 n=6)
SuperheroDecode                              3.924k ± 1%      3.927k ±  1%       ~ (p=0.394 n=6)
SuperheroEncode                              3.258k ± 0%      3.250k ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                       1.690k ± 1%      1.716k ±  1%  +1.53% (p=0.002 n=6)
SuperheroGenericDecode                       41.17k ± 1%      41.16k ±  1%       ~ (p=0.818 n=6)
SuperheroReadNext                            15.45k ± 2%      15.52k ±  1%       ~ (p=0.310 n=6)
SuperheroGenericEncode                       30.49k ± 2%      30.24k ±  1%       ~ (p=0.132 n=6)
SuperheroWriteFlush                          2.853k ± 1%      2.835k ±  1%       ~ (p=0.331 n=6)
MapDecode/n=10                               41.89k ± 0%      41.71k ±  2%       ~ (p=0.180 n=6)
MapDecode/n=50                               182.7k ± 1%      180.5k ±  1%       ~ (p=0.026 n=6)
MapDecode/n=200                              809.3k ± 1%      812.1k ±  1%       ~ (p=0.818 n=6)
MapGenericDecode/n=10                        125.4k ± 2%      126.3k ±  1%       ~ (p=0.240 n=6)
MapGenericDecode/n=50                        571.3k ± 1%      573.9k ±  1%       ~ (p=0.240 n=6)
MapGenericDecode/n=200                       2.352M ± 1%      2.349M ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/128                           69.98k ± 1%      70.14k ±  0%       ~ (p=0.485 n=6)
DecodeSlabSize/512                           65.77k ± 0%      65.65k ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/1024                          64.91k ± 0%      65.11k ±  0%       ~ (p=0.093 n=6)
DecodeSlabSize/4096                          64.68k ± 0%      64.76k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/128                       49.76k ± 0%      49.80k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/512                       49.44k ± 0%      49.44k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                      49.43k ± 0%      49.44k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                      49.41k ± 0%      49.41k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                        77.72k ± 1%      77.57k ±  0%       ~ (p=0.180 n=6)
DecodeReadBufSize/512                        69.83k ± 1%      69.73k ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                       68.19k ± 1%      68.15k ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                       68.16k ± 1%      67.87k ±  0%       ~ (p=0.310 n=6)
NullableUnionPtrDecode                        991.3 ± 2%       991.5 ±  2%       ~ (p=0.519 n=6)
NullableUnionSliceDecode                     1.120k ± 3%      1.131k ±  2%       ~ (p=0.937 n=6)
SkipUnionRecordDecode                        1.638k ± 1%      1.626k ±  1%       ~ (p=0.305 n=6)
SkipRecursiveUnionDecode                     5.216k ± 0%      5.212k ±  0%       ~ (p=0.310 n=6)
RecursiveRecordDecode                        75.47k ± 2%      75.35k ±  1%       ~ (p=0.394 n=6)
RecursiveArrayDecode                         243.9k ± 1%      242.8k ±  1%       ~ (p=0.065 n=6)
ResolvedRecordDecode                         1.881k ± 1%      1.882k ±  3%       ~ (p=0.240 n=6)
RecursiveReadNext                            2.519M ± 3%      2.510M ±  3%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array                  2.601M ± 1%      2.600M ±  1%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.485 n=6)
LargeBlockDecode/generic_array               83.34M ± 0%      83.35M ±  0%       ~ (p=0.699 n=6)
LargeBlockDecode/map                         85.75M ± 0%      85.70M ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2                 86.06k ± 4%      85.97k ±  3%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32                85.84k ± 2%      85.28k ±  2%       ~ (p=0.589 n=6)
UnionGenericDecode                           16.67k ± 1%      16.64k ±  1%       ~ (p=0.818 n=6)
UnionGenericEncode                           10.09k ± 4%      10.15k ±  1%       ~ (p=0.818 n=6)
UnionMapStructDecode                         13.55k ± 2%      13.49k ±  1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered         3.852k ± 1%      3.878k ±  1%       ~ (p=0.310 n=6)
UnionResolvedStructDecode/unregistered       12.56k ± 1%      12.58k ±  2%       ~ (p=0.699 n=6)
CodecBuildDisableCaching                     50.48k ± 1%      50.33k ±  2%       ~ (p=1.000 n=6)
SchemaParse                                  540.5k ± 2%      539.2k ±  2%       ~ (p=0.818 n=6)
geomean                                      19.72k           19.73k        +0.05%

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
ArrayDecode_Int32_1B/n=1000                836.0 ±  0%       836.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.0 ±  0%       859.5 ±  0%       ~ (p=0.372 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              877.0 ±  0%       878.0 ±  2%       ~ (p=0.043 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.5 ±  0%       864.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                916.0 ±  0%       917.5 ±  0%       ~ (p=0.156 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.008Ki ±  4%     1.011Ki ±  0%       ~ (p=0.219 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.5 ±  0%       833.5 ±  0%       ~ (p=0.297 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 866.5 ±  0%       864.5 ±  0%       ~ (p=0.314 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.598Ki ±  0%     9.598Ki ±  1%       ~ (p=0.838 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.361Ki ±  0%       ~ (p=0.727 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.5 ±  0%       645.0 ±  0%       ~ (p=0.773 n=6)
MapTextUnmarshalerDecode/100             4.888Ki ±  0%     4.887Ki ±  0%       ~ (p=0.965 n=6)
MapTextUnmarshalerDecode/1000            96.80Ki ±  0%     96.79Ki ±  0%       ~ (p=0.424 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.64Ki ±  1%     15.69Ki ±  1%       ~ (p=0.424 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  2%       51.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.013Ki ±  0%     2.013Ki ±  0%       ~ (p=0.513 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.740Ki ±  0%     2.739Ki ±  0%       ~ (p=0.381 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.786 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.63Ki ±  0%       ~ (p=0.455 n=6)
MapGenericDecode/n=10                    7.763Ki ±  0%     7.764Ki ±  0%       ~ (p=0.206 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=0.565 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.580 n=6)
DecodeSlabSize/128                       3.183Ki ±  0%     3.183Ki ±  0%       ~ (p=0.574 n=6)
DecodeSlabSize/512                       2.685Ki ±  0%     2.684Ki ±  0%       ~ (p=0.171 n=6)
DecodeSlabSize/1024                      2.615Ki ±  0%     2.617Ki ±  0%       ~ (p=0.184 n=6)
DecodeSlabSize/4096                      2.617Ki ±  0%     2.618Ki ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                     68.00 ±  7%       68.00 ± 12%       ~ (p=0.504 n=6)
EncodeWriteBufSize/512                     54.00 ±  4%       54.50 ±  6%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    52.00 ±  6%       52.00 ±  4%       ~ (p=0.974 n=6)
EncodeWriteBufSize/4096                    14.00 ±  7%       13.50 ±  4%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.133Ki ±  0%     4.134Ki ±  0%       ~ (p=0.182 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=0.574 n=6)
DecodeReadBufSize/1024                   4.371Ki ±  0%     4.371Ki ±  0%       ~ (p=0.556 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=0.708 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.496 n=6)
ResolvedRecordDecode                       3.500 ± 14%       3.500 ± 14%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.5Ki ±  0%       ~ (p=0.242 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.275 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.864 n=6)
UnionConverterEncoderBuild/2             8.046Ki ±  0%     8.043Ki ±  0%       ~ (p=0.621 n=6)
UnionConverterEncoderBuild/32            8.177Ki ±  1%     8.162Ki ±  0%       ~ (p=0.310 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  4%       25.00 ±  0%       ~ (p=1.000 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.5 ±  0%       ~ (p=0.892 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=0.188 n=6)
SchemaParse                              39.94Ki ±  0%     39.92Ki ±  0%       ~ (p=0.039 n=6)
geomean                                                ²                  -0.17%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt               │
                                       │   allocs/op   │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ± 0%      176.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        26.00 ± 4%      26.00 ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                        6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 14%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 1%      123.0 ±  0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ± 4%      52.50 ±  3%       ~ (p=0.545 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=0.275 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.864 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.5 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                 +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.509M ± 1%       1.509M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.8k ± 1%       104.3k ± 2%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       67.74k ± 1%       67.44k ± 1%       ~ (p=0.699 n=6)
geomean                               219.8k            219.8k       +0.01%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 12%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    31.05Ki ± 5%   31.34Ki ±  6%       ~ (p=0.604 n=6)
ZstdEncodeDecodeHighEntropyLong   34.96Ki ± 2%   35.10Ki ±  2%       ~ (p=0.699 n=6)
geomean                           51.09Ki        51.31Ki        +0.44%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
DeflateEncode                     4.000 ± 0%   4.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.884        2.884       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.515 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.310 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.485 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.132 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.255 n=6)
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
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.030k ± 1%       1.030k ± 0%       ~ (p=0.777 n=6)
EncodeRecord             1.288k ± 1%       1.292k ± 1%       ~ (p=0.589 n=6)
AppendEncodeSmall         862.7 ± 0%        863.3 ± 0%       ~ (p=0.143 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.970 n=6)
geomean                  1.061k            1.062k       +0.08%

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
