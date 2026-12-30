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
ArrayEncode_Int32_1B/n=10                    1.678k ± 3%      1.668k ±  2%       ~ (p=0.515 n=6)
ArrayEncode_Int32_1B/n=100                   3.268k ± 0%      3.272k ±  0%       ~ (p=0.173 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%      21.88k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int32_2B/n=10                    1.729k ± 1%      1.752k ±  1%  +1.31% (p=0.009 n=6)
ArrayEncode_Int32_2B/n=100                   3.923k ± 0%      3.929k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000                  28.33k ± 0%      28.38k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=10                  2.053k ± 1%      2.066k ±  1%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=100                 7.038k ± 0%      7.049k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=1000                59.38k ± 0%      59.44k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=10                    1.677k ± 4%      1.692k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=100                   3.263k ± 1%      3.257k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000                  21.88k ± 0%      21.92k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                    1.737k ± 1%      1.736k ±  1%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=100                   3.925k ± 1%      3.929k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%      28.35k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.503k ± 1%      2.498k ±  0%       ~ (p=0.420 n=6)
ArrayEncode_Int64_Wide/n=100                 11.26k ± 0%      11.26k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%      101.2k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=10                    3.092k ± 3%      3.097k ±  3%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                   5.522k ± 2%      5.519k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=1000                  35.15k ± 0%      35.22k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=10                    3.174k ± 1%      3.183k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=100                   8.534k ± 1%      8.557k ±  1%       ~ (p=0.974 n=6)
ArrayDecode_Int32_2B/n=1000                  71.01k ± 1%      71.09k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=10                  3.449k ± 1%      3.461k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 0%      12.15k ±  0%       ~ (p=0.039 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 0%      111.2k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=10                    2.929k ± 0%      2.913k ±  2%       ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=100                   5.515k ± 1%      5.530k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=1000                  34.57k ± 1%      34.65k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                    3.338k ± 1%      3.359k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_2B/n=100                   8.734k ± 1%      8.709k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=1000                  73.35k ± 0%      73.37k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                  4.289k ± 1%      4.293k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%      20.59k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000                196.0k ± 0%      196.1k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                     2.649k ± 1%      2.639k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Float32/n=100                    4.478k ± 1%      4.466k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                   26.37k ± 1%      26.28k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=10                     2.740k ± 2%      2.734k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=100                    4.821k ± 1%      4.812k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=1000                   29.05k ± 1%      29.03k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=10                        2.910k ± 1%      2.934k ±  1%       ~ (p=0.026 n=6)
ArrayDecode_Bool/n=100                       6.828k ± 0%      6.819k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=1000                      48.96k ± 1%      48.60k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_String/n=10                      4.655k ± 1%      4.665k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=100                     20.16k ± 0%      20.12k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=1000                    182.8k ± 1%      182.8k ±  0%       ~ (p=0.589 n=6)
UnionMapEncode/long                          2.931k ± 6%      3.041k ±  5%       ~ (p=0.180 n=6)
UnionMapEncode/string                        2.610k ± 3%      2.636k ±  4%       ~ (p=0.818 n=6)
TypeConvertersDecode/hit                      571.5 ± 1%       571.7 ±  0%       ~ (p=0.970 n=6)
TypeConvertersDecode/miss                     428.8 ± 0%       428.9 ± 15%       ~ (p=0.738 n=6)
GenericDecodeWithConverter                   5.075k ± 1%      5.080k ±  1%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/ptr             2.770k ± 0%      2.785k ±  3%       ~ (p=0.065 n=6)
NullableUnionConverterDecode/slice           2.704k ± 1%      2.700k ±  2%       ~ (p=0.818 n=6)
EmbeddedValDecode                            1.347k ± 1%      1.348k ±  1%       ~ (p=0.589 n=6)
EmbeddedPtrDecode                            1.349k ± 2%      1.347k ±  2%       ~ (p=0.937 n=6)
EmbeddedValEncode                            1.243k ± 5%      1.264k ±  3%       ~ (p=0.394 n=6)
EmbeddedPtrEncode                            1.234k ± 0%      1.258k ±  2%  +1.95% (p=0.009 n=6)
EnumArrayTextMarshalerEncode/10              5.032k ± 1%      5.055k ±  2%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.89k ± 0%      36.94k ±  0%       ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/1000            358.4k ± 0%      358.3k ±  0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                 1.199k ± 5%      1.165k ±  5%       ~ (p=0.093 n=6)
EnumEncode/symbols=3/index=2                 1.221k ± 3%      1.215k ±  2%       ~ (p=0.290 n=6)
EnumEncode/symbols=100/index=0               1.138k ± 2%      1.154k ±  3%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=99              5.397k ± 0%      5.405k ±  0%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10                  19.64k ± 1%      19.71k ±  1%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100                 171.4k ± 3%      174.7k ±  4%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/1000                2.098M ± 3%      2.171M ±  5%       ~ (p=0.041 n=6)
MapTextMarshalerEncode/10                    9.395k ± 1%      9.319k ±  1%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/100                   69.05k ± 0%      69.03k ±  1%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000                  756.6k ± 0%      755.8k ±  0%       ~ (p=0.240 n=6)
MapTimeKeyEncode/10                          11.99k ± 2%      11.98k ±  3%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                         94.74k ± 0%      94.88k ±  0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/1000                        945.2k ± 0%      946.0k ±  0%       ~ (p=0.937 n=6)
SuperheroDecode                              3.932k ± 1%      3.927k ±  1%       ~ (p=0.937 n=6)
SuperheroEncode                              3.239k ± 1%      3.263k ±  0%       ~ (p=0.026 n=6)
PartialSuperheroDecode                       1.714k ± 1%      1.704k ±  1%       ~ (p=0.310 n=6)
SuperheroGenericDecode                       41.09k ± 1%      40.87k ±  1%       ~ (p=0.093 n=6)
SuperheroReadNext                            15.36k ± 2%      15.45k ±  3%       ~ (p=0.937 n=6)
SuperheroGenericEncode                       30.57k ± 1%      30.46k ±  1%       ~ (p=0.485 n=6)
SuperheroWriteFlush                          2.835k ± 2%      2.855k ±  1%       ~ (p=0.093 n=6)
MapDecode/n=10                               41.82k ± 1%      41.79k ±  0%       ~ (p=0.818 n=6)
MapDecode/n=50                               182.3k ± 1%      182.4k ±  1%       ~ (p=0.619 n=6)
MapDecode/n=200                              809.8k ± 1%      810.4k ±  0%       ~ (p=0.937 n=6)
MapGenericDecode/n=10                        124.8k ± 1%      126.0k ±  1%       ~ (p=0.180 n=6)
MapGenericDecode/n=50                        569.0k ± 1%      571.8k ±  1%       ~ (p=0.589 n=6)
MapGenericDecode/n=200                       2.345M ± 1%      2.343M ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/128                           69.96k ± 1%      70.13k ±  1%       ~ (p=0.394 n=6)
DecodeSlabSize/512                           65.63k ± 0%      65.68k ±  0%       ~ (p=0.699 n=6)
DecodeSlabSize/1024                          64.89k ± 0%      65.04k ±  0%       ~ (p=0.310 n=6)
DecodeSlabSize/4096                          64.63k ± 0%      64.60k ±  1%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                       49.76k ± 0%      49.85k ±  0%  +0.17% (p=0.009 n=6)
EncodeWriteBufSize/512                       49.46k ± 0%      49.45k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                      49.43k ± 0%      49.45k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                      49.42k ± 0%      49.41k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                        77.49k ± 0%      77.51k ±  1%       ~ (p=0.485 n=6)
DecodeReadBufSize/512                        69.58k ± 1%      69.59k ±  1%       ~ (p=0.818 n=6)
DecodeReadBufSize/1024                       68.13k ± 0%      68.08k ±  0%       ~ (p=0.026 n=6)
DecodeReadBufSize/4096                       68.06k ± 1%      68.07k ±  1%       ~ (p=0.818 n=6)
NullableUnionPtrDecode                        990.8 ± 2%       990.3 ±  2%       ~ (p=0.978 n=6)
NullableUnionSliceDecode                     1.125k ± 2%      1.120k ±  1%       ~ (p=0.729 n=6)
SkipUnionRecordDecode                        1.626k ± 1%      1.637k ±  1%       ~ (p=0.818 n=6)
SkipRecursiveUnionDecode                     5.217k ± 1%      5.212k ±  0%       ~ (p=0.485 n=6)
RecursiveRecordDecode                        75.27k ± 1%      75.03k ±  1%       ~ (p=0.485 n=6)
RecursiveArrayDecode                         243.2k ± 2%      244.2k ±  1%       ~ (p=0.394 n=6)
ResolvedRecordDecode                         1.881k ± 1%      1.882k ±  1%       ~ (p=0.669 n=6)
RecursiveReadNext                            2.509M ± 9%      2.571M ±  6%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array                  2.594M ± 0%      2.598M ±  1%       ~ (p=0.240 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.699 n=6)
LargeBlockDecode/generic_array               83.37M ± 0%      83.34M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                         85.75M ± 0%      85.74M ±  0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                 84.94k ± 2%      85.56k ±  2%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32                85.14k ± 1%      86.15k ±  2%       ~ (p=0.240 n=6)
UnionGenericDecode                           16.65k ± 1%      16.57k ±  1%       ~ (p=0.180 n=6)
UnionGenericEncode                           10.20k ± 2%      10.16k ±  2%       ~ (p=0.485 n=6)
UnionMapStructDecode                         13.44k ± 1%      13.37k ±  2%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered         3.854k ± 1%      3.866k ±  1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered       12.57k ± 2%      12.66k ±  1%       ~ (p=0.065 n=6)
CodecBuildDisableCaching                     50.28k ± 4%      50.87k ±  3%       ~ (p=0.937 n=6)
SchemaParse                                  538.6k ± 1%      537.8k ±  1%       ~ (p=0.937 n=6)
geomean                                      19.70k           19.74k        +0.19%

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
ArrayDecode_Int32_1B/n=1000                837.0 ±  0%       837.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.0 ±  0%       861.0 ±  0%       ~ (p=0.113 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.0 ±  0%       877.5 ±  0%       ~ (p=0.448 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                865.0 ±  0%       865.0 ±  0%       ~ (p=0.913 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                916.0 ±  0%       919.0 ±  0%       ~ (p=0.197 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.5 ±  0%       809.0 ±  0%       ~ (p=0.545 n=6)
ArrayDecode_Int64_Wide/n=1000            1.012Ki ±  7%     1.012Ki ±  3%       ~ (p=0.810 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  0%       834.0 ±  0%       ~ (p=0.152 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 867.5 ±  1%       866.5 ±  0%       ~ (p=0.690 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.603Ki ±  1%     9.603Ki ±  1%       ~ (p=0.955 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.5 ±  1%       ~ (p=0.697 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.361Ki ±  0%       ~ (p=0.924 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.894Ki ±  0%     4.881Ki ±  0%       ~ (p=0.030 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.90Ki ±  0%       ~ (p=0.177 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.69Ki ±  1%     15.64Ki ±  1%       ~ (p=0.424 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.5 ±  0%       ~ (p=0.545 n=6)
MapTimeKeyEncode/100                     2.512Ki ±  0%     2.511Ki ±  0%       ~ (p=0.201 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  0%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  0%       51.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.015Ki ±  0%     2.013Ki ±  0%       ~ (p=0.558 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.738Ki ±  0%     2.739Ki ±  0%       ~ (p=0.368 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.25Ki ±  0%       ~ (p=0.643 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=0.545 n=6)
MapGenericDecode/n=10                    7.766Ki ±  0%     7.768Ki ±  0%       ~ (p=0.097 n=6)
MapGenericDecode/n=50                    34.14Ki ±  0%     34.13Ki ±  0%       ~ (p=0.526 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.773 n=6)
DecodeSlabSize/128                       3.183Ki ±  0%     3.185Ki ±  0%       ~ (p=0.156 n=6)
DecodeSlabSize/512                       2.682Ki ±  0%     2.685Ki ±  0%       ~ (p=0.091 n=6)
DecodeSlabSize/1024                      2.614Ki ±  0%     2.617Ki ±  0%       ~ (p=0.223 n=6)
DecodeSlabSize/4096                      2.619Ki ±  0%     2.617Ki ±  0%       ~ (p=0.851 n=6)
EncodeWriteBufSize/128                     66.00 ±  6%       68.50 ±  5%       ~ (p=0.026 n=6)
EncodeWriteBufSize/512                     54.00 ±  4%       55.50 ±  8%       ~ (p=0.165 n=6)
EncodeWriteBufSize/1024                    52.00 ±  6%       52.00 ±  4%       ~ (p=0.325 n=6)
EncodeWriteBufSize/4096                    13.00 ±  8%       14.00 ±  7%       ~ (p=0.242 n=6)
DecodeReadBufSize/128                    4.133Ki ±  0%     4.134Ki ±  0%       ~ (p=0.771 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=0.920 n=6)
DecodeReadBufSize/1024                   4.371Ki ±  0%     4.371Ki ±  0%       ~ (p=0.513 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.43Ki ±  0%       ~ (p=0.987 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=0.455 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.065 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.015Ki ±  1%     8.074Ki ±  1%       ~ (p=0.102 n=6)
UnionConverterEncoderBuild/32            8.187Ki ±  0%     8.183Ki ±  0%       ~ (p=0.623 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=0.727 n=6)
UnionGenericEncode                         25.50 ±  2%       25.00 ±  4%       ~ (p=0.545 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.5 ±  0%       ~ (p=0.182 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=0.896 n=6)
SchemaParse                              39.93Ki ±  0%     39.92Ki ±  0%       ~ (p=0.310 n=6)
geomean                                                ²                  +0.11%               ²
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
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 9%      11.00 ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 1%      122.5 ± 0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ± 6%      53.00 ± 4%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              201.0 ± 0%      202.0 ± 0%       ~ (p=0.567 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.510M ± 1%       1.509M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.6k ± 1%       103.9k ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       67.56k ± 1%       67.05k ± 3%       ~ (p=0.310 n=6)
geomean                               219.5k            219.1k       -0.20%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    30.52Ki ± 4%   30.71Ki ± 4%       ~ (p=0.968 n=6)
ZstdEncodeDecodeHighEntropyLong   35.36Ki ± 3%   34.98Ki ± 3%       ~ (p=0.394 n=6)
geomean                           50.99Ki        50.91Ki       -0.16%
¹ all samples are equal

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
Crc64/64KB             853.1k ± 0%       853.0k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.699 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
geomean                70.45k            70.45k       +0.00%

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
EncodeSmall              1.031k ± 0%       1.032k ± 3%       ~ (p=0.504 n=6)
EncodeRecord             1.296k ± 1%       1.292k ± 1%       ~ (p=0.734 n=6)
AppendEncodeSmall         863.3 ± 0%        863.1 ± 0%       ~ (p=0.030 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.775 n=6)
geomean                  1.063k            1.062k       -0.07%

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
