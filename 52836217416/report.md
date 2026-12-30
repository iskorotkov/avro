## Benchmark report

**No change over 4%**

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
ArrayEncode_Int32_1B/n=10                    1.662k ± 0%      1.670k ±  3%       ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=100                   3.268k ± 1%      3.274k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%      21.87k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=10                    1.730k ± 1%      1.731k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=100                   3.925k ± 0%      3.921k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000                  28.35k ± 0%      28.34k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=10                  2.064k ± 0%      2.051k ±  1%  -0.65% (p=0.009 n=6)
ArrayEncode_Int32_Wide/n=100                 7.040k ± 0%      7.040k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=1000                59.37k ± 0%      59.47k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=10                    1.671k ± 2%      1.682k ±  5%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=100                   3.267k ± 0%      3.269k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000                  21.87k ± 0%      21.90k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=10                    1.728k ± 0%      1.728k ±  0%       ~ (p=0.615 n=6)
ArrayEncode_Int64_2B/n=100                   3.920k ± 0%      3.924k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%      28.35k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10                  2.495k ± 1%      2.490k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%      11.24k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int64_Wide/n=1000                101.2k ± 0%      101.1k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                    3.080k ± 1%      3.094k ±  2%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=100                   5.515k ± 1%      5.511k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                  35.20k ± 1%      35.20k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                    3.159k ± 1%      3.167k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                   8.556k ± 0%      8.528k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=1000                  71.07k ± 1%      70.91k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                  3.449k ± 1%      3.454k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=100                 12.10k ± 1%      12.09k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 0%      111.5k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10                    2.919k ± 1%      2.926k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=100                   5.532k ± 1%      5.525k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000                  34.58k ± 1%      34.63k ±  1%       ~ (p=0.041 n=6)
ArrayDecode_Int64_2B/n=10                    3.336k ± 1%      3.337k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                   8.701k ± 1%      8.702k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=1000                  73.39k ± 1%      73.39k ±  1%       ~ (p=0.729 n=6)
ArrayDecode_Int64_Wide/n=10                  4.293k ± 1%      4.295k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.62k ± 0%      20.64k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000                195.7k ± 0%      196.4k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                     2.654k ± 1%      2.644k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=100                    4.474k ± 1%      4.476k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=1000                   26.37k ± 1%      26.41k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=10                     2.723k ± 1%      2.735k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=100                    4.807k ± 1%      4.816k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=1000                   29.02k ± 1%      29.02k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                        2.916k ± 1%      2.925k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=100                       6.821k ± 0%      6.826k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=1000                      48.95k ± 0%      48.75k ±  0%       ~ (p=0.015 n=6)
ArrayDecode_String/n=10                      4.632k ± 1%      4.641k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                     20.12k ± 0%      20.10k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=1000                    183.2k ± 1%      183.3k ±  1%       ~ (p=0.937 n=6)
UnionMapEncode/long                          3.087k ± 5%      2.985k ±  5%       ~ (p=0.093 n=6)
UnionMapEncode/string                        2.693k ± 5%      2.676k ±  3%       ~ (p=0.394 n=6)
TypeConvertersDecode/hit                      574.9 ± 1%       570.3 ±  2%       ~ (p=0.310 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%       428.8 ± 15%       ~ (p=0.481 n=6)
GenericDecodeWithConverter                   5.076k ± 1%      5.068k ±  1%       ~ (p=0.900 n=6)
NullableUnionConverterDecode/ptr             2.772k ± 0%      2.767k ±  1%       ~ (p=0.394 n=6)
NullableUnionConverterDecode/slice           2.702k ± 1%      2.718k ±  1%       ~ (p=0.199 n=6)
EmbeddedValDecode                            1.349k ± 3%      1.336k ±  4%       ~ (p=0.818 n=6)
EmbeddedPtrDecode                            1.370k ± 2%      1.344k ±  0%  -1.93% (p=0.009 n=6)
EmbeddedValEncode                            1.236k ± 4%      1.256k ±  8%       ~ (p=0.240 n=6)
EmbeddedPtrEncode                            1.246k ± 1%      1.249k ±  1%       ~ (p=0.558 n=6)
EnumArrayTextMarshalerEncode/10              5.103k ± 1%      5.063k ±  3%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100             36.89k ± 0%      36.90k ±  0%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000            357.9k ± 0%      357.9k ±  0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                 1.193k ± 5%      1.186k ±  4%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2                 1.219k ± 4%      1.234k ±  3%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=0               1.148k ± 3%      1.146k ±  1%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=99              5.405k ± 0%      5.404k ±  0%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10                  19.64k ± 1%      19.52k ±  1%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/100                 173.8k ± 2%      171.5k ±  4%       ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/1000                2.103M ± 4%      2.098M ±  3%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                    9.296k ± 1%      9.285k ±  3%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/100                   69.07k ± 1%      69.05k ±  0%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/1000                  756.3k ± 0%      755.5k ±  1%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                          11.96k ± 2%      12.00k ±  1%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                         94.70k ± 0%      94.67k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                        945.1k ± 0%      945.7k ±  0%       ~ (p=0.485 n=6)
SuperheroDecode                              3.940k ± 1%      3.935k ±  1%       ~ (p=0.699 n=6)
SuperheroEncode                              3.259k ± 1%      3.260k ±  1%       ~ (p=0.619 n=6)
PartialSuperheroDecode                       1.688k ± 2%      1.713k ±  1%       ~ (p=0.065 n=6)
SuperheroGenericDecode                       40.71k ± 1%      40.83k ±  1%       ~ (p=0.818 n=6)
SuperheroReadNext                            15.48k ± 2%      15.36k ±  2%       ~ (p=0.310 n=6)
SuperheroGenericEncode                       30.47k ± 1%      30.55k ±  2%       ~ (p=0.937 n=6)
SuperheroWriteFlush                          2.852k ± 1%      2.852k ±  1%       ~ (p=1.000 n=6)
MapDecode/n=10                               41.80k ± 1%      41.70k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=50                               182.7k ± 1%      182.7k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=200                              814.0k ± 1%      809.9k ±  1%       ~ (p=0.310 n=6)
MapGenericDecode/n=10                        125.5k ± 1%      126.7k ±  1%       ~ (p=0.065 n=6)
MapGenericDecode/n=50                        567.7k ± 2%      571.7k ±  2%       ~ (p=0.699 n=6)
MapGenericDecode/n=200                       2.359M ± 1%      2.356M ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/128                           69.85k ± 1%      69.69k ±  0%       ~ (p=0.699 n=6)
DecodeSlabSize/512                           65.61k ± 0%      65.59k ±  0%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                          65.00k ± 0%      65.05k ±  1%       ~ (p=0.589 n=6)
DecodeSlabSize/4096                          64.79k ± 0%      64.76k ±  1%       ~ (p=0.485 n=6)
EncodeWriteBufSize/128                       49.76k ± 0%      49.63k ±  0%       ~ (p=0.093 n=6)
EncodeWriteBufSize/512                       49.42k ± 0%      49.39k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                      49.41k ± 0%      49.40k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                      49.38k ± 0%      49.38k ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/128                        77.38k ± 0%      77.45k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/512                        69.44k ± 1%      69.53k ±  1%       ~ (p=0.937 n=6)
DecodeReadBufSize/1024                       68.08k ± 1%      68.16k ±  1%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                       67.99k ± 1%      68.04k ±  0%       ~ (p=0.900 n=6)
NullableUnionPtrDecode                        967.3 ± 2%       979.2 ±  1%       ~ (p=0.835 n=6)
NullableUnionSliceDecode                     1.133k ± 2%      1.132k ±  2%       ~ (p=0.331 n=6)
SkipUnionRecordDecode                        1.638k ± 1%      1.637k ±  1%       ~ (p=0.669 n=6)
SkipRecursiveUnionDecode                     5.214k ± 0%      5.214k ±  0%       ~ (p=0.937 n=6)
RecursiveRecordDecode                        75.82k ± 1%      75.77k ±  1%       ~ (p=0.937 n=6)
RecursiveArrayDecode                         244.1k ± 0%      243.0k ±  1%       ~ (p=0.180 n=6)
ResolvedRecordDecode                         1.882k ± 1%      1.882k ±  1%       ~ (p=0.377 n=6)
RecursiveReadNext                            2.550M ± 7%      2.472M ±  7%       ~ (p=0.180 n=6)
LargeBlockDecode/long_array                  2.598M ± 0%      2.600M ±  1%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.132 n=6)
LargeBlockDecode/generic_array               83.41M ± 0%      83.37M ±  0%       ~ (p=0.818 n=6)
LargeBlockDecode/map                         85.68M ± 0%      85.62M ±  0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/2                 86.09k ± 2%      85.61k ±  3%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32                85.19k ± 1%      86.38k ±  2%       ~ (p=0.093 n=6)
UnionGenericDecode                           16.68k ± 1%      16.66k ±  1%       ~ (p=0.589 n=6)
UnionGenericEncode                           10.11k ± 2%      10.23k ±  1%       ~ (p=0.065 n=6)
UnionMapStructDecode                         13.47k ± 1%      13.41k ±  2%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered         3.849k ± 1%      3.841k ±  2%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered       12.58k ± 1%      12.52k ±  1%       ~ (p=0.132 n=6)
CodecBuildDisableCaching                     50.91k ± 3%      50.55k ±  2%       ~ (p=0.818 n=6)
SchemaParse                                  539.5k ± 2%      538.5k ±  1%       ~ (p=0.699 n=6)
geomean                                      19.72k           19.71k        -0.06%

                                       │    base.txt     │               head.txt               │
                                       │      B/op       │     B/op      vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                834.5 ±  0%       835.0 ± 0%       ~ (p=0.182 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                856.5 ±  0%       856.5 ± 0%       ~ (p=0.535 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              873.0 ±  7%       872.0 ± 0%       ~ (p=0.413 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                861.0 ±  0%       861.0 ± 1%       ~ (p=0.318 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                910.5 ±  0%       909.0 ± 0%       ~ (p=0.119 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             1022.0 ±  1%      1019.0 ± 0%       ~ (p=0.524 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 833.0 ±  0%       833.0 ± 0%       ~ (p=0.688 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 861.0 ±  0%       862.0 ± 0%       ~ (p=0.695 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    819.0 ±  0%       819.0 ± 0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.559Ki ±  2%     9.559Ki ± 0%       ~ (p=0.545 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ± 0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.358Ki ±  0%     4.358Ki ± 0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.0 ±  0%       646.0 ± 0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.880Ki ±  0%     4.876Ki ± 0%       ~ (p=0.327 n=6)
MapTextUnmarshalerDecode/1000            96.80Ki ±  0%     96.89Ki ± 0%       ~ (p=0.513 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.48Ki ±  1%     15.48Ki ± 1%       ~ (p=0.394 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.5 ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.507Ki ±  0%     2.507Ki ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    31.54Ki ±  2%     31.54Ki ± 0%       ~ (p=1.000 n=6)
SuperheroDecode                            50.50 ±  1%       51.00 ± 2%       ~ (p=0.545 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.011Ki ±  0%     2.010Ki ± 0%       ~ (p=0.481 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ± 0%       ~ (p=0.864 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ± 0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.738Ki ±  0%     2.738Ki ± 0%       ~ (p=0.974 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ± 0%       ~ (p=0.569 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.62Ki ± 0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.770Ki ±  0%     7.769Ki ± 0%       ~ (p=0.879 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ± 0%       ~ (p=0.803 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.178Ki ±  0%     3.179Ki ± 0%       ~ (p=0.374 n=6)
DecodeSlabSize/512                       2.679Ki ±  0%     2.678Ki ± 0%       ~ (p=0.364 n=6)
DecodeSlabSize/1024                      2.613Ki ±  0%     2.613Ki ± 0%       ~ (p=0.537 n=6)
DecodeSlabSize/4096                      2.609Ki ±  0%     2.610Ki ± 0%       ~ (p=0.974 n=6)
EncodeWriteBufSize/128                     63.00 ±  3%       61.50 ± 4%       ~ (p=0.210 n=6)
EncodeWriteBufSize/512                     50.00 ±  2%       49.00 ± 2%       ~ (p=0.567 n=6)
EncodeWriteBufSize/1024                    47.00 ± 13%       47.00 ± 4%       ~ (p=0.727 n=6)
EncodeWriteBufSize/4096                    12.00 ±  0%       12.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                    4.128Ki ±  0%     4.129Ki ± 0%       ~ (p=0.121 n=6)
DecodeReadBufSize/512                    3.961Ki ±  0%     3.962Ki ± 0%       ~ (p=0.061 n=6)
DecodeReadBufSize/1024                   4.367Ki ±  0%     4.367Ki ± 0%       ~ (p=0.939 n=6)
DecodeReadBufSize/4096                   7.336Ki ±  0%     7.335Ki ± 0%       ~ (p=0.494 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.42Ki ± 0%       ~ (p=0.675 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 0%       ~ (p=0.455 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ± 0%       ~ (p=0.530 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ± 0%       ~ (p=0.991 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ± 0%       ~ (p=0.729 n=6)
UnionConverterEncoderBuild/2             8.059Ki ±  0%     8.054Ki ± 0%       ~ (p=0.727 n=6)
UnionConverterEncoderBuild/32            8.166Ki ±  1%     8.163Ki ± 1%       ~ (p=0.786 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ± 0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       916.0 ±  0%       916.0 ± 0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       112.5 ±  0%       113.0 ± 1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ± 0%       ~ (p=0.152 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.778Ki ± 0%       ~ (p=0.697 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ± 0%       ~ (p=0.896 n=6)
geomean                                                ²                 -0.03%               ²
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
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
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
LargeBlockDecode/record_array             52.00 ± 2%      52.00 ± 2%       ~ (p=0.991 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.729 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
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
DeflateEncode                         1.509M ± 1%       1.514M ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 1%       103.9k ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeHighEntropyLong       67.14k ± 1%       67.20k ± 2%       ~ (p=0.818 n=6)
geomean                               219.1k            219.4k       +0.14%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    30.17Ki ± 4%   30.12Ki ± 4%       ~ (p=0.788 n=6)
ZstdEncodeDecodeHighEntropyLong   34.75Ki ± 1%   34.84Ki ± 2%       ~ (p=0.290 n=6)
geomean                           50.50Ki        50.51Ki       +0.03%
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
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.093 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.786 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.197 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.34k ± 0%       53.35k ± 0%       ~ (p=0.937 n=6)
geomean                70.44k            70.45k       +0.01%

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
