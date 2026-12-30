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
ArrayEncode_Int32_1B/n=10                    1.669k ± 1%       1.671k ± 2%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=100                   3.270k ± 0%       3.272k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 0%       21.90k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=10                    1.728k ± 1%       1.735k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=100                   3.921k ± 1%       3.923k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000                  28.35k ± 0%       28.35k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                  2.052k ± 1%       2.055k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100                 7.052k ± 0%       7.045k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000                59.41k ± 0%       59.49k ± 0%       ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=10                    1.679k ± 3%       1.685k ± 4%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=100                   3.264k ± 1%       3.261k ± 1%       ~ (p=0.623 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%       21.88k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=10                    1.731k ± 1%       1.729k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                   3.922k ± 1%       3.924k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%       28.37k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=10                  2.493k ± 1%       2.496k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=100                 11.24k ± 0%       11.25k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%       101.0k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                    3.095k ± 1%       3.097k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                   5.512k ± 1%       5.508k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=1000                  35.24k ± 1%       35.13k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10                    3.190k ± 1%       3.170k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=100                   8.540k ± 0%       8.542k ± 1%       ~ (p=0.623 n=6)
ArrayDecode_Int32_2B/n=1000                  71.00k ± 0%       71.00k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                  3.465k ± 1%       3.452k ± 0%       ~ (p=0.015 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 0%       12.12k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=1000                111.4k ± 0%       111.4k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10                    2.918k ± 1%       2.924k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                   5.541k ± 1%       5.524k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_Int64_1B/n=1000                  34.59k ± 1%       34.63k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                    3.345k ± 1%       3.344k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                   8.689k ± 0%       8.706k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                  73.37k ± 1%       73.36k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                  4.302k ± 1%       4.295k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=100                 20.63k ± 0%       20.64k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000                196.3k ± 0%       196.1k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                     2.640k ± 1%       2.647k ± 1%       ~ (p=0.563 n=6)
ArrayDecode_Float32/n=100                    4.468k ± 1%       4.486k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                   26.35k ± 1%       26.36k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                     2.758k ± 1%       2.741k ± 3%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100                    4.796k ± 1%       4.825k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=1000                   28.96k ± 1%       29.03k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                        2.933k ± 1%       2.916k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=100                       6.824k ± 0%       6.845k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=1000                      48.87k ± 1%       48.84k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                      4.647k ± 5%       4.657k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                     20.12k ± 0%       20.16k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=1000                    182.8k ± 1%       182.0k ± 1%       ~ (p=0.394 n=6)
UnionMapEncode/long                          3.044k ± 4%       3.033k ± 6%       ~ (p=0.589 n=6)
UnionMapEncode/string                        2.653k ± 4%       2.671k ± 4%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                      571.2 ± 0%        571.7 ± 1%       ~ (p=0.582 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%        428.9 ± 0%       ~ (p=0.801 n=6)
GenericDecodeWithConverter                   5.087k ± 1%       5.094k ± 1%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/ptr             2.772k ± 1%       2.772k ± 1%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/slice           2.707k ± 1%       2.706k ± 1%       ~ (p=0.818 n=6)
EmbeddedValDecode                            1.336k ± 2%       1.336k ± 2%       ~ (p=0.970 n=6)
EmbeddedPtrDecode                            1.346k ± 4%       1.358k ± 1%       ~ (p=0.619 n=6)
EmbeddedValEncode                            1.232k ± 7%       1.244k ± 4%       ~ (p=1.000 n=6)
EmbeddedPtrEncode                            1.246k ± 1%       1.258k ± 2%       ~ (p=0.513 n=6)
EnumArrayTextMarshalerEncode/10              5.068k ± 0%       5.079k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100             36.86k ± 0%       36.93k ± 0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000            358.8k ± 0%       358.3k ± 0%       ~ (p=0.240 n=6)
EnumEncode/symbols=3/index=0                 1.161k ± 6%       1.179k ± 4%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2                 1.209k ± 7%       1.216k ± 4%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0               1.156k ± 6%       1.145k ± 2%       ~ (p=0.556 n=6)
EnumEncode/symbols=100/index=99              5.413k ± 1%       5.396k ± 0%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                  19.78k ± 4%       19.63k ± 1%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100                 173.9k ± 5%       173.9k ± 1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000                2.173M ± 4%       2.161M ± 2%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                    9.341k ± 1%       9.336k ± 1%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/100                   69.18k ± 0%       69.12k ± 0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/1000                  756.2k ± 0%       755.6k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                          12.00k ± 2%       12.00k ± 2%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                         94.60k ± 0%       94.71k ± 0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                        944.7k ± 0%       946.9k ± 0%       ~ (p=0.041 n=6)
SuperheroDecode                              3.947k ± 1%       3.925k ± 1%       ~ (p=0.394 n=6)
SuperheroEncode                              3.257k ± 1%       3.256k ± 1%       ~ (p=0.937 n=6)
PartialSuperheroDecode                       1.702k ± 1%       1.714k ± 1%       ~ (p=0.699 n=6)
SuperheroGenericDecode                       41.14k ± 1%       40.75k ± 2%       ~ (p=0.065 n=6)
SuperheroReadNext                            15.37k ± 2%       15.52k ± 2%       ~ (p=0.394 n=6)
SuperheroGenericEncode                       30.36k ± 2%       30.58k ± 1%       ~ (p=0.180 n=6)
SuperheroWriteFlush                          2.841k ± 1%       2.842k ± 1%       ~ (p=1.000 n=6)
MapDecode/n=10                               41.81k ± 1%       41.90k ± 1%       ~ (p=0.132 n=6)
MapDecode/n=50                               182.2k ± 1%       182.8k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=200                              809.8k ± 1%       810.7k ± 1%       ~ (p=0.310 n=6)
MapGenericDecode/n=10                        125.2k ± 2%       126.4k ± 1%       ~ (p=0.026 n=6)
MapGenericDecode/n=50                        573.7k ± 1%       574.8k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=200                       2.366M ± 2%       2.360M ± 1%       ~ (p=0.485 n=6)
DecodeSlabSize/128                           70.00k ± 1%       69.88k ± 1%       ~ (p=0.394 n=6)
DecodeSlabSize/512                           65.51k ± 0%       65.70k ± 0%       ~ (p=0.093 n=6)
DecodeSlabSize/1024                          65.06k ± 0%       64.92k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                          64.55k ± 0%       64.61k ± 1%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                       49.80k ± 0%       49.77k ± 0%       ~ (p=0.132 n=6)
EncodeWriteBufSize/512                       49.45k ± 0%       49.46k ± 0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/1024                      49.45k ± 0%       49.45k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/4096                      49.42k ± 0%       49.43k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/128                        77.85k ± 1%       77.79k ± 1%       ~ (p=0.699 n=6)
DecodeReadBufSize/512                        69.77k ± 1%       69.64k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/1024                       68.02k ± 0%       68.31k ± 0%       ~ (p=0.041 n=6)
DecodeReadBufSize/4096                       68.15k ± 1%       67.96k ± 1%       ~ (p=0.310 n=6)
NullableUnionPtrDecode                        991.3 ± 2%        967.4 ± 5%       ~ (p=0.058 n=6)
NullableUnionSliceDecode                     1.135k ± 2%       1.120k ± 3%       ~ (p=0.240 n=6)
SkipUnionRecordDecode                        1.638k ± 1%       1.638k ± 1%       ~ (p=0.394 n=6)
SkipRecursiveUnionDecode                     5.216k ± 1%       5.217k ± 0%       ~ (p=0.937 n=6)
RecursiveRecordDecode                        75.42k ± 1%       75.19k ± 1%       ~ (p=0.699 n=6)
RecursiveArrayDecode                         243.7k ± 1%       243.2k ± 0%       ~ (p=0.310 n=6)
ResolvedRecordDecode                         1.882k ± 1%       1.881k ± 1%       ~ (p=0.368 n=6)
RecursiveReadNext                            2.477M ± 3%       2.439M ± 4%       ~ (p=0.093 n=6)
LargeBlockDecode/long_array                  2.599M ± 0%       2.602M ± 1%       ~ (p=0.132 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%       ~ (p=0.310 n=6)
LargeBlockDecode/generic_array               83.32M ± 0%       83.32M ± 0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                         85.79M ± 0%       85.73M ± 0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2                 85.55k ± 0%       85.61k ± 2%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32                86.29k ± 3%       87.01k ± 2%       ~ (p=0.818 n=6)
UnionGenericDecode                           16.68k ± 3%       16.64k ± 1%       ~ (p=0.937 n=6)
UnionGenericEncode                           10.14k ± 3%       10.13k ± 2%       ~ (p=0.589 n=6)
UnionMapStructDecode                         13.44k ± 2%       13.54k ± 1%       ~ (p=0.310 n=6)
UnionResolvedStructDecode/registered         3.885k ± 1%       3.887k ± 1%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/unregistered       12.64k ± 1%       12.63k ± 2%       ~ (p=0.818 n=6)
CodecBuildDisableCaching                     50.05k ± 1%       50.57k ± 2%       ~ (p=0.065 n=6)
SchemaParse                                  538.7k ± 1%       539.8k ± 1%       ~ (p=0.589 n=6)
geomean                                      19.72k            19.73k       +0.02%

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
ArrayDecode_Int32_1B/n=1000                837.0 ±  1%       836.0 ±  0%       ~ (p=0.405 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.5 ±  0%       860.0 ±  0%       ~ (p=0.340 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              879.0 ±  3%       878.0 ±  1%       ~ (p=0.245 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.5 ±  0%       864.0 ±  0%       ~ (p=0.253 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                920.5 ±  1%       916.0 ±  1%       ~ (p=0.418 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       808.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.012Ki ±  0%     1.011Ki ±  0%       ~ (p=0.506 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  0%       834.5 ±  0%       ~ (p=0.238 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 864.0 ±  0%       864.5 ±  0%       ~ (p=0.647 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.603Ki ±  0%     9.594Ki ±  2%       ~ (p=0.578 n=6)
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
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.361Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.0 ±  0%       645.5 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.887Ki ±  0%     4.889Ki ±  0%       ~ (p=0.842 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.82Ki ±  0%       ~ (p=0.297 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.58Ki ±  1%     15.58Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    31.82Ki ±  1%     32.11Ki ±  2%       ~ (p=0.545 n=6)
SuperheroDecode                            51.00 ±  2%       51.00 ±  0%       ~ (p=0.455 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.014Ki ±  0%     2.013Ki ±  0%       ~ (p=0.556 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.738Ki ±  0%     2.739Ki ±  0%       ~ (p=0.132 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.805 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.64Ki ±  0%       ~ (p=0.182 n=6)
MapGenericDecode/n=10                    7.770Ki ±  0%     7.767Ki ±  0%       ~ (p=0.926 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.045 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.183Ki ±  0%     3.183Ki ±  0%       ~ (p=0.656 n=6)
DecodeSlabSize/512                       2.683Ki ±  0%     2.684Ki ±  0%       ~ (p=0.171 n=6)
DecodeSlabSize/1024                      2.615Ki ±  0%     2.618Ki ±  0%       ~ (p=0.123 n=6)
DecodeSlabSize/4096                      2.618Ki ±  0%     2.610Ki ±  1%       ~ (p=0.918 n=6)
EncodeWriteBufSize/128                     68.50 ±  4%       69.00 ±  6%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     54.50 ±  5%       55.00 ±  4%       ~ (p=0.494 n=6)
EncodeWriteBufSize/1024                    52.00 ±  4%       53.00 ±  4%       ~ (p=0.578 n=6)
EncodeWriteBufSize/4096                    14.00 ±  7%       14.00 ±  7%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.134Ki ±  0%     4.135Ki ±  0%       ~ (p=0.444 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.967Ki ±  0%       ~ (p=0.193 n=6)
DecodeReadBufSize/1024                   4.372Ki ±  0%     4.372Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.341Ki ±  0%     7.340Ki ±  0%       ~ (p=0.080 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       3.000 ± 33%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.673 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.368 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.892 n=6)
UnionConverterEncoderBuild/2             8.037Ki ±  1%     8.048Ki ±  0%       ~ (p=0.331 n=6)
UnionConverterEncoderBuild/32            8.185Ki ±  0%     8.175Ki ±  1%       ~ (p=0.589 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.254Ki ±  0%       ~ (p=0.567 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       916.0 ±  0%       916.5 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     899.5 ±  0%       899.0 ±  0%       ~ (p=0.121 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=0.675 n=6)
SchemaParse                              39.95Ki ±  0%     39.93Ki ±  0%       ~ (p=0.396 n=6)
geomean                                                ²                  +0.18%               ²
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
DecodeSlabSize/128                        26.00 ± 4%      26.00 ± 0%       ~ (p=1.000 n=6)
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
RecursiveArrayDecode                      123.0 ± 0%      123.0 ± 1%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 1%      52.00 ± 2%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.892 n=6)
UnionConverterEncoderBuild/2              201.0 ± 0%      202.0 ± 0%       ~ (p=0.242 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 1%       1.510M ± 0%       ~ (p=0.589 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 1%       103.6k ± 0%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       67.61k ± 1%       67.16k ± 1%       ~ (p=0.699 n=6)
geomean                               219.6k            219.0k       -0.27%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    30.84Ki ± 6%   30.25Ki ± 4%       ~ (p=0.240 n=6)
ZstdEncodeDecodeHighEntropyLong   35.09Ki ± 2%   35.01Ki ± 2%       ~ (p=0.699 n=6)
geomean                           51.04Ki        50.67Ki       -0.72%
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
Crc64/64KB             853.0k ± 0%       853.1k ± 0%       ~ (p=0.093 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.310 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.255 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%  -0.01% (p=0.006 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.699 n=6)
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
EncodeSmall              1.031k ± 0%       1.031k ± 0%       ~ (p=1.000 n=6)
EncodeRecord             1.295k ± 1%       1.289k ± 0%       ~ (p=0.180 n=6)
AppendEncodeSmall         863.3 ± 0%        863.3 ± 0%       ~ (p=0.684 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.729 n=6)
geomean                  1.062k            1.061k       -0.10%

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
