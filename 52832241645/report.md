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
ArrayEncode_Int32_1B/n=10                    1.662k ± 1%       1.655k ± 1%       ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=100                   3.272k ± 1%       3.270k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=1000                  21.87k ± 0%       21.87k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=10                    1.745k ± 0%       1.731k ± 1%  -0.77% (p=0.004 n=6)
ArrayEncode_Int32_2B/n=100                   3.927k ± 0%       3.923k ± 0%       ~ (p=0.370 n=6)
ArrayEncode_Int32_2B/n=1000                  28.33k ± 0%       28.36k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10                  2.060k ± 1%       2.056k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100                 7.041k ± 0%       7.041k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000                59.33k ± 0%       59.43k ± 0%       ~ (p=0.026 n=6)
ArrayEncode_Int64_1B/n=10                    1.672k ± 4%       1.674k ± 2%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                   3.265k ± 0%       3.260k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=1000                  21.86k ± 0%       21.91k ± 0%       ~ (p=0.015 n=6)
ArrayEncode_Int64_2B/n=10                    1.740k ± 1%       1.725k ± 0%  -0.86% (p=0.009 n=6)
ArrayEncode_Int64_2B/n=100                   3.925k ± 0%       3.923k ± 0%       ~ (p=0.294 n=6)
ArrayEncode_Int64_2B/n=1000                  28.33k ± 0%       28.34k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.493k ± 0%       2.486k ± 0%       ~ (p=0.372 n=6)
ArrayEncode_Int64_Wide/n=100                 11.24k ± 0%       11.24k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%       101.0k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                    3.056k ± 2%       3.059k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                   5.534k ± 1%       5.521k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=1000                  35.20k ± 0%       35.18k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10                    3.162k ± 1%       3.159k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                   8.551k ± 0%       8.539k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=1000                  70.91k ± 0%       70.98k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                  3.449k ± 1%       3.458k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 0%       12.12k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=1000                111.3k ± 0%       111.2k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=10                    2.915k ± 1%       2.918k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=100                   5.521k ± 0%       5.529k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000                  34.56k ± 0%       34.63k ± 0%       ~ (p=0.015 n=6)
ArrayDecode_Int64_2B/n=10                    3.325k ± 1%       3.327k ± 1%       ~ (p=0.615 n=6)
ArrayDecode_Int64_2B/n=100                   8.707k ± 0%       8.710k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=1000                  73.02k ± 0%       73.29k ± 0%       ~ (p=0.015 n=6)
ArrayDecode_Int64_Wide/n=10                  4.293k ± 1%       4.300k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.64k ± 0%       20.63k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=1000                196.0k ± 0%       195.9k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                     2.638k ± 0%       2.641k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100                    4.472k ± 0%       4.479k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float32/n=1000                   26.33k ± 0%       26.25k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=10                     2.720k ± 1%       2.707k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=100                    4.811k ± 1%       4.808k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000                   29.00k ± 0%       28.92k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=10                        2.918k ± 1%       2.916k ± 0%       ~ (p=0.900 n=6)
ArrayDecode_Bool/n=100                       6.819k ± 0%       6.847k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=1000                      48.76k ± 0%       48.88k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                      4.619k ± 1%       4.632k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=100                     20.11k ± 1%       20.19k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=1000                    182.3k ± 0%       182.6k ± 1%       ~ (p=0.937 n=6)
UnionMapEncode/long                          2.947k ± 7%       2.883k ± 5%       ~ (p=0.180 n=6)
UnionMapEncode/string                        2.596k ± 4%       2.593k ± 3%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                      573.2 ± 1%        571.0 ± 3%       ~ (p=0.699 n=6)
TypeConvertersDecode/miss                     428.6 ± 0%        428.6 ± 0%       ~ (p=0.732 n=6)
GenericDecodeWithConverter                   5.056k ± 1%       5.066k ± 1%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/ptr             2.772k ± 2%       2.771k ± 2%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/slice           2.700k ± 1%       2.701k ± 2%       ~ (p=0.667 n=6)
EmbeddedValDecode                            1.345k ± 1%       1.334k ± 2%       ~ (p=0.589 n=6)
EmbeddedPtrDecode                            1.344k ± 2%       1.354k ± 1%       ~ (p=0.942 n=6)
EmbeddedValEncode                            1.253k ± 2%       1.228k ± 4%       ~ (p=0.180 n=6)
EmbeddedPtrEncode                            1.232k ± 4%       1.232k ± 2%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/10              5.072k ± 1%       5.054k ± 2%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.79k ± 0%       36.84k ± 1%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/1000            357.6k ± 0%       357.7k ± 0%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=0                 1.179k ± 5%       1.184k ± 5%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2                 1.218k ± 3%       1.221k ± 5%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=0               1.131k ± 2%       1.134k ± 2%       ~ (p=0.240 n=6)
EnumEncode/symbols=100/index=99              5.369k ± 0%       5.374k ± 0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                  19.61k ± 1%       19.43k ± 5%       ~ (p=0.132 n=6)
MapTextUnmarshalerDecode/100                 172.7k ± 3%       168.5k ± 3%       ~ (p=0.132 n=6)
MapTextUnmarshalerDecode/1000                2.128M ± 2%       2.088M ± 4%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                    9.296k ± 1%       9.307k ± 2%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                   69.06k ± 0%       69.07k ± 0%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000                  754.9k ± 0%       755.2k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                          11.89k ± 1%       11.90k ± 1%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                         94.65k ± 0%       94.66k ± 0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/1000                        943.5k ± 0%       943.7k ± 0%       ~ (p=0.699 n=6)
SuperheroDecode                              3.929k ± 1%       3.919k ± 1%       ~ (p=0.818 n=6)
SuperheroEncode                              3.249k ± 1%       3.252k ± 1%       ~ (p=0.485 n=6)
PartialSuperheroDecode                       1.688k ± 1%       1.697k ± 1%       ~ (p=0.937 n=6)
SuperheroGenericDecode                       40.76k ± 1%       40.60k ± 2%       ~ (p=0.937 n=6)
SuperheroReadNext                            15.29k ± 1%       15.47k ± 2%       ~ (p=0.240 n=6)
SuperheroGenericEncode                       30.18k ± 2%       30.52k ± 2%       ~ (p=0.240 n=6)
SuperheroWriteFlush                          2.851k ± 1%       2.849k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=10                               41.48k ± 1%       41.38k ± 0%       ~ (p=0.485 n=6)
MapDecode/n=50                               181.5k ± 1%       182.7k ± 1%       ~ (p=0.041 n=6)
MapDecode/n=200                              810.8k ± 0%       809.5k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=10                        124.2k ± 1%       125.1k ± 1%       ~ (p=0.132 n=6)
MapGenericDecode/n=50                        570.0k ± 1%       573.1k ± 1%       ~ (p=0.065 n=6)
MapGenericDecode/n=200                       2.349M ± 1%       2.348M ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/128                           69.48k ± 1%       69.56k ± 1%       ~ (p=0.180 n=6)
DecodeSlabSize/512                           65.30k ± 0%       65.32k ± 0%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                          64.74k ± 0%       64.77k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/4096                          64.42k ± 0%       64.36k ± 1%       ~ (p=0.937 n=6)
EncodeWriteBufSize/128                       49.60k ± 0%       49.58k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/512                       49.31k ± 0%       49.32k ± 0%       ~ (p=0.065 n=6)
EncodeWriteBufSize/1024                      49.31k ± 0%       49.30k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                      49.30k ± 0%       49.30k ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                        77.19k ± 0%       77.33k ± 0%       ~ (p=0.310 n=6)
DecodeReadBufSize/512                        69.38k ± 0%       69.25k ± 0%       ~ (p=0.093 n=6)
DecodeReadBufSize/1024                       67.82k ± 0%       67.84k ± 0%       ~ (p=0.589 n=6)
DecodeReadBufSize/4096                       67.57k ± 0%       67.65k ± 1%       ~ (p=0.589 n=6)
NullableUnionPtrDecode                        978.8 ± 4%        966.6 ± 2%       ~ (p=0.582 n=6)
NullableUnionSliceDecode                     1.130k ± 2%       1.108k ± 2%       ~ (p=0.310 n=6)
SkipUnionRecordDecode                        1.635k ± 1%       1.636k ± 1%       ~ (p=0.853 n=6)
SkipRecursiveUnionDecode                     5.198k ± 0%       5.209k ± 0%       ~ (p=0.260 n=6)
RecursiveRecordDecode                        75.52k ± 1%       75.36k ± 1%       ~ (p=1.000 n=6)
RecursiveArrayDecode                         243.4k ± 1%       243.3k ± 1%       ~ (p=0.937 n=6)
ResolvedRecordDecode                         1.881k ± 1%       1.880k ± 2%       ~ (p=0.552 n=6)
RecursiveReadNext                            2.501M ± 4%       2.479M ± 5%       ~ (p=0.093 n=6)
LargeBlockDecode/long_array                  2.594M ± 0%       2.596M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.22M ± 0%       ~ (p=0.093 n=6)
LargeBlockDecode/generic_array               83.41M ± 0%       83.41M ± 0%       ~ (p=0.818 n=6)
LargeBlockDecode/map                         85.80M ± 0%       85.73M ± 0%       ~ (p=0.240 n=6)
UnionConverterEncoderBuild/2                 85.15k ± 1%       85.40k ± 1%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32                85.15k ± 3%       85.37k ± 3%       ~ (p=0.699 n=6)
UnionGenericDecode                           16.50k ± 1%       16.63k ± 1%       ~ (p=0.041 n=6)
UnionGenericEncode                           10.03k ± 2%       10.10k ± 3%       ~ (p=0.485 n=6)
UnionMapStructDecode                         13.34k ± 2%       13.36k ± 2%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered         3.825k ± 1%       3.863k ± 1%       ~ (p=0.180 n=6)
UnionResolvedStructDecode/unregistered       12.53k ± 1%       12.58k ± 2%       ~ (p=0.937 n=6)
CodecBuildDisableCaching                     50.18k ± 4%       51.01k ± 2%       ~ (p=0.394 n=6)
SchemaParse                                  537.9k ± 1%       537.3k ± 1%       ~ (p=0.394 n=6)
geomean                                      19.66k            19.65k       -0.04%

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
ArrayDecode_Int32_1B/n=1000                829.0 ±  0%       828.0 ±  1%       ~ (p=0.344 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                844.5 ±  1%       845.0 ±  1%       ~ (p=0.786 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              858.5 ±  1%       857.5 ±  1%       ~ (p=0.734 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                848.0 ±  1%       850.5 ±  1%       ~ (p=0.571 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                887.0 ±  1%       886.5 ±  2%       ~ (p=0.723 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              966.0 ±  3%       976.0 ±  1%       ~ (p=0.281 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 828.0 ±  0%       827.0 ±  0%       ~ (p=0.405 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 850.0 ±  0%       851.0 ±  0%       ~ (p=0.810 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    816.0 ±  0%       816.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.798Ki ±  0%       ~ (p=0.015 n=6)
ArrayDecode_String/n=1000                9.375Ki ±  0%     9.368Ki ±  0%       ~ (p=0.329 n=6)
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
EnumArrayTextMarshalerEncode/1000        4.334Ki ±  0%     4.333Ki ±  0%       ~ (p=0.576 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            18.00 ±  0%       18.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                644.0 ±  0%       645.0 ±  0%       ~ (p=0.242 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.880Ki ±  0%       ~ (p=0.084 n=6)
MapTextUnmarshalerDecode/1000            96.84Ki ±  0%     96.84Ki ±  0%       ~ (p=0.924 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.14Ki ±  0%     15.19Ki ±  0%       ~ (p=0.061 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.496Ki ±  0%     2.496Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    29.61Ki ±  1%     29.48Ki ±  1%       ~ (p=0.719 n=6)
SuperheroDecode                            49.00 ±  2%       49.50 ±  1%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    10.000 ± 10%       9.000 ± 11%       ~ (p=0.242 n=6)
SuperheroGenericDecode                   2.005Ki ±  0%     2.005Ki ±  0%       ~ (p=0.788 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=0.455 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.731Ki ±  0%     2.731Ki ±  0%       ~ (p=1.000 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.149 n=6)
MapDecode/n=200                          54.62Ki ±  0%     54.67Ki ±  0%       ~ (p=0.013 n=6)
MapGenericDecode/n=10                    7.756Ki ±  0%     7.758Ki ±  0%       ~ (p=0.171 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.12Ki ±  0%       ~ (p=0.301 n=6)
MapGenericDecode/n=200                   149.4Ki ±  0%     149.4Ki ±  0%       ~ (p=0.494 n=6)
DecodeSlabSize/128                       3.165Ki ±  0%     3.165Ki ±  0%       ~ (p=0.965 n=6)
DecodeSlabSize/512                       2.666Ki ±  0%     2.667Ki ±  0%       ~ (p=0.067 n=6)
DecodeSlabSize/1024                      2.599Ki ±  0%     2.599Ki ±  0%       ~ (p=0.883 n=6)
DecodeSlabSize/4096                      2.596Ki ±  0%     2.600Ki ±  0%       ~ (p=0.413 n=6)
EncodeWriteBufSize/128                     45.50 ±  8%       45.50 ±  5%       ~ (p=0.868 n=6)
EncodeWriteBufSize/512                     35.50 ±  7%       35.50 ±  4%       ~ (p=0.784 n=6)
EncodeWriteBufSize/1024                    34.00 ±  6%       33.50 ± 10%       ~ (p=0.472 n=6)
EncodeWriteBufSize/4096                    9.000 ±  0%       9.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                    4.112Ki ±  0%     4.113Ki ±  0%       ~ (p=0.600 n=6)
DecodeReadBufSize/512                    3.949Ki ±  0%     3.950Ki ±  0%       ~ (p=0.245 n=6)
DecodeReadBufSize/1024                   4.354Ki ±  0%     4.354Ki ±  0%       ~ (p=0.461 n=6)
DecodeReadBufSize/4096                   7.322Ki ±  0%     7.323Ki ±  0%       ~ (p=0.591 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.41Ki ±  0%     11.41Ki ±  0%       ~ (p=0.621 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.171 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.654 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2             8.041Ki ±  1%     8.062Ki ±  0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32            8.159Ki ±  0%     8.151Ki ±  0%       ~ (p=0.485 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.252Ki ±  0%       ~ (p=0.394 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ±  0%       914.0 ±  0%       ~ (p=0.242 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     898.0 ±  0%       898.0 ±  0%       ~ (p=0.864 n=6)
CodecBuildDisableCaching                 3.774Ki ±  0%     3.775Ki ±  0%       ~ (p=0.567 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.208 n=6)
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
LargeBlockDecode/record_array             52.50 ± 3%      51.50 ± 5%       ~ (p=0.654 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2              201.0 ± 0%      202.0 ± 0%       ~ (p=0.242 n=6)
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
DeflateEncode                         1.509M ± 1%       1.510M ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong        104.0k ± 1%       103.3k ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       66.70k ± 1%       66.97k ± 1%       ~ (p=0.589 n=6)
geomean                               218.8k            218.6k       -0.09%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     88.77Ki ± 15%   88.77Ki ± 22%       ~ (p=0.766 n=6)
ZstdEncodeDecodeLowEntropyLong    27.45Ki ±  7%   26.61Ki ±  9%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong   33.79Ki ±  2%   33.76Ki ±  1%       ~ (p=1.000 n=6)
geomean                           43.51Ki         43.04Ki        -1.07%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     3.000 ± 33%   3.000 ± 33%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.621         2.621        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       852.9k ± 0%       ~ (p=0.394 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.818 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.729 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.180 n=6)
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
EncodeSmall              1.029k ± 0%       1.029k ± 0%       ~ (p=1.000 n=6)
EncodeRecord             1.296k ± 1%       1.291k ± 1%       ~ (p=0.699 n=6)
AppendEncodeSmall         861.8 ± 0%        862.1 ± 0%       ~ (p=0.619 n=6)
AppendEncodeRecord       1.106k ± 0%       1.106k ± 0%       ~ (p=1.000 n=6)
geomean                  1.062k            1.061k       -0.07%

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
