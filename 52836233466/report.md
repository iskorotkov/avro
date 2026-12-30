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
ArrayEncode_Int32_1B/n=10                   1.671k ±  2%       1.668k ± 3%       ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=100                  3.274k ±  0%       3.277k ± 0%       ~ (p=0.167 n=6)
ArrayEncode_Int32_1B/n=1000                 21.90k ±  0%       21.89k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                   1.753k ±  2%       1.751k ± 2%       ~ (p=0.509 n=6)
ArrayEncode_Int32_2B/n=100                  3.934k ±  0%       3.926k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=1000                 28.39k ±  0%       28.39k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=10                 2.054k ±  1%       2.051k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100                7.036k ±  0%       7.049k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=1000               59.44k ±  1%       59.45k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=10                   1.706k ±  3%       1.707k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                  3.276k ±  2%       3.273k ± 0%       ~ (p=0.667 n=6)
ArrayEncode_Int64_1B/n=1000                 21.91k ±  1%       21.92k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=10                   1.744k ±  2%       1.748k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=100                  3.922k ±  0%       3.925k ± 1%       ~ (p=0.974 n=6)
ArrayEncode_Int64_2B/n=1000                 28.32k ±  1%       28.37k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10                 2.506k ±  1%       2.496k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=100                11.26k ±  1%       11.24k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%       101.1k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=10                   3.139k ±  3%       3.169k ± 4%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                  5.536k ±  2%       5.521k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=1000                 35.18k ±  0%       35.15k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=10                   3.199k ±  2%       3.169k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                  8.550k ±  1%       8.546k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=1000                 71.05k ±  1%       71.04k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                 3.479k ±  1%       3.487k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=100                12.14k ±  0%       12.12k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  0%       111.6k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Int64_1B/n=10                   2.939k ±  1%       2.938k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                  5.512k ±  1%       5.513k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000                 34.69k ±  0%       34.64k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                   3.358k ±  1%       3.367k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=100                  8.711k ±  0%       8.727k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=1000                 73.41k ±  0%       73.40k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                 4.300k ±  2%       4.299k ± 1%       ~ (p=0.455 n=6)
ArrayDecode_Int64_Wide/n=100                20.61k ±  0%       20.65k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%       196.4k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                    2.655k ±  1%       2.658k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100                   4.488k ±  1%       4.482k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000                  26.37k ±  1%       26.43k ± 0%       ~ (p=0.026 n=6)
ArrayDecode_Float64/n=10                    2.782k ±  2%       2.767k ± 2%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100                   4.824k ±  1%       4.819k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                  29.02k ±  0%       29.04k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=10                       2.951k ±  1%       2.943k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                      6.826k ±  0%       6.820k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                     48.90k ±  1%       48.90k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=10                     4.619k ±  1%       4.653k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_String/n=100                    20.16k ±  1%       20.14k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                   182.4k ±  1%       183.7k ± 1%       ~ (p=0.485 n=6)
UnionMapEncode/long                         3.121k ±  2%       3.146k ± 4%       ~ (p=0.818 n=6)
UnionMapEncode/string                       2.759k ±  3%       2.781k ± 4%       ~ (p=1.000 n=6)
TypeConvertersDecode/hit                     580.6 ±  2%        579.0 ± 4%       ~ (p=0.900 n=6)
TypeConvertersDecode/miss                    429.1 ± 15%        428.9 ± 0%       ~ (p=0.119 n=6)
GenericDecodeWithConverter                  5.145k ±  1%       5.105k ± 1%       ~ (p=0.093 n=6)
NullableUnionConverterDecode/ptr            2.784k ±  2%       2.784k ± 3%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice          2.711k ±  1%       2.712k ± 3%       ~ (p=0.699 n=6)
EmbeddedValDecode                           1.341k ±  2%       1.341k ± 2%       ~ (p=0.485 n=6)
EmbeddedPtrDecode                           1.351k ±  2%       1.362k ± 1%       ~ (p=0.909 n=6)
EmbeddedValEncode                           1.259k ±  4%       1.258k ± 2%       ~ (p=0.621 n=6)
EmbeddedPtrEncode                           1.261k ±  2%       1.261k ± 2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10             5.129k ±  2%       5.186k ± 2%       ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/100            36.98k ±  0%       36.96k ± 1%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/1000           359.0k ±  0%       358.7k ± 0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                1.194k ± 10%       1.197k ± 4%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2                1.265k ± 10%       1.263k ± 5%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0              1.167k ±  6%       1.144k ± 2%       ~ (p=0.030 n=6)
EnumEncode/symbols=100/index=99             5.428k ±  1%       5.416k ± 0%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/10                 20.33k ±  3%       20.05k ± 2%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100                174.5k ±  2%       174.7k ± 4%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000               2.164M ±  3%       2.166M ± 3%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                   9.355k ±  1%       9.370k ± 1%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/100                  69.03k ±  0%       69.19k ± 0%       ~ (p=0.026 n=6)
MapTextMarshalerEncode/1000                 758.6k ±  0%       756.6k ± 0%       ~ (p=0.240 n=6)
MapTimeKeyEncode/10                         12.15k ±  1%       12.10k ± 4%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                        94.85k ±  0%       95.03k ± 0%       ~ (p=0.485 n=6)
MapTimeKeyEncode/1000                       948.6k ±  0%       946.4k ± 1%       ~ (p=0.180 n=6)
SuperheroDecode                             3.964k ±  1%       3.972k ± 1%       ~ (p=0.394 n=6)
SuperheroEncode                             3.267k ±  1%       3.281k ± 1%       ~ (p=0.485 n=6)
PartialSuperheroDecode                      1.711k ±  1%       1.723k ± 1%       ~ (p=0.394 n=6)
SuperheroGenericDecode                      41.48k ±  1%       41.20k ± 2%       ~ (p=0.937 n=6)
SuperheroReadNext                           15.76k ±  4%       15.77k ± 3%       ~ (p=1.000 n=6)
SuperheroGenericEncode                      30.60k ±  2%       30.58k ± 3%       ~ (p=0.699 n=6)
SuperheroWriteFlush                         2.846k ±  1%       2.852k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=10                              42.16k ±  1%       42.30k ± 1%       ~ (p=0.093 n=6)
MapDecode/n=50                              182.2k ±  1%       182.0k ± 1%       ~ (p=0.485 n=6)
MapDecode/n=200                             812.6k ±  1%       814.9k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=10                       126.7k ±  1%       126.3k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=50                       571.7k ±  1%       568.4k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=200                      2.357M ±  1%       2.355M ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/128                          70.51k ±  1%       70.54k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/512                          65.95k ±  0%       65.95k ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                         65.27k ±  1%       65.39k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/4096                         64.91k ±  0%       64.91k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/128                      49.98k ±  0%       49.99k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/512                      49.58k ±  0%       49.59k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                     49.59k ±  0%       49.55k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                     49.57k ±  0%       49.54k ± 0%       ~ (p=0.394 n=6)
DecodeReadBufSize/128                       78.31k ±  1%       77.85k ± 1%       ~ (p=0.394 n=6)
DecodeReadBufSize/512                       70.08k ±  1%       69.80k ± 1%       ~ (p=0.093 n=6)
DecodeReadBufSize/1024                      68.33k ±  1%       68.70k ± 1%       ~ (p=0.485 n=6)
DecodeReadBufSize/4096                      68.14k ±  0%       68.44k ± 0%       ~ (p=0.041 n=6)
NullableUnionPtrDecode                       992.3 ±  2%        992.3 ± 2%       ~ (p=0.613 n=6)
NullableUnionSliceDecode                    1.132k ±  2%       1.111k ± 4%       ~ (p=0.818 n=6)
SkipUnionRecordDecode                       1.642k ±  1%       1.642k ± 2%       ~ (p=0.818 n=6)
SkipRecursiveUnionDecode                    5.213k ±  0%       5.222k ± 0%       ~ (p=0.416 n=6)
RecursiveRecordDecode                       75.80k ±  2%       75.35k ± 1%       ~ (p=0.240 n=6)
RecursiveArrayDecode                        243.2k ±  1%       243.5k ± 1%       ~ (p=0.818 n=6)
ResolvedRecordDecode                        1.881k ±  1%       1.883k ± 1%       ~ (p=0.485 n=6)
RecursiveReadNext                           2.507M ±  9%       2.565M ± 5%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array                 2.595M ±  0%       2.601M ± 0%       ~ (p=0.015 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.240 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%       83.30M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                        85.70M ±  0%       85.78M ± 0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/2                85.56k ±  1%       85.77k ± 1%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32               88.73k ±  1%       88.64k ± 2%       ~ (p=0.699 n=6)
UnionGenericDecode                          16.93k ±  1%       16.80k ± 1%       ~ (p=0.310 n=6)
UnionGenericEncode                          10.24k ±  3%       10.37k ± 2%       ~ (p=0.699 n=6)
UnionMapStructDecode                        13.56k ±  1%       13.45k ± 2%       ~ (p=0.240 n=6)
UnionResolvedStructDecode/registered        3.945k ±  1%       3.953k ± 1%       ~ (p=0.370 n=6)
UnionResolvedStructDecode/unregistered      12.71k ±  1%       12.74k ± 2%       ~ (p=0.937 n=6)
CodecBuildDisableCaching                    50.85k ±  4%       50.54k ± 3%       ~ (p=0.240 n=6)
SchemaParse                                 537.0k ±  2%       544.2k ± 1%       ~ (p=0.132 n=6)
geomean                                     19.83k             19.83k       +0.01%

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
ArrayDecode_Int32_1B/n=1000                846.0 ±  0%       846.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                877.5 ±  0%       878.0 ±  0%       ~ (p=0.623 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              901.0 ±  1%       901.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                883.0 ±  1%       883.0 ±  0%       ~ (p=0.758 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                953.5 ±  0%       953.0 ±  1%       ~ (p=0.714 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.082Ki ±  1%     1.085Ki ±  0%       ~ (p=0.567 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 842.5 ±  1%       843.0 ±  0%       ~ (p=0.494 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 885.5 ±  0%       885.5 ±  0%       ~ (p=0.998 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.803Ki ±  0%     9.811Ki ±  0%       ~ (p=0.238 n=6)
UnionMapEncode/long                        3.000 ± 33%       3.000 ±  0%       ~ (p=0.455 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  4%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ±  0%       ~ (p=0.455 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            74.00 ±  1%       74.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.393Ki ±  0%     4.390Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                648.5 ±  0%       648.0 ±  0%       ~ (p=0.602 n=6)
MapTextUnmarshalerDecode/100             4.875Ki ±  0%     4.891Ki ±  1%       ~ (p=0.052 n=6)
MapTextUnmarshalerDecode/1000            96.76Ki ±  0%     96.70Ki ±  0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.17Ki ±  1%     15.97Ki ±  2%       ~ (p=0.545 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.528Ki ±  1%       ~ (p=0.063 n=6)
MapTimeKeyEncode/1000                    35.04Ki ±  2%     34.47Ki ±  0%       ~ (p=0.182 n=6)
SuperheroDecode                            53.50 ±  3%       53.00 ±  0%       ~ (p=0.182 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 10%       10.50 ±  5%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=0.799 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.697 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  2%       ~ (p=0.455 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.750Ki ±  0%     2.748Ki ±  0%       ~ (p=0.589 n=6)
MapDecode/n=50                           11.23Ki ±  0%     11.25Ki ±  0%       ~ (p=0.807 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.788Ki ±  0%     7.786Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.12Ki ±  0%       ~ (p=0.719 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.207Ki ±  0%     3.206Ki ±  0%       ~ (p=0.909 n=6)
DecodeSlabSize/512                       2.701Ki ±  0%     2.701Ki ±  0%       ~ (p=0.649 n=6)
DecodeSlabSize/1024                      2.635Ki ±  0%     2.634Ki ±  0%       ~ (p=0.167 n=6)
DecodeSlabSize/4096                      2.636Ki ±  0%     2.636Ki ±  0%       ~ (p=0.994 n=6)
EncodeWriteBufSize/128                     92.00 ± 15%       90.50 ±  6%       ~ (p=0.262 n=6)
EncodeWriteBufSize/512                     72.50 ±  2%       71.00 ±  3%       ~ (p=0.286 n=6)
EncodeWriteBufSize/1024                    69.00 ± 16%       68.50 ±  2%       ~ (p=0.545 n=6)
EncodeWriteBufSize/4096                    18.00 ±  0%       18.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                    4.158Ki ±  0%     4.157Ki ±  0%       ~ (p=0.550 n=6)
DecodeReadBufSize/512                    3.984Ki ±  0%     3.985Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.388Ki ±  0%     4.389Ki ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/4096                   7.358Ki ±  0%     7.358Ki ±  0%       ~ (p=0.998 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.335 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.615 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.374 n=6)
UnionConverterEncoderBuild/2             8.034Ki ±  1%     8.051Ki ±  0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32            8.230Ki ±  1%     8.235Ki ±  0%       ~ (p=0.937 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.254Ki ±  0%       ~ (p=0.524 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.636 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     901.0 ±  0%       900.5 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.784Ki ±  0%       ~ (p=0.654 n=6)
SchemaParse                              39.94Ki ±  0%     39.93Ki ±  0%       ~ (p=0.944 n=6)
geomean                                                ²                  -0.03%               ²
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
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ± 0%       ~ (p=1.000 n=6)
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
MapDecode/n=10                            57.00 ± 0%      57.00 ± 2%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             52.50 ± 3%      52.50 ± 5%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.374 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.5 ± 0%      203.0 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.506M ± 1%       1.509M ± 0%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        104.0k ± 2%       104.5k ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       67.97k ± 3%       66.30k ± 2%       ~ (p=0.093 n=6)
geomean                               220.0k            218.7k       -0.60%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    36.66Ki ± 2%   36.76Ki ± 2%       ~ (p=0.656 n=6)
ZstdEncodeDecodeHighEntropyLong   36.68Ki ± 1%   36.78Ki ± 2%       ~ (p=0.777 n=6)
geomean                           60.93Ki        61.05Ki       +0.18%
¹ all samples are equal

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
DeflateEncode                     5.000 ± 0%   5.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           3.107        3.107       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.589 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.818 n=6)
Sum/BigEndian          53.36k ± 0%       53.34k ± 0%       ~ (p=0.677 n=6)
Sum/LittleEndian       53.36k ± 0%       53.34k ± 0%       ~ (p=0.485 n=6)
geomean                70.46k            70.45k       -0.01%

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
