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
ArrayEncode_Int32_1B/n=10                    1.679k ± 1%       1.692k ± 2%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=100                   3.274k ± 0%       3.269k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%       21.90k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10                    1.753k ± 1%       1.728k ± 2%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=100                   3.929k ± 0%       3.926k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000                  28.39k ± 0%       28.40k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                  2.053k ± 0%       2.052k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=100                 7.054k ± 0%       7.049k ± 0%       ~ (p=0.623 n=6)
ArrayEncode_Int32_Wide/n=1000                59.45k ± 0%       59.47k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=10                    1.697k ± 2%       1.705k ± 3%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=100                   3.264k ± 1%       3.267k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%       21.88k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_2B/n=10                    1.732k ± 1%       1.730k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=100                   3.918k ± 0%       3.915k ± 0%       ~ (p=0.667 n=6)
ArrayEncode_Int64_2B/n=1000                  28.39k ± 0%       28.35k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.496k ± 0%       2.495k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=100                 11.26k ± 0%       11.25k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=1000                101.3k ± 0%       101.4k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                    3.111k ± 4%       3.145k ± 4%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                   5.531k ± 1%       5.526k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                  35.22k ± 0%       35.19k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10                    3.200k ± 1%       3.200k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                   8.529k ± 0%       8.561k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Int32_2B/n=1000                  71.08k ± 0%       71.06k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=10                  3.463k ± 1%       3.464k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 0%       12.09k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=1000                111.6k ± 1%       111.5k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Int64_1B/n=10                    2.936k ± 1%       2.919k ± 0%       ~ (p=0.071 n=6)
ArrayDecode_Int64_1B/n=100                   5.528k ± 1%       5.541k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000                  34.63k ± 1%       34.64k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                    3.356k ± 1%       3.358k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                   8.711k ± 0%       8.686k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=1000                  73.39k ± 0%       73.38k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10                  4.322k ± 1%       4.298k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_Int64_Wide/n=100                 20.58k ± 0%       20.64k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Int64_Wide/n=1000                196.5k ± 0%       196.4k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_Float32/n=10                     2.657k ± 1%       2.647k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100                    4.448k ± 1%       4.468k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=1000                   26.41k ± 1%       26.34k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=10                     2.780k ± 2%       2.759k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=100                    4.798k ± 1%       4.807k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000                   29.02k ± 1%       29.08k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                        2.945k ± 1%       2.950k ± 1%       ~ (p=0.255 n=6)
ArrayDecode_Bool/n=100                       6.829k ± 1%       6.817k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                      48.96k ± 1%       48.87k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_String/n=10                      4.683k ± 2%       4.642k ± 2%       ~ (p=0.394 n=6)
ArrayDecode_String/n=100                     20.18k ± 1%       20.11k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                    183.0k ± 1%       183.2k ± 1%       ~ (p=0.699 n=6)
UnionMapEncode/long                          3.075k ± 7%       3.102k ± 7%       ~ (p=0.485 n=6)
UnionMapEncode/string                        2.744k ± 4%       2.754k ± 3%       ~ (p=0.818 n=6)
TypeConvertersDecode/hit                      575.4 ± 1%        572.0 ± 2%       ~ (p=0.169 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%        428.5 ± 0%       ~ (p=0.242 n=6)
GenericDecodeWithConverter                   5.103k ± 1%       5.087k ± 3%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr             2.790k ± 3%       2.775k ± 3%       ~ (p=0.240 n=6)
NullableUnionConverterDecode/slice           2.710k ± 1%       2.710k ± 2%       ~ (p=0.937 n=6)
EmbeddedValDecode                            1.353k ± 1%       1.340k ± 0%       ~ (p=0.065 n=6)
EmbeddedPtrDecode                            1.351k ± 2%       1.372k ± 2%       ~ (p=0.563 n=6)
EmbeddedValEncode                            1.253k ± 1%       1.247k ± 2%       ~ (p=0.699 n=6)
EmbeddedPtrEncode                            1.240k ± 2%       1.260k ± 2%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/10              5.121k ± 1%       5.103k ± 1%       ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/100             36.97k ± 0%       36.90k ± 0%       ~ (p=0.026 n=6)
EnumArrayTextMarshalerEncode/1000            358.6k ± 0%       358.7k ± 0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0                 1.206k ± 4%       1.195k ± 3%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=2                 1.258k ± 5%       1.232k ± 5%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=0               1.160k ± 6%       1.152k ± 7%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99              5.432k ± 0%       5.410k ± 2%       ~ (p=0.558 n=6)
MapTextUnmarshalerDecode/10                  20.57k ± 4%       19.92k ± 4%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100                 175.7k ± 2%       174.2k ± 1%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/1000                2.185M ± 1%       2.180M ± 3%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                    9.366k ± 1%       9.358k ± 1%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/100                   69.25k ± 0%       69.08k ± 1%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                  758.9k ± 0%       758.1k ± 1%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                          12.09k ± 1%       12.10k ± 4%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                         94.95k ± 1%       94.90k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                        946.8k ± 1%       950.5k ± 0%       ~ (p=0.394 n=6)
SuperheroDecode                              3.968k ± 0%       3.990k ± 1%       ~ (p=0.093 n=6)
SuperheroEncode                              3.266k ± 1%       3.265k ± 2%       ~ (p=1.000 n=6)
PartialSuperheroDecode                       1.699k ± 2%       1.722k ± 1%       ~ (p=0.329 n=6)
SuperheroGenericDecode                       41.52k ± 1%       41.60k ± 2%       ~ (p=0.818 n=6)
SuperheroReadNext                            15.69k ± 3%       15.58k ± 3%       ~ (p=0.589 n=6)
SuperheroGenericEncode                       30.52k ± 1%       30.73k ± 1%       ~ (p=0.180 n=6)
SuperheroWriteFlush                          2.848k ± 1%       2.858k ± 1%       ~ (p=0.310 n=6)
MapDecode/n=10                               42.12k ± 1%       42.44k ± 1%       ~ (p=0.240 n=6)
MapDecode/n=50                               181.6k ± 2%       181.4k ± 1%       ~ (p=0.937 n=6)
MapDecode/n=200                              812.0k ± 1%       817.1k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=10                        126.7k ± 2%       127.8k ± 1%       ~ (p=0.180 n=6)
MapGenericDecode/n=50                        573.4k ± 1%       573.5k ± 1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                       2.357M ± 1%       2.350M ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/128                           70.72k ± 1%       70.53k ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/512                           65.96k ± 1%       66.02k ± 1%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                          65.27k ± 1%       65.32k ± 0%       ~ (p=0.699 n=6)
DecodeSlabSize/4096                          64.94k ± 0%       65.10k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/128                       49.96k ± 0%       49.96k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/512                       49.58k ± 0%       49.60k ± 0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/1024                      49.56k ± 0%       49.58k ± 0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/4096                      49.55k ± 0%       49.53k ± 0%       ~ (p=0.394 n=6)
DecodeReadBufSize/128                        78.00k ± 1%       78.32k ± 1%       ~ (p=0.240 n=6)
DecodeReadBufSize/512                        70.03k ± 1%       69.62k ± 1%       ~ (p=0.132 n=6)
DecodeReadBufSize/1024                       68.52k ± 0%       68.52k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/4096                       68.18k ± 0%       68.42k ± 1%       ~ (p=0.093 n=6)
NullableUnionPtrDecode                        991.8 ± 2%        968.5 ± 3%       ~ (p=0.660 n=6)
NullableUnionSliceDecode                     1.129k ± 2%       1.110k ± 2%       ~ (p=0.258 n=6)
SkipUnionRecordDecode                        1.629k ± 3%       1.619k ± 1%       ~ (p=0.786 n=6)
SkipRecursiveUnionDecode                     5.219k ± 1%       5.223k ± 0%       ~ (p=0.900 n=6)
RecursiveRecordDecode                        76.12k ± 3%       75.12k ± 3%       ~ (p=0.394 n=6)
RecursiveArrayDecode                         244.1k ± 1%       244.0k ± 2%       ~ (p=0.589 n=6)
ResolvedRecordDecode                         1.884k ± 1%       1.871k ± 1%       ~ (p=0.123 n=6)
RecursiveReadNext                            2.516M ± 5%       2.461M ± 2%       ~ (p=0.180 n=6)
LargeBlockDecode/long_array                  2.603M ± 0%       2.598M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%       ~ (p=0.180 n=6)
LargeBlockDecode/generic_array               83.32M ± 0%       83.32M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                         85.71M ± 0%       85.72M ± 0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2                 85.04k ± 1%       85.64k ± 2%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32                88.85k ± 1%       88.78k ± 2%       ~ (p=1.000 n=6)
UnionGenericDecode                           16.83k ± 2%       16.94k ± 1%       ~ (p=0.240 n=6)
UnionGenericEncode                           10.36k ± 1%       10.38k ± 2%       ~ (p=0.699 n=6)
UnionMapStructDecode                         13.62k ± 1%       13.60k ± 2%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered         3.955k ± 3%       3.952k ± 1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered       12.76k ± 1%       12.76k ± 2%       ~ (p=0.818 n=6)
CodecBuildDisableCaching                     51.07k ± 3%       50.83k ± 3%       ~ (p=0.937 n=6)
SchemaParse                                  542.7k ± 1%       541.9k ± 2%       ~ (p=0.818 n=6)
geomean                                      19.82k            19.80k       -0.11%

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
ArrayDecode_Int32_1B/n=1000                846.5 ±  0%       847.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                879.0 ±  0%       878.5 ±  0%       ~ (p=0.351 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              901.5 ±  0%       901.0 ±  0%       ~ (p=0.870 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                884.5 ±  0%       884.5 ±  1%       ~ (p=0.981 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                955.0 ±  1%       953.5 ±  0%       ~ (p=0.905 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.085Ki ±  1%     1.085Ki ±  1%       ~ (p=0.866 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 844.5 ±  0%       844.0 ±  0%       ~ (p=0.576 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 887.0 ±  1%       886.5 ±  1%       ~ (p=0.450 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.835Ki ±  0%     9.827Ki ±  0%       ~ (p=0.935 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.5 ±  0%       415.5 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.500 ±  8%       6.000 ±  0%       ~ (p=0.182 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       73.50 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.393Ki ±  0%     4.393Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.0 ±  0%       649.5 ±  0%       ~ (p=0.232 n=6)
MapTextUnmarshalerDecode/100             4.882Ki ±  1%     4.880Ki ±  0%       ~ (p=0.619 n=6)
MapTextUnmarshalerDecode/1000            96.84Ki ±  0%     97.00Ki ±  0%       ~ (p=0.675 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  0%     16.36Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.531Ki ±  0%       ~ (p=0.831 n=6)
MapTimeKeyEncode/1000                    35.61Ki ±  3%     35.61Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.50 ±  3%       ~ (p=0.424 n=6)
SuperheroEncode                            114.0 ±  1%       114.0 ±  0%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.50 ±  5%       10.50 ±  5%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.024Ki ±  0%     2.023Ki ±  0%       ~ (p=0.732 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=0.913 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.5 ±  0%       ~ (p=0.545 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.749Ki ±  0%     2.751Ki ±  0%       ~ (p=0.115 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.630 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                    7.786Ki ±  0%     7.787Ki ±  0%       ~ (p=0.444 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=0.688 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.3Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.208Ki ±  0%     3.206Ki ±  0%       ~ (p=0.284 n=6)
DecodeSlabSize/512                       2.703Ki ±  0%     2.701Ki ±  0%       ~ (p=0.214 n=6)
DecodeSlabSize/1024                      2.637Ki ±  0%     2.636Ki ±  0%       ~ (p=0.418 n=6)
DecodeSlabSize/4096                      2.628Ki ±  0%     2.636Ki ±  1%       ~ (p=0.697 n=6)
EncodeWriteBufSize/128                     90.50 ±  4%       89.00 ±  2%       ~ (p=0.147 n=6)
EncodeWriteBufSize/512                     73.00 ±  3%       72.00 ±  1%       ~ (p=0.470 n=6)
EncodeWriteBufSize/1024                    69.00 ±  1%       68.00 ±  4%       ~ (p=0.242 n=6)
EncodeWriteBufSize/4096                    18.00 ±  0%       18.00 ±  6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.159Ki ±  0%     4.159Ki ±  0%       ~ (p=0.810 n=6)
DecodeReadBufSize/512                    3.986Ki ±  0%     3.986Ki ±  0%       ~ (p=0.801 n=6)
DecodeReadBufSize/1024                   4.389Ki ±  0%     4.391Ki ±  0%       ~ (p=0.229 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.359Ki ±  0%       ~ (p=0.712 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       3.000 ±  0%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.844 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.708 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.303 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.515 n=6)
UnionConverterEncoderBuild/2             8.048Ki ±  0%     8.048Ki ±  1%       ~ (p=0.922 n=6)
UnionConverterEncoderBuild/32            8.231Ki ±  1%     8.236Ki ±  0%       ~ (p=0.558 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.255Ki ±  0%       ~ (p=0.892 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       114.0 ±  4%       114.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       902.0 ±  0%       ~ (p=0.535 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.784Ki ±  1%       ~ (p=0.470 n=6)
SchemaParse                              39.94Ki ±  0%     39.92Ki ±  0%       ~ (p=0.145 n=6)
geomean                                                ²                  -0.09%               ²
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
MapDecode/n=10                            57.00 ± 0%      57.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             52.50 ± 5%      52.00 ± 2%       ~ (p=0.303 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.716 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      203.0 ± 0%       ~ (p=0.242 n=6)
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
DeflateEncode                         1.506M ± 1%       1.509M ± 0%       ~ (p=0.240 n=6)
ZstdEncodeDecodeLowEntropyLong        104.4k ± 3%       104.0k ± 1%       ~ (p=0.180 n=6)
ZstdEncodeDecodeHighEntropyLong       68.10k ± 1%       67.91k ± 5%       ~ (p=0.589 n=6)
geomean                               220.4k            220.1k       -0.14%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     168.2Ki ± 16%   168.2Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    36.89Ki ±  5%   36.66Ki ± 2%       ~ (p=0.725 n=6)
ZstdEncodeDecodeHighEntropyLong   36.59Ki ±  1%   36.67Ki ± 2%       ~ (p=0.732 n=6)
geomean                           61.01Ki         60.93Ki       -0.13%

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
Crc64/64KB             853.3k ± 0%       853.2k ± 0%       ~ (p=0.394 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.331 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.589 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.818 n=6)
Sum/LittleEndian       53.36k ± 0%       53.37k ± 0%       ~ (p=0.485 n=6)
geomean                70.46k            70.46k       +0.00%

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
EncodeSmall              1.034k ± 0%       1.033k ± 1%       ~ (p=0.675 n=6)
EncodeRecord             1.302k ± 3%       1.321k ± 4%       ~ (p=0.818 n=6)
AppendEncodeSmall         865.5 ± 0%        865.0 ± 6%       ~ (p=0.290 n=6)
AppendEncodeRecord       1.106k ± 0%       1.106k ± 4%       ~ (p=1.000 n=6)
geomean                  1.066k            1.069k       +0.31%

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
