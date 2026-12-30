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
ArrayEncode_Int32_1B/n=10                   1.672k ±  2%       1.683k ± 3%       ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=100                  3.285k ±  1%       3.274k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                 21.90k ±  0%       21.86k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10                   1.753k ±  2%       1.748k ± 2%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=100                  3.932k ±  1%       3.929k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%       28.34k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.053k ±  1%       2.048k ± 1%       ~ (p=0.288 n=6)
ArrayEncode_Int32_Wide/n=100                7.043k ±  0%       7.047k ± 1%       ~ (p=0.732 n=6)
ArrayEncode_Int32_Wide/n=1000               59.59k ±  1%       59.48k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=10                   1.696k ±  2%       1.685k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                  3.261k ±  0%       3.272k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%       21.89k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=10                   1.745k ±  1%       1.744k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=100                  3.925k ±  1%       3.926k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000                 28.37k ±  0%       28.34k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10                 2.500k ±  1%       2.496k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=100                11.27k ±  0%       11.27k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.4k ±  0%       101.0k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_1B/n=10                   3.143k ±  3%       3.210k ± 2%       ~ (p=0.093 n=6)
ArrayDecode_Int32_1B/n=100                  5.529k ±  1%       5.556k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=1000                 35.23k ±  0%       35.19k ± 0%       ~ (p=0.619 n=6)
ArrayDecode_Int32_2B/n=10                   3.210k ±  2%       3.204k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                  8.538k ±  1%       8.541k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=1000                 71.05k ±  0%       71.11k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=10                 3.467k ±  1%       3.481k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=100                12.11k ±  0%       12.09k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%       111.5k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10                   2.939k ±  1%       2.918k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=100                  5.517k ±  1%       5.528k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=1000                 34.65k ±  1%       34.63k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                   3.373k ±  2%       3.357k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=100                  8.685k ±  1%       8.722k ± 0%  +0.43% (p=0.009 n=6)
ArrayDecode_Int64_2B/n=1000                 73.49k ±  1%       73.39k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10                 4.321k ±  0%       4.302k ± 1%       ~ (p=0.026 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  1%       20.60k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%       196.4k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                    2.670k ±  3%       2.659k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=100                   4.456k ±  2%       4.439k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Float32/n=1000                  26.38k ±  1%       26.41k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                    2.766k ±  2%       2.771k ± 2%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=100                   4.813k ±  1%       4.806k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=1000                  29.10k ±  1%       29.07k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=10                       2.953k ±  2%       2.948k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                      6.812k ±  1%       6.827k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                     48.89k ±  1%       48.96k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_String/n=10                     4.716k ±  1%       4.660k ± 1%       ~ (p=0.015 n=6)
ArrayDecode_String/n=100                    20.11k ±  0%       20.10k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                   183.4k ±  1%       183.4k ± 1%       ~ (p=0.818 n=6)
UnionMapEncode/long                         3.084k ±  4%       3.174k ± 9%       ~ (p=0.240 n=6)
UnionMapEncode/string                       2.670k ±  6%       2.711k ± 2%       ~ (p=0.180 n=6)
TypeConvertersDecode/hit                     572.6 ±  1%        580.7 ± 2%       ~ (p=0.093 n=6)
TypeConvertersDecode/miss                    429.0 ± 15%        428.9 ± 0%       ~ (p=0.141 n=6)
GenericDecodeWithConverter                  5.113k ±  1%       5.111k ± 1%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/ptr            2.786k ±  1%       2.786k ± 1%       ~ (p=0.420 n=6)
NullableUnionConverterDecode/slice          2.721k ±  1%       2.712k ± 0%       ~ (p=0.394 n=6)
EmbeddedValDecode                           1.355k ±  3%       1.353k ± 1%       ~ (p=1.000 n=6)
EmbeddedPtrDecode                           1.364k ±  1%       1.362k ± 3%       ~ (p=0.818 n=6)
EmbeddedValEncode                           1.248k ±  8%       1.238k ± 8%       ~ (p=0.937 n=6)
EmbeddedPtrEncode                           1.251k ±  1%       1.260k ± 5%       ~ (p=0.660 n=6)
EnumArrayTextMarshalerEncode/10             5.122k ±  4%       5.129k ± 5%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%       36.94k ± 0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000           359.0k ±  0%       359.0k ± 0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                1.208k ±  6%       1.223k ± 2%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=2                1.250k ±  3%       1.311k ± 5%       ~ (p=0.065 n=6)
EnumEncode/symbols=100/index=0              1.166k ±  6%       1.221k ± 6%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=99             5.435k ±  2%       5.512k ± 2%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/10                 20.21k ±  7%       19.76k ± 2%  -2.18% (p=0.009 n=6)
MapTextUnmarshalerDecode/100                175.0k ±  5%       173.8k ± 2%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/1000               2.169M ±  4%       2.173M ± 4%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/10                   9.379k ±  2%       9.354k ± 2%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/100                  69.32k ±  0%       69.27k ± 1%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000                 758.5k ±  0%       758.3k ± 2%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                         12.22k ±  2%       12.05k ± 1%       ~ (p=0.041 n=6)
MapTimeKeyEncode/100                        95.02k ±  0%       95.03k ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                       947.5k ±  0%       945.4k ± 0%       ~ (p=0.180 n=6)
SuperheroDecode                             3.994k ±  2%       3.979k ± 1%       ~ (p=0.310 n=6)
SuperheroEncode                             3.275k ±  1%       3.267k ± 1%       ~ (p=0.937 n=6)
PartialSuperheroDecode                      1.722k ±  1%       1.727k ± 2%       ~ (p=0.457 n=6)
SuperheroGenericDecode                      41.30k ±  1%       41.37k ± 3%       ~ (p=0.699 n=6)
SuperheroReadNext                           15.64k ±  4%       15.78k ± 3%       ~ (p=0.937 n=6)
SuperheroGenericEncode                      30.77k ±  1%       30.38k ± 2%       ~ (p=0.026 n=6)
SuperheroWriteFlush                         2.843k ±  1%       2.854k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=10                              42.32k ±  1%       42.33k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=50                              181.8k ±  2%       182.9k ± 2%       ~ (p=0.485 n=6)
MapDecode/n=200                             815.8k ±  1%       815.9k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=10                       127.5k ±  1%       127.8k ± 2%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                       571.8k ±  1%       576.7k ± 2%       ~ (p=0.065 n=6)
MapGenericDecode/n=200                      2.372M ±  2%       2.370M ± 0%       ~ (p=0.699 n=6)
DecodeSlabSize/128                          70.36k ±  1%       70.55k ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/512                          65.96k ±  1%       65.95k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/1024                         65.40k ±  1%       65.39k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                         65.04k ±  0%       65.00k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                      49.97k ±  0%       50.03k ± 0%       ~ (p=0.331 n=6)
EncodeWriteBufSize/512                      49.58k ±  0%       49.58k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/1024                     49.58k ±  0%       49.57k ± 0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                     49.54k ±  0%       49.53k ± 0%       ~ (p=0.485 n=6)
DecodeReadBufSize/128                       78.14k ±  1%       78.07k ± 1%       ~ (p=0.485 n=6)
DecodeReadBufSize/512                       70.06k ±  1%       69.90k ± 0%       ~ (p=0.394 n=6)
DecodeReadBufSize/1024                      68.52k ±  0%       68.56k ± 1%       ~ (p=0.699 n=6)
DecodeReadBufSize/4096                      68.58k ±  1%       68.37k ± 0%       ~ (p=0.240 n=6)
NullableUnionPtrDecode                       968.5 ±  2%        968.2 ± 2%       ~ (p=0.130 n=6)
NullableUnionSliceDecode                    1.133k ±  2%       1.122k ± 1%       ~ (p=0.132 n=6)
SkipUnionRecordDecode                       1.642k ±  1%       1.619k ± 2%       ~ (p=0.485 n=6)
SkipRecursiveUnionDecode                    5.222k ±  0%       5.223k ± 0%       ~ (p=0.853 n=6)
RecursiveRecordDecode                       75.97k ±  2%       76.54k ± 3%       ~ (p=0.485 n=6)
RecursiveArrayDecode                        244.7k ±  1%       244.4k ± 0%       ~ (p=0.485 n=6)
ResolvedRecordDecode                        1.871k ±  1%       1.883k ± 1%       ~ (p=0.818 n=6)
RecursiveReadNext                           2.496M ± 13%       2.498M ± 5%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array                 2.601M ±  0%       2.598M ± 0%       ~ (p=0.394 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.310 n=6)
LargeBlockDecode/generic_array              83.32M ±  0%       83.36M ± 0%       ~ (p=0.394 n=6)
LargeBlockDecode/map                        85.60M ±  0%       85.70M ± 0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/2                85.94k ±  3%       85.33k ± 2%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/32               88.21k ±  1%       88.50k ± 2%       ~ (p=0.589 n=6)
UnionGenericDecode                          16.93k ±  1%       16.85k ± 2%       ~ (p=0.485 n=6)
UnionGenericEncode                          10.34k ±  2%       10.30k ± 1%       ~ (p=0.180 n=6)
UnionMapStructDecode                        13.63k ±  1%       13.62k ± 1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered        3.951k ±  2%       3.944k ± 1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered      12.78k ±  3%       12.69k ± 1%       ~ (p=0.589 n=6)
CodecBuildDisableCaching                    50.20k ±  3%       50.48k ± 2%       ~ (p=0.699 n=6)
SchemaParse                                 542.7k ±  2%       546.5k ± 2%       ~ (p=0.310 n=6)
geomean                                     19.83k             19.84k       +0.08%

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
ArrayDecode_Int32_1B/n=1000                846.0 ±  0%       847.0 ±  0%       ~ (p=0.361 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                877.0 ±  0%       877.0 ±  0%       ~ (p=0.727 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              901.0 ±  0%       902.5 ±  1%       ~ (p=0.141 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                884.5 ±  1%       884.0 ±  0%       ~ (p=0.729 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=1000                957.5 ± 38%       955.5 ±  2%       ~ (p=0.333 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.085Ki ± 11%     1.083Ki ±  9%       ~ (p=0.714 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 843.5 ±  0%       844.0 ±  0%       ~ (p=0.253 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 886.0 ±  1%       885.0 ±  0%       ~ (p=0.561 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=1000                9.819Ki ±  0%     9.835Ki ±  0%       ~ (p=0.162 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 416.0 ±  0%       416.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       74.00 ±  1%       ~ (p=0.545 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.393Ki ±  0%       ~ (p=0.545 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ± 21%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                649.0 ±  2%       649.5 ±  0%       ~ (p=0.472 n=6)
MapTextUnmarshalerDecode/100             4.889Ki ±  0%     4.882Ki ±  0%       ~ (p=0.905 n=6)
MapTextUnmarshalerDecode/1000            96.89Ki ±  0%     96.67Ki ±  0%       ~ (p=0.199 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  0%     16.36Ki ± 21%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  1%     2.531Ki ±  0%       ~ (p=0.775 n=6)
MapTimeKeyEncode/1000                    35.04Ki ±  2%     34.47Ki ±  3%       ~ (p=0.545 n=6)
SuperheroDecode                            53.00 ±  9%       53.00 ±  2%       ~ (p=0.273 n=6)
SuperheroEncode                            114.0 ±  1%       114.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ± 10%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.022Ki ±  0%     2.021Ki ±  0%       ~ (p=0.987 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.5 ±  0%       ~ (p=0.545 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.750Ki ±  0%     2.749Ki ±  0%       ~ (p=0.504 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.25Ki ±  0%       ~ (p=0.121 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.782Ki ±  0%     7.787Ki ±  0%       ~ (p=0.965 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=0.374 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.204Ki ±  0%     3.205Ki ±  0%       ~ (p=0.695 n=6)
DecodeSlabSize/512                       2.702Ki ±  0%     2.704Ki ±  0%       ~ (p=0.227 n=6)
DecodeSlabSize/1024                      2.636Ki ±  0%     2.638Ki ±  0%       ~ (p=0.188 n=6)
DecodeSlabSize/4096                      2.632Ki ±  1%     2.636Ki ±  1%       ~ (p=0.446 n=6)
EncodeWriteBufSize/128                     91.00 ±  2%       92.00 ± 11%       ~ (p=0.260 n=6)
EncodeWriteBufSize/512                     73.00 ±  3%       73.00 ±  1%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    69.00 ±  1%       70.00 ±  1%       ~ (p=0.318 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       18.00 ±  6%       ~ (p=0.545 n=6)
DecodeReadBufSize/128                    4.159Ki ±  0%     4.157Ki ±  0%       ~ (p=0.431 n=6)
DecodeReadBufSize/512                    3.985Ki ±  0%     3.984Ki ±  0%       ~ (p=0.805 n=6)
DecodeReadBufSize/1024                   4.390Ki ±  0%     4.389Ki ±  0%       ~ (p=0.825 n=6)
DecodeReadBufSize/4096                   7.358Ki ±  0%     7.359Ki ±  0%       ~ (p=0.786 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.823 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.076Ki ±  1%     8.051Ki ±  0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32            8.222Ki ±  1%     8.244Ki ±  0%       ~ (p=0.240 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.254Ki ±  0%       ~ (p=0.697 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.545 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       901.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.784Ki ±  0%     3.786Ki ±  0%       ~ (p=0.067 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.790 n=6)
geomean                                                ²                  +0.02%               ²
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
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ± 0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             53.00 ± 4%      52.50 ± 3%       ~ (p=0.675 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.512M ± 2%       1.510M ± 2%       ~ (p=0.699 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 1%       104.8k ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       68.18k ± 3%       68.30k ± 4%       ~ (p=0.937 n=6)
geomean                               220.4k            221.1k       +0.29%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     168.2Ki ± 63%   168.2Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    36.87Ki ±  3%   36.36Ki ± 3%       ~ (p=0.998 n=6)
ZstdEncodeDecodeHighEntropyLong   36.62Ki ±  1%   36.65Ki ± 1%       ~ (p=0.937 n=6)
geomean                           61.02Ki         60.75Ki       -0.44%

                                │  base.txt   │              head.txt              │
                                │  allocs/op  │ allocs/op   vs base                │
DeflateEncode                     5.000 ± 60%   5.000 ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           3.107         3.107       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.2k ± 0%       853.2k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.818 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.121 n=6)
Sum/BigEndian          53.37k ± 0%       53.36k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.37k ± 0%       53.37k ± 0%       ~ (p=0.968 n=6)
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
EncodeSmall              1.034k ± 0%       1.032k ± 0%       ~ (p=0.818 n=6)
EncodeRecord             1.289k ± 6%       1.298k ± 2%       ~ (p=0.065 n=6)
AppendEncodeSmall         865.1 ± 0%        865.0 ± 2%       ~ (p=0.738 n=6)
AppendEncodeRecord       1.106k ± 0%       1.106k ± 0%       ~ (p=1.000 n=6)
geomean                  1.063k            1.064k       +0.11%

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
