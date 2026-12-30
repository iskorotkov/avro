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
ArrayEncode_Int32_1B/n=10                   1.660k ±  3%       1.660k ± 0%       ~ (p=0.372 n=6)
ArrayEncode_Int32_1B/n=100                  3.273k ±  1%       3.272k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_1B/n=1000                 21.88k ±  0%       21.87k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=10                   1.741k ±  1%       1.736k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                  3.920k ±  0%       3.927k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000                 28.37k ±  0%       28.34k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=10                 2.060k ±  1%       2.057k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100                7.044k ±  0%       7.041k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=1000               59.42k ±  0%       59.44k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=10                   1.693k ±  2%       1.676k ± 2%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=100                  3.267k ±  1%       3.265k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                 21.91k ±  0%       21.89k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=10                   1.742k ±  1%       1.728k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=100                  3.923k ±  0%       3.922k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.37k ±  0%       28.34k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=10                 2.496k ±  1%       2.490k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%       11.26k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%       101.2k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                   3.101k ±  2%       3.083k ± 2%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=100                  5.518k ±  1%       5.514k ± 2%       ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=1000                 35.17k ±  0%       35.19k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=10                   3.166k ±  1%       3.171k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100                  8.533k ±  0%       8.544k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=1000                 71.02k ±  1%       71.06k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                 3.448k ±  1%       3.455k ± 2%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=100                12.11k ±  0%       12.13k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=1000               111.2k ±  0%       111.5k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=10                   2.912k ±  1%       2.928k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=100                  5.528k ±  0%       5.523k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=1000                 34.57k ±  1%       34.63k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                   3.328k ±  1%       3.343k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=100                  8.718k ±  0%       8.702k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=1000                 73.22k ±  0%       73.38k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                 4.296k ±  1%       4.305k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Int64_Wide/n=100                20.59k ±  0%       20.62k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=1000               196.1k ±  0%       196.4k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=10                    2.644k ±  1%       2.640k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                   4.475k ±  1%       4.468k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000                  26.31k ±  1%       26.39k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                    2.746k ±  0%       2.748k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                   4.804k ±  0%       4.816k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_Float64/n=1000                  29.02k ±  0%       28.98k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                       2.931k ±  1%       2.908k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Bool/n=100                      6.830k ±  1%       6.823k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                     48.96k ±  1%       49.00k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                     4.612k ±  1%       4.645k ± 2%       ~ (p=0.331 n=6)
ArrayDecode_String/n=100                    20.12k ±  1%       20.20k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_String/n=1000                   183.1k ±  1%       182.9k ± 0%       ~ (p=0.394 n=6)
UnionMapEncode/long                         3.003k ±  5%       3.050k ± 6%       ~ (p=0.699 n=6)
UnionMapEncode/string                       2.653k ±  4%       2.680k ± 3%       ~ (p=1.000 n=6)
TypeConvertersDecode/hit                     573.2 ±  3%        573.1 ± 1%       ~ (p=0.974 n=6)
TypeConvertersDecode/miss                    428.9 ±  0%        428.9 ± 0%       ~ (p=0.201 n=6)
GenericDecodeWithConverter                  5.078k ±  1%       5.105k ± 1%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/ptr            2.778k ±  0%       2.770k ± 1%       ~ (p=0.288 n=6)
NullableUnionConverterDecode/slice          2.702k ±  0%       2.704k ± 0%       ~ (p=0.818 n=6)
EmbeddedValDecode                           1.337k ±  2%       1.338k ± 2%       ~ (p=0.699 n=6)
EmbeddedPtrDecode                           1.360k ±  1%       1.359k ± 1%       ~ (p=0.974 n=6)
EmbeddedValEncode                           1.234k ±  2%       1.256k ± 5%       ~ (p=0.065 n=6)
EmbeddedPtrEncode                           1.246k ±  1%       1.235k ± 2%       ~ (p=0.420 n=6)
EnumArrayTextMarshalerEncode/10             5.133k ±  3%       5.069k ± 4%       ~ (p=0.065 n=6)
EnumArrayTextMarshalerEncode/100            36.89k ±  0%       36.95k ± 0%  +0.17% (p=0.004 n=6)
EnumArrayTextMarshalerEncode/1000           358.2k ±  0%       358.7k ± 0%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                1.149k ±  7%       1.169k ± 4%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=2                1.219k ±  7%       1.226k ± 8%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0              1.163k ±  8%       1.147k ± 2%       ~ (p=0.180 n=6)
EnumEncode/symbols=100/index=99             5.412k ±  2%       5.401k ± 0%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/10                 19.86k ±  2%       19.59k ± 3%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/100                173.9k ±  1%       174.4k ± 5%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000               2.170M ±  1%       2.119M ± 3%       ~ (p=0.180 n=6)
MapTextMarshalerEncode/10                   9.315k ±  1%       9.311k ± 1%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/100                  69.22k ±  0%       69.05k ± 0%       ~ (p=0.041 n=6)
MapTextMarshalerEncode/1000                 756.6k ±  0%       756.0k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         11.96k ±  1%       12.10k ± 1%       ~ (p=0.065 n=6)
MapTimeKeyEncode/100                        94.63k ±  0%       94.79k ± 0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/1000                       944.4k ±  0%       944.4k ± 0%       ~ (p=0.589 n=6)
SuperheroDecode                             3.950k ±  1%       3.974k ± 0%       ~ (p=0.180 n=6)
SuperheroEncode                             3.261k ±  1%       3.263k ± 0%       ~ (p=0.589 n=6)
PartialSuperheroDecode                      1.714k ±  1%       1.714k ± 1%       ~ (p=0.818 n=6)
SuperheroGenericDecode                      41.00k ±  1%       41.30k ± 2%       ~ (p=0.589 n=6)
SuperheroReadNext                           15.54k ±  2%       15.48k ± 4%       ~ (p=0.699 n=6)
SuperheroGenericEncode                      30.40k ±  2%       30.39k ± 3%       ~ (p=1.000 n=6)
SuperheroWriteFlush                         2.841k ±  1%       2.852k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=10                              41.78k ±  1%       41.75k ± 0%       ~ (p=0.589 n=6)
MapDecode/n=50                              181.8k ±  1%       182.5k ± 1%       ~ (p=0.310 n=6)
MapDecode/n=200                             810.8k ±  1%       813.1k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=10                       126.8k ±  1%       126.4k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                       572.2k ±  1%       567.1k ± 2%       ~ (p=0.310 n=6)
MapGenericDecode/n=200                      2.348M ±  2%       2.346M ± 2%       ~ (p=0.699 n=6)
DecodeSlabSize/128                          70.00k ±  0%       69.86k ± 0%       ~ (p=0.065 n=6)
DecodeSlabSize/512                          65.63k ±  0%       65.62k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                         64.95k ±  1%       65.01k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                         64.81k ±  1%       64.98k ± 0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/128                      49.75k ±  0%       49.77k ± 1%       ~ (p=0.394 n=6)
EncodeWriteBufSize/512                      49.45k ±  0%       49.43k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                     49.43k ±  0%       49.44k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                     49.41k ±  0%       49.41k ± 0%       ~ (p=0.485 n=6)
DecodeReadBufSize/128                       77.38k ±  1%       77.45k ± 0%       ~ (p=0.818 n=6)
DecodeReadBufSize/512                       69.53k ±  4%       69.45k ± 1%       ~ (p=0.937 n=6)
DecodeReadBufSize/1024                      68.14k ±  1%       68.21k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/4096                      68.03k ±  0%       68.02k ± 1%       ~ (p=0.818 n=6)
NullableUnionPtrDecode                       979.4 ±  4%        979.3 ± 4%       ~ (p=0.807 n=6)
NullableUnionSliceDecode                    1.132k ±  3%       1.129k ± 2%       ~ (p=1.000 n=6)
SkipUnionRecordDecode                       1.625k ±  1%       1.614k ± 2%       ~ (p=0.513 n=6)
SkipRecursiveUnionDecode                    5.202k ±  1%       5.215k ± 1%       ~ (p=0.485 n=6)
RecursiveRecordDecode                       75.38k ±  1%       75.18k ± 1%       ~ (p=0.394 n=6)
RecursiveArrayDecode                        243.8k ±  1%       243.8k ± 0%       ~ (p=0.937 n=6)
ResolvedRecordDecode                        1.870k ±  1%       1.882k ± 1%       ~ (p=0.333 n=6)
RecursiveReadNext                           2.459M ± 11%       2.477M ± 6%       ~ (p=0.818 n=6)
LargeBlockDecode/long_array                 2.602M ±  1%       2.598M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/generic_array              83.38M ±  0%       83.36M ± 0%       ~ (p=0.589 n=6)
LargeBlockDecode/map                        85.77M ±  0%       85.69M ± 0%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                86.05k ±  2%       84.99k ± 3%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32               85.69k ±  1%       86.49k ± 1%       ~ (p=0.093 n=6)
UnionGenericDecode                          16.68k ±  1%       16.63k ± 1%       ~ (p=0.589 n=6)
UnionGenericEncode                          10.26k ±  4%       10.16k ± 1%       ~ (p=0.310 n=6)
UnionMapStructDecode                        13.51k ±  3%       13.51k ± 2%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered        3.850k ±  2%       3.848k ± 0%       ~ (p=0.667 n=6)
UnionResolvedStructDecode/unregistered      12.58k ±  2%       12.54k ± 2%       ~ (p=0.699 n=6)
CodecBuildDisableCaching                    50.79k ±  2%       50.46k ± 2%       ~ (p=0.485 n=6)
SchemaParse                                 539.3k ±  2%       539.0k ± 2%       ~ (p=0.937 n=6)
geomean                                     19.72k             19.72k       -0.01%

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
ArrayDecode_Int32_1B/n=1000                836.5 ±  0%       835.5 ±  0%       ~ (p=0.762 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.5 ±  0%       858.5 ±  0%       ~ (p=0.325 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.5 ±  0%       879.0 ±  0%       ~ (p=0.437 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                865.0 ±  1%       865.5 ±  1%       ~ (p=0.950 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                918.5 ±  1%       916.0 ±  1%       ~ (p=0.416 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.015Ki ±  1%     1.014Ki ±  1%       ~ (p=0.924 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 835.5 ±  0%       834.0 ±  0%       ~ (p=0.355 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 867.0 ±  1%       866.5 ±  0%       ~ (p=0.745 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.800Ki ±  0%       ~ (p=0.545 n=6)
ArrayDecode_String/n=1000                9.603Ki ±  1%     9.612Ki ±  0%       ~ (p=0.242 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       414.0 ±  0%       ~ (p=0.015 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.363Ki ±  0%       ~ (p=0.621 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.5 ±  0%       646.0 ±  0%       ~ (p=0.740 n=6)
MapTextUnmarshalerDecode/100             4.879Ki ±  0%     4.890Ki ±  0%       ~ (p=0.030 n=6)
MapTextUnmarshalerDecode/1000            96.99Ki ±  0%     96.79Ki ±  0%       ~ (p=0.019 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.58Ki ±  1%     15.69Ki ±  1%       ~ (p=0.567 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.333 n=6)
MapTimeKeyEncode/1000                    31.82Ki ±  2%     31.54Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  0%       51.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  1%       113.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.011Ki ±  0%     2.013Ki ±  0%       ~ (p=0.260 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.741Ki ±  0%     2.739Ki ±  0%       ~ (p=0.216 n=6)
MapDecode/n=50                           11.23Ki ±  0%     11.25Ki ±  0%       ~ (p=0.141 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.64Ki ±  0%       ~ (p=0.203 n=6)
MapGenericDecode/n=10                    7.771Ki ±  0%     7.771Ki ±  0%       ~ (p=0.907 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.859 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.273 n=6)
DecodeSlabSize/128                       3.184Ki ±  1%     3.183Ki ±  0%       ~ (p=0.671 n=6)
DecodeSlabSize/512                       2.685Ki ±  0%     2.682Ki ±  0%       ~ (p=0.524 n=6)
DecodeSlabSize/1024                      2.617Ki ±  0%     2.618Ki ±  0%       ~ (p=0.424 n=6)
DecodeSlabSize/4096                      2.622Ki ±  0%     2.616Ki ±  0%       ~ (p=0.141 n=6)
EncodeWriteBufSize/128                     68.00 ±  7%       70.00 ± 31%       ~ (p=0.571 n=6)
EncodeWriteBufSize/512                     56.00 ±  5%       55.00 ±  7%       ~ (p=0.366 n=6)
EncodeWriteBufSize/1024                    51.00 ±  6%       51.50 ±  7%       ~ (p=0.898 n=6)
EncodeWriteBufSize/4096                    13.00 ±  8%       13.50 ±  4%       ~ (p=0.545 n=6)
DecodeReadBufSize/128                    4.134Ki ±  0%     4.135Ki ±  0%       ~ (p=0.918 n=6)
DecodeReadBufSize/512                    3.965Ki ±  4%     3.965Ki ±  0%       ~ (p=0.892 n=6)
DecodeReadBufSize/1024                   4.372Ki ±  0%     4.372Ki ±  0%       ~ (p=0.723 n=6)
DecodeReadBufSize/4096                   7.342Ki ±  0%     7.341Ki ±  0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       2.500 ± 20%       ~ (p=0.182 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.504 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.511 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=0.455 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.275 n=6)
UnionConverterEncoderBuild/2             8.089Ki ±  1%     8.052Ki ±  0%       ~ (p=0.372 n=6)
UnionConverterEncoderBuild/32            8.174Ki ±  0%     8.176Ki ±  0%       ~ (p=0.974 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.254Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  4%       25.00 ±  0%       ~ (p=0.455 n=6)
UnionMapStructDecode                       917.0 ±  0%       917.0 ±  0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ±  0%       ~ (p=0.636 n=6)
CodecBuildDisableCaching                 3.780Ki ±  0%     3.780Ki ±  0%       ~ (p=0.706 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.199 n=6)
geomean                                                ²                  -0.12%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt    │               head.txt               │
                                       │   allocs/op    │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±  0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±  0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±  0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±  0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±  0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±  0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±  0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ±  0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±  0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ±  1%      176.0 ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ±  0%       ~ (p=0.455 n=6)
DecodeSlabSize/128                        26.00 ±  0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 27%      11.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 12%      8.000 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                    7.000 ±  0%      7.000 ± 14%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  1%      123.0 ±  1%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ±  3%      52.50 ±  3%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ±  0%       ~ (p=0.275 n=6)
UnionConverterEncoderBuild/2              202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ±  0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                 +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 0%       1.511M ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong        103.7k ± 1%       103.9k ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       67.57k ± 2%       67.62k ± 1%       ~ (p=0.937 n=6)
geomean                               219.4k            219.8k       +0.16%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     122.8Ki ± 15%   132.3Ki ± 7%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    31.82Ki ±  3%   31.82Ki ± 4%       ~ (p=0.455 n=6)
ZstdEncodeDecodeHighEntropyLong   35.29Ki ±  2%   35.31Ki ± 2%       ~ (p=0.937 n=6)
geomean                           51.66Ki         52.97Ki       +2.53%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     4.000 ± 25%   4.500 ± 11%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.884         3.000        +4.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       852.9k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.563 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.974 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.848 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.310 n=6)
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
EncodeSmall              1.032k ± 3%       1.030k ± 0%       ~ (p=0.058 n=6)
EncodeRecord             1.299k ± 5%       1.300k ± 8%       ~ (p=0.699 n=6)
AppendEncodeSmall         863.2 ± 1%        862.4 ± 3%       ~ (p=0.818 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 7%       ~ (p=0.738 n=6)
geomean                  1.064k            1.063k       -0.07%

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
