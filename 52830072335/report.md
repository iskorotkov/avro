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
ArrayEncode_Int32_1B/n=10                   1.676k ±  1%       1.668k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100                  3.273k ±  1%       3.274k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=1000                 21.92k ±  0%       21.89k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=10                   1.734k ±  1%       1.734k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                  3.923k ±  1%       3.923k ± 0%       ~ (p=0.667 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%       28.37k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=10                 2.054k ±  1%       2.055k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=100                7.050k ±  0%       7.042k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=1000               59.46k ±  0%       59.41k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10                   1.679k ±  1%       1.687k ± 2%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=100                  3.264k ±  0%       3.264k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%       21.89k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=10                   1.728k ±  1%       1.735k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=100                  3.922k ±  0%       3.926k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=1000                 28.34k ±  0%       28.36k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=10                 2.496k ±  0%       2.492k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=100                11.23k ±  0%       11.24k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%       101.1k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                   3.075k ±  3%       3.141k ± 2%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=100                  5.507k ±  1%       5.520k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=1000                 35.17k ±  0%       35.19k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10                   3.182k ±  1%       3.179k ± 1%       ~ (p=0.981 n=6)
ArrayDecode_Int32_2B/n=100                  8.543k ±  0%       8.532k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=1000                 71.03k ±  1%       71.02k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                 3.470k ±  1%       3.462k ± 1%       ~ (p=0.288 n=6)
ArrayDecode_Int32_Wide/n=100                12.11k ±  1%       12.13k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%       111.5k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10                   2.917k ±  0%       2.929k ± 1%       ~ (p=0.026 n=6)
ArrayDecode_Int64_1B/n=100                  5.538k ±  1%       5.526k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=1000                 34.67k ±  0%       34.66k ± 0%       ~ (p=0.784 n=6)
ArrayDecode_Int64_2B/n=10                   3.344k ±  0%       3.336k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                  8.717k ±  1%       8.712k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=1000                 73.38k ±  1%       73.03k ± 1%       ~ (p=0.738 n=6)
ArrayDecode_Int64_Wide/n=10                 4.295k ±  1%       4.302k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=100                20.61k ±  0%       20.63k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=1000               196.1k ±  0%       195.7k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                    2.653k ±  1%       2.643k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float32/n=100                   4.470k ±  1%       4.470k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=1000                  26.38k ±  1%       26.37k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                    2.735k ±  1%       2.748k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                   4.792k ±  1%       4.811k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=1000                  29.05k ±  1%       29.04k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                       2.921k ±  1%       2.936k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                      6.831k ±  1%       6.825k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                     48.89k ±  1%       48.92k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                     4.634k ±  1%       4.635k ± 2%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                    20.16k ±  1%       20.08k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                   182.8k ±  0%       183.2k ± 1%       ~ (p=0.310 n=6)
UnionMapEncode/long                         2.967k ± 12%       3.018k ± 5%       ~ (p=0.485 n=6)
UnionMapEncode/string                       2.634k ± 10%       2.697k ± 6%       ~ (p=0.310 n=6)
TypeConvertersDecode/hit                     572.5 ±  3%        571.5 ± 3%       ~ (p=0.937 n=6)
TypeConvertersDecode/miss                    429.0 ±  0%        428.9 ± 0%       ~ (p=0.340 n=6)
GenericDecodeWithConverter                  5.098k ±  1%       5.088k ± 0%       ~ (p=0.310 n=6)
NullableUnionConverterDecode/ptr            2.774k ±  0%       2.786k ± 3%       ~ (p=0.132 n=6)
NullableUnionConverterDecode/slice          2.701k ±  1%       2.712k ± 0%       ~ (p=0.372 n=6)
EmbeddedValDecode                           1.337k ±  2%       1.339k ± 2%       ~ (p=0.394 n=6)
EmbeddedPtrDecode                           1.349k ±  2%       1.358k ± 1%       ~ (p=0.818 n=6)
EmbeddedValEncode                           1.234k ±  2%       1.264k ± 3%       ~ (p=0.139 n=6)
EmbeddedPtrEncode                           1.234k ±  2%       1.257k ± 2%       ~ (p=0.026 n=6)
EnumArrayTextMarshalerEncode/10             5.064k ±  1%       5.079k ± 1%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/100            36.91k ±  0%       36.95k ± 0%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000           358.6k ±  0%       358.4k ± 0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0                1.161k ±  4%       1.191k ± 5%       ~ (p=0.290 n=6)
EnumEncode/symbols=3/index=2                1.228k ±  5%       1.235k ± 7%       ~ (p=0.699 n=6)
EnumEncode/symbols=100/index=0              1.151k ±  2%       1.134k ± 3%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=99             5.413k ±  0%       5.393k ± 0%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/10                 19.74k ±  3%       19.79k ± 1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100                172.7k ±  2%       173.8k ± 5%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000               2.125M ±  2%       2.145M ± 3%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                   9.332k ±  4%       9.340k ± 1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                  69.31k ±  1%       69.07k ± 1%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                 755.8k ±  0%       756.8k ± 1%       ~ (p=0.240 n=6)
MapTimeKeyEncode/10                         12.19k ±  3%       12.06k ± 3%       ~ (p=0.589 n=6)
MapTimeKeyEncode/100                        94.65k ±  0%       94.78k ± 0%       ~ (p=0.132 n=6)
MapTimeKeyEncode/1000                       945.2k ±  0%       946.0k ± 1%       ~ (p=0.180 n=6)
SuperheroDecode                             3.946k ±  1%       3.947k ± 1%       ~ (p=0.970 n=6)
SuperheroEncode                             3.250k ±  1%       3.252k ± 1%       ~ (p=0.699 n=6)
PartialSuperheroDecode                      1.717k ±  1%       1.715k ± 1%       ~ (p=0.041 n=6)
SuperheroGenericDecode                      41.21k ±  1%       41.23k ± 2%       ~ (p=0.699 n=6)
SuperheroReadNext                           15.37k ±  2%       15.62k ± 5%       ~ (p=0.132 n=6)
SuperheroGenericEncode                      30.69k ±  2%       30.53k ± 1%       ~ (p=0.818 n=6)
SuperheroWriteFlush                         2.836k ±  1%       2.843k ± 1%       ~ (p=0.937 n=6)
MapDecode/n=10                              41.84k ±  1%       41.79k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=50                              182.2k ±  1%       182.0k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=200                             810.4k ±  1%       810.5k ± 0%       ~ (p=0.937 n=6)
MapGenericDecode/n=10                       125.9k ±  1%       127.3k ± 2%       ~ (p=0.132 n=6)
MapGenericDecode/n=50                       570.4k ±  1%       571.0k ± 2%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                      2.352M ±  1%       2.365M ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/128                          70.13k ±  1%       70.04k ± 1%       ~ (p=0.310 n=6)
DecodeSlabSize/512                          65.55k ±  1%       65.78k ± 1%       ~ (p=0.180 n=6)
DecodeSlabSize/1024                         65.10k ±  1%       65.21k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                         64.69k ±  0%       64.85k ± 0%       ~ (p=0.132 n=6)
EncodeWriteBufSize/128                      49.83k ±  0%       49.84k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/512                      49.49k ±  0%       49.51k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                     49.46k ±  0%       49.48k ± 0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/4096                     49.44k ±  0%       49.44k ± 0%       ~ (p=0.416 n=6)
DecodeReadBufSize/128                       77.57k ±  1%       77.73k ± 1%       ~ (p=0.180 n=6)
DecodeReadBufSize/512                       69.59k ±  1%       69.67k ± 0%       ~ (p=0.699 n=6)
DecodeReadBufSize/1024                      68.51k ±  1%       68.24k ± 0%       ~ (p=0.093 n=6)
DecodeReadBufSize/4096                      68.13k ±  0%       68.13k ± 0%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                       967.5 ±  3%        979.5 ± 1%       ~ (p=0.463 n=6)
NullableUnionSliceDecode                    1.131k ±  2%       1.132k ± 2%       ~ (p=0.093 n=6)
SkipUnionRecordDecode                       1.638k ±  2%       1.640k ± 2%       ~ (p=1.000 n=6)
SkipRecursiveUnionDecode                    5.217k ±  0%       5.217k ± 0%       ~ (p=1.000 n=6)
RecursiveRecordDecode                       75.37k ±  1%       75.39k ± 1%       ~ (p=0.937 n=6)
RecursiveArrayDecode                        244.2k ±  1%       243.8k ± 1%       ~ (p=0.589 n=6)
ResolvedRecordDecode                        1.882k ±  1%       1.881k ± 1%       ~ (p=0.699 n=6)
RecursiveReadNext                           2.518M ± 13%       2.476M ± 5%       ~ (p=0.065 n=6)
LargeBlockDecode/long_array                 2.598M ±  1%       2.596M ± 0%       ~ (p=0.818 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.509 n=6)
LargeBlockDecode/generic_array              83.36M ±  0%       83.33M ± 0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                        85.79M ±  0%       85.70M ± 0%       ~ (p=0.180 n=6)
UnionConverterEncoderBuild/2                84.64k ±  3%       85.70k ± 2%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32               86.35k ±  4%       86.63k ± 3%       ~ (p=0.699 n=6)
UnionGenericDecode                          16.73k ±  1%       16.59k ± 3%       ~ (p=0.240 n=6)
UnionGenericEncode                          10.22k ±  2%       10.21k ± 3%       ~ (p=0.937 n=6)
UnionMapStructDecode                        13.47k ±  2%       13.43k ± 0%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/registered        3.898k ±  1%       3.894k ± 1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/unregistered      12.59k ±  1%       12.58k ± 0%       ~ (p=0.589 n=6)
CodecBuildDisableCaching                    50.45k ±  2%       50.43k ± 1%       ~ (p=0.699 n=6)
SchemaParse                                 542.4k ±  2%       540.9k ± 1%       ~ (p=0.394 n=6)
geomean                                     19.72k             19.75k       +0.14%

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
ArrayDecode_Int32_1B/n=1000                840.0 ±  0%       839.0 ±  0%       ~ (p=0.405 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                864.5 ±  0%       864.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              885.0 ±  0%       883.5 ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                870.0 ±  0%       870.0 ±  0%       ~ (p=0.991 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                926.0 ±  2%       924.0 ±  1%       ~ (p=0.275 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.029Ki ±  1%     1.029Ki ±  1%       ~ (p=0.974 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 837.0 ±  0%       837.5 ±  0%       ~ (p=0.716 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 870.5 ±  0%       871.0 ±  0%       ~ (p=0.565 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    821.0 ±  0%       821.0 ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.664Ki ±  0%     9.676Ki ±  0%       ~ (p=0.481 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ± 50%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.368Ki ±  0%     4.368Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       647.5 ±  0%       ~ (p=0.602 n=6)
MapTextUnmarshalerDecode/100             4.876Ki ±  0%     4.878Ki ±  0%       ~ (p=0.506 n=6)
MapTextUnmarshalerDecode/1000            96.89Ki ±  0%     96.78Ki ±  0%       ~ (p=0.688 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.69Ki ±  1%     15.69Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  1%       ~ (p=0.394 n=6)
MapTimeKeyEncode/100                     2.514Ki ±  0%     2.515Ki ±  2%       ~ (p=0.870 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±  2%     32.76Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  2%       52.00 ±  2%       ~ (p=0.242 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.012Ki ±  0%     2.014Ki ±  0%       ~ (p=0.413 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.743Ki ±  0%     2.741Ki ±  0%       ~ (p=0.039 n=6)
MapDecode/n=50                           11.23Ki ±  0%     11.25Ki ±  0%       ~ (p=0.074 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.62Ki ±  0%       ~ (p=0.545 n=6)
MapGenericDecode/n=10                    7.773Ki ±  0%     7.778Ki ±  0%       ~ (p=0.193 n=6)
MapGenericDecode/n=50                    34.14Ki ±  0%     34.14Ki ±  0%       ~ (p=0.727 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.188Ki ±  0%     3.188Ki ±  0%       ~ (p=0.206 n=6)
DecodeSlabSize/512                       2.688Ki ±  0%     2.688Ki ±  0%       ~ (p=0.803 n=6)
DecodeSlabSize/1024                      2.622Ki ±  1%     2.622Ki ±  0%       ~ (p=0.883 n=6)
DecodeSlabSize/4096                      2.621Ki ±  1%     2.624Ki ±  0%       ~ (p=0.998 n=6)
EncodeWriteBufSize/128                     73.50 ±  5%       74.00 ± 14%       ~ (p=0.587 n=6)
EncodeWriteBufSize/512                     59.00 ±  7%       58.50 ± 33%       ~ (p=0.567 n=6)
EncodeWriteBufSize/1024                    55.00 ±  4%       56.00 ±  2%       ~ (p=0.210 n=6)
EncodeWriteBufSize/4096                    14.00 ±  7%       14.50 ±  3%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.140Ki ±  0%     4.140Ki ±  0%       ~ (p=0.892 n=6)
DecodeReadBufSize/512                    3.970Ki ±  0%     3.970Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.375Ki ±  0%     4.375Ki ±  0%       ~ (p=0.740 n=6)
DecodeReadBufSize/4096                   7.345Ki ±  0%     7.344Ki ±  0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ± 50%       ~ (p=0.455 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.974 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.868 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.799 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.784 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.042Ki ±  0%     8.044Ki ±  1%       ~ (p=0.734 n=6)
UnionConverterEncoderBuild/32            8.190Ki ±  0%     8.173Ki ±  0%       ~ (p=0.167 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                         26.00 ±  4%       26.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.0 ±  0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.781Ki ±  0%     3.781Ki ±  0%       ~ (p=0.879 n=6)
SchemaParse                              39.94Ki ±  0%     39.94Ki ±  0%       ~ (p=0.924 n=6)
geomean                                                ²                  +0.06%               ²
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
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ±  0%       ~ (p=1.000 n=6)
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
MapGenericDecode/n=10                     177.0 ±  1%      177.0 ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ±  0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ±  8%      12.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 12%      8.000 ± 12%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                    7.500 ±  7%      7.000 ± 14%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ±  3%      52.00 ±  4%       ~ (p=0.799 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              201.5 ±  0%      201.5 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ±  0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                 -0.06%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.518M ± 1%       1.514M ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong        103.6k ± 1%       103.7k ± 2%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong       67.38k ± 2%       67.34k ± 2%       ~ (p=0.589 n=6)
geomean                               219.6k            219.5k       -0.07%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     141.8Ki ± 19%   141.8Ki ±  0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    33.16Ki ±  3%   33.58Ki ± 18%       ~ (p=0.413 n=6)
ZstdEncodeDecodeHighEntropyLong   35.39Ki ±  2%   35.40Ki ±  3%       ~ (p=0.727 n=6)
geomean                           55.00Ki         55.24Ki        +0.43%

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
Crc64/64KB             853.2k ± 0%       853.2k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.420 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.729 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.610 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.554 n=6)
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
EncodeSmall              1.030k ± 0%       1.030k ± 0%       ~ (p=0.219 n=6)
EncodeRecord             1.308k ± 4%       1.299k ± 1%       ~ (p=0.699 n=6)
AppendEncodeSmall         864.0 ± 0%        863.8 ± 0%       ~ (p=0.258 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.883 n=6)
geomean                  1.065k            1.063k       -0.19%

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
