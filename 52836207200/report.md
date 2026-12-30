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
ArrayEncode_Int32_1B/n=10                   1.665k ±  1%       1.666k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100                  3.272k ±  0%       3.275k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=1000                 21.88k ±  0%       21.89k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=10                   1.734k ±  0%       1.724k ± 0%  -0.59% (p=0.009 n=6)
ArrayEncode_Int32_2B/n=100                  3.925k ±  0%       3.922k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=1000                 28.33k ±  0%       28.34k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=10                 2.050k ±  0%       2.049k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100                7.040k ±  0%       7.040k ± 0%       ~ (p=0.981 n=6)
ArrayEncode_Int32_Wide/n=1000               59.32k ±  0%       59.49k ± 0%       ~ (p=0.041 n=6)
ArrayEncode_Int64_1B/n=10                   1.669k ±  2%       1.678k ± 1%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=100                  3.263k ±  0%       3.266k ± 0%       ~ (p=0.416 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%       21.88k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_2B/n=10                   1.733k ±  1%       1.726k ± 0%       ~ (p=0.223 n=6)
ArrayEncode_Int64_2B/n=100                  3.926k ±  0%       3.921k ± 0%       ~ (p=0.455 n=6)
ArrayEncode_Int64_2B/n=1000                 28.35k ±  0%       28.35k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10                 2.490k ±  0%       2.490k ± 0%       ~ (p=0.981 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%       11.23k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000               101.0k ±  0%       101.0k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                   3.042k ±  2%       3.049k ± 2%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=100                  5.508k ±  0%       5.521k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=1000                 35.23k ±  1%       35.21k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10                   3.155k ±  0%       3.153k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=100                  8.537k ±  0%       8.552k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=1000                 71.10k ±  1%       71.11k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                 3.439k ±  1%       3.438k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100                12.13k ±  0%       12.13k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000               111.6k ±  0%       111.5k ± 1%       ~ (p=0.026 n=6)
ArrayDecode_Int64_1B/n=10                   2.908k ±  1%       2.912k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=100                  5.514k ±  0%       5.531k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=1000                 34.62k ±  0%       34.56k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                   3.320k ±  0%       3.334k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=100                  8.702k ±  0%       8.709k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                 73.44k ±  1%       73.27k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10                 4.286k ±  1%       4.289k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%       20.62k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  1%       196.3k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                    2.644k ±  1%       2.637k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=100                   4.471k ±  0%       4.480k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=1000                  26.39k ±  1%       26.25k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=10                    2.724k ±  2%       2.718k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100                   4.795k ±  1%       4.812k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=1000                  28.90k ±  1%       29.04k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                       2.899k ±  2%       2.903k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                      6.807k ±  1%       6.831k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                     48.84k ±  1%       48.99k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                     4.606k ±  1%       4.600k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                    20.11k ±  0%       20.17k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                   182.9k ±  1%       182.8k ± 1%       ~ (p=0.699 n=6)
UnionMapEncode/long                         2.812k ± 10%       2.937k ± 6%       ~ (p=0.310 n=6)
UnionMapEncode/string                       2.607k ±  2%       2.591k ± 6%       ~ (p=1.000 n=6)
TypeConvertersDecode/hit                     570.5 ±  1%        572.9 ± 1%       ~ (p=0.279 n=6)
TypeConvertersDecode/miss                    428.8 ±  0%        428.8 ± 0%       ~ (p=0.636 n=6)
GenericDecodeWithConverter                  5.059k ±  1%       5.054k ± 1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr            2.774k ±  1%       2.775k ± 3%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/slice          2.711k ±  1%       2.703k ± 1%       ~ (p=0.461 n=6)
EmbeddedValDecode                           1.336k ±  2%       1.335k ± 2%       ~ (p=0.619 n=6)
EmbeddedPtrDecode                           1.344k ±  2%       1.346k ± 2%       ~ (p=0.193 n=6)
EmbeddedValEncode                           1.254k ±  2%       1.232k ± 2%       ~ (p=0.093 n=6)
EmbeddedPtrEncode                           1.234k ±  2%       1.244k ± 1%       ~ (p=0.732 n=6)
EnumArrayTextMarshalerEncode/10             5.064k ±  1%       5.081k ± 3%       ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/100            36.88k ±  0%       36.92k ± 0%       ~ (p=0.461 n=6)
EnumArrayTextMarshalerEncode/1000           358.0k ±  0%       358.0k ± 1%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0                1.158k ±  8%       1.145k ± 7%       ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2                1.217k ±  9%       1.210k ± 8%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0              1.151k ±  7%       1.157k ± 2%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=99             5.406k ±  2%       5.400k ± 1%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                 19.56k ±  4%       19.59k ± 1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100                166.8k ±  5%       171.4k ± 2%       ~ (p=0.132 n=6)
MapTextUnmarshalerDecode/1000               2.092M ±  3%       2.091M ± 4%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                   9.251k ±  1%       9.294k ± 2%       ~ (p=0.093 n=6)
MapTextMarshalerEncode/100                  69.05k ±  1%       68.98k ± 0%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/1000                 755.4k ±  1%       755.4k ± 0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                         11.94k ±  1%       11.90k ± 1%       ~ (p=0.310 n=6)
MapTimeKeyEncode/100                        94.68k ±  0%       94.71k ± 1%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                       944.2k ±  0%       943.3k ± 0%       ~ (p=0.818 n=6)
SuperheroDecode                             3.912k ±  1%       3.931k ± 1%       ~ (p=0.162 n=6)
SuperheroEncode                             3.239k ±  1%       3.251k ± 1%       ~ (p=0.485 n=6)
PartialSuperheroDecode                      1.698k ±  1%       1.687k ± 1%       ~ (p=0.457 n=6)
SuperheroGenericDecode                      40.66k ±  1%       40.86k ± 1%       ~ (p=0.485 n=6)
SuperheroReadNext                           15.44k ±  2%       15.30k ± 1%       ~ (p=0.093 n=6)
SuperheroGenericEncode                      30.69k ±  1%       30.53k ± 2%       ~ (p=0.485 n=6)
SuperheroWriteFlush                         2.840k ±  1%       2.850k ± 1%       ~ (p=0.563 n=6)
MapDecode/n=10                              41.59k ±  1%       41.71k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=50                              182.3k ±  1%       182.7k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=200                             811.5k ±  1%       810.5k ± 1%       ~ (p=0.589 n=6)
MapGenericDecode/n=10                       123.9k ±  2%       124.4k ± 1%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                       572.1k ±  2%       569.5k ± 1%       ~ (p=0.180 n=6)
MapGenericDecode/n=200                      2.351M ±  2%       2.356M ± 1%       ~ (p=0.699 n=6)
DecodeSlabSize/128                          69.69k ±  0%       69.60k ± 1%       ~ (p=0.485 n=6)
DecodeSlabSize/512                          65.50k ±  0%       65.54k ± 1%       ~ (p=0.699 n=6)
DecodeSlabSize/1024                         64.83k ±  1%       64.82k ± 0%       ~ (p=0.699 n=6)
DecodeSlabSize/4096                         64.60k ±  0%       64.57k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                      49.63k ±  0%       49.65k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/512                      49.37k ±  0%       49.37k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                     49.36k ±  0%       49.36k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                     49.34k ±  0%       49.33k ± 0%       ~ (p=0.485 n=6)
DecodeReadBufSize/128                       77.35k ±  1%       77.35k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/512                       69.54k ±  1%       69.38k ± 0%       ~ (p=0.180 n=6)
DecodeReadBufSize/1024                      67.93k ±  0%       68.12k ± 1%       ~ (p=0.132 n=6)
DecodeReadBufSize/4096                      67.70k ±  1%       67.98k ± 0%       ~ (p=0.180 n=6)
NullableUnionPtrDecode                       990.0 ±  2%        991.0 ± 2%       ~ (p=0.320 n=6)
NullableUnionSliceDecode                    1.116k ±  2%       1.132k ± 2%       ~ (p=0.093 n=6)
SkipUnionRecordDecode                       1.613k ±  1%       1.613k ± 3%       ~ (p=0.509 n=6)
SkipRecursiveUnionDecode                    5.211k ±  1%       5.211k ± 0%       ~ (p=0.485 n=6)
RecursiveRecordDecode                       75.45k ±  1%       75.45k ± 1%       ~ (p=0.937 n=6)
RecursiveArrayDecode                        243.0k ±  1%       243.6k ± 1%       ~ (p=0.589 n=6)
ResolvedRecordDecode                        1.869k ±  1%       1.871k ± 1%       ~ (p=0.383 n=6)
RecursiveReadNext                           2.458M ±  5%       2.516M ± 6%       ~ (p=0.394 n=6)
LargeBlockDecode/long_array                 2.593M ±  0%       2.601M ± 1%       ~ (p=0.093 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/generic_array              83.40M ±  0%       83.37M ± 0%       ~ (p=0.132 n=6)
LargeBlockDecode/map                        85.78M ±  0%       85.68M ± 0%  -0.12% (p=0.009 n=6)
UnionConverterEncoderBuild/2                85.19k ±  2%       86.17k ± 1%       ~ (p=0.065 n=6)
UnionConverterEncoderBuild/32               84.88k ±  2%       85.11k ± 1%       ~ (p=0.699 n=6)
UnionGenericDecode                          16.54k ±  1%       16.56k ± 1%       ~ (p=0.589 n=6)
UnionGenericEncode                          10.12k ±  1%       10.20k ± 1%       ~ (p=0.485 n=6)
UnionMapStructDecode                        13.42k ±  1%       13.40k ± 2%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered        3.829k ±  2%       3.851k ± 1%       ~ (p=0.145 n=6)
UnionResolvedStructDecode/unregistered      12.46k ±  2%       12.53k ± 1%       ~ (p=0.394 n=6)
CodecBuildDisableCaching                    50.41k ±  2%       50.37k ± 3%       ~ (p=0.818 n=6)
SchemaParse                                 541.7k ±  2%       543.2k ± 2%       ~ (p=0.589 n=6)
geomean                                     19.65k             19.67k       +0.13%

                                       │    base.txt    │               head.txt                │
                                       │      B/op      │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ± 0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ± 0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ± 0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ± 0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ± 0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ± 0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ± 0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ± 0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ± 0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ± 0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ± 0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ± 0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ± 0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ± 0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ± 0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ± 0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ± 0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ± 0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                832.0 ± 0%       831.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                851.0 ± 0%       851.0 ±  0%       ~ (p=0.706 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              866.0 ± 0%       865.0 ±  0%       ~ (p=0.405 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.0 ± 0%       855.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                897.0 ± 0%       896.5 ±  0%       ~ (p=0.870 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              995.5 ± 0%       996.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                   808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 830.0 ± 0%       829.0 ±  0%       ~ (p=0.545 n=6)
ArrayDecode_Float64/n=10                   808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 855.0 ± 0%       855.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                      808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ± 0%       818.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ± 0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ± 0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.457Ki ± 0%     9.460Ki ±  0%       ~ (p=0.740 n=6)
UnionMapEncode/long                        2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ± 0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ± 0%       414.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ± 0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ± 0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ± 1%       73.00 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ± 0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.344Ki ± 0%     4.345Ki ±  0%       ~ (p=0.760 n=6)
EnumEncode/symbols=3/index=0               17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ± 5%       19.00 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                645.5 ± 0%       645.0 ±  0%       ~ (p=0.892 n=6)
MapTextUnmarshalerDecode/100             4.884Ki ± 0%     4.883Ki ±  0%       ~ (p=0.942 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ± 0%     96.82Ki ±  0%       ~ (p=0.636 n=6)
MapTextMarshalerEncode/10                  344.0 ± 0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ± 0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.32Ki ± 2%     15.29Ki ±  0%       ~ (p=0.364 n=6)
MapTimeKeyEncode/10                        441.0 ± 0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.501Ki ± 0%     2.501Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    30.62Ki ± 2%     30.27Ki ±  1%       ~ (p=1.000 n=6)
SuperheroDecode                            50.00 ± 0%       50.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ± 0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.007Ki ± 0%     2.010Ki ±  0%       ~ (p=0.247 n=6)
SuperheroReadNext                        1.625Ki ± 0%     1.625Ki ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                     112.0 ± 0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.735Ki ± 0%     2.735Ki ±  0%       ~ (p=0.773 n=6)
MapDecode/n=50                           11.24Ki ± 0%     11.24Ki ±  0%       ~ (p=0.385 n=6)
MapDecode/n=200                          54.61Ki ± 0%     54.66Ki ±  0%       ~ (p=0.498 n=6)
MapGenericDecode/n=10                    7.759Ki ± 0%     7.760Ki ±  0%       ~ (p=0.998 n=6)
MapGenericDecode/n=50                    34.17Ki ± 0%     34.16Ki ±  0%       ~ (p=0.983 n=6)
MapGenericDecode/n=200                   149.5Ki ± 0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.170Ki ± 0%     3.171Ki ±  0%       ~ (p=0.827 n=6)
DecodeSlabSize/512                       2.672Ki ± 0%     2.672Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                      2.605Ki ± 0%     2.606Ki ±  0%       ~ (p=0.297 n=6)
DecodeSlabSize/4096                      2.606Ki ± 0%     2.602Ki ±  0%       ~ (p=0.641 n=6)
EncodeWriteBufSize/128                     53.00 ± 4%       53.00 ±  4%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     43.00 ± 0%       43.00 ±  2%       ~ (p=0.455 n=6)
EncodeWriteBufSize/1024                    40.00 ± 2%       41.00 ±  2%       ~ (p=0.567 n=6)
EncodeWriteBufSize/4096                    11.00 ± 0%       11.00 ±  9%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.121Ki ± 0%     4.120Ki ±  0%       ~ (p=0.310 n=6)
DecodeReadBufSize/512                    3.955Ki ± 0%     3.955Ki ±  0%       ~ (p=0.455 n=6)
DecodeReadBufSize/1024                   4.360Ki ± 0%     4.360Ki ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/4096                   7.330Ki ± 0%     7.330Ki ±  0%       ~ (p=0.675 n=6)
NullableUnionPtrDecode                     0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ± 0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ± 0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ± 0%     11.42Ki ±  0%       ~ (p=0.186 n=6)
ResolvedRecordDecode                       4.000 ± 0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ± 0%     721.6Ki ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/long_array              784.1Ki ± 0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ± 0%     2.292Mi ±  0%       ~ (p=0.232 n=6)
LargeBlockDecode/generic_array           2.295Mi ± 0%     2.295Mi ±  0%       ~ (p=0.455 n=6)
LargeBlockDecode/map                     4.565Mi ± 0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.063Ki ± 1%     8.064Ki ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32            8.159Ki ± 1%     8.170Ki ±  0%       ~ (p=0.368 n=6)
UnionGenericDecode                       1.252Ki ± 0%     1.253Ki ±  0%       ~ (p=0.545 n=6)
UnionGenericEncode                         25.00 ± 0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ± 0%       915.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered       112.0 ± 0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     898.5 ± 0%       899.0 ±  0%       ~ (p=0.182 n=6)
CodecBuildDisableCaching                 3.777Ki ± 0%     3.776Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.95Ki ± 0%     39.94Ki ±  0%       ~ (p=0.171 n=6)
geomean                                               ²                  +0.01%               ²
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
LargeBlockDecode/record_array             52.50 ± 3%      52.00 ± 4%       ~ (p=0.232 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.455 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.508M ± 1%       1.509M ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 1%       103.4k ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       67.01k ± 1%       67.25k ± 2%       ~ (p=0.065 n=6)
geomean                               219.0k            218.9k       -0.04%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     97.60Ki ± 45%   97.60Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    29.55Ki ±  8%   28.85Ki ± 4%       ~ (p=0.515 n=6)
ZstdEncodeDecodeHighEntropyLong   34.45Ki ±  1%   34.66Ki ± 1%       ~ (p=0.132 n=6)
geomean                           46.32Ki         46.04Ki       -0.60%

                                │  base.txt   │              head.txt              │
                                │  allocs/op  │ allocs/op   vs base                │
DeflateEncode                     4.000 ± 25%   4.000 ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.884         2.884       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.288 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.974 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.420 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.699 n=6)
geomean                70.44k            70.44k       +0.00%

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
