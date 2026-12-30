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
ArrayEncode_Int32_1B/n=10                   1.676k ±  1%       1.683k ± 3%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=100                  3.268k ±  0%       3.278k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                 21.90k ±  0%       21.88k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=10                   1.737k ±  1%       1.749k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=100                  3.930k ±  0%       3.933k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000                 28.37k ±  0%       28.38k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=10                 2.052k ±  0%       2.052k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=100                7.053k ±  0%       7.049k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=1000               59.46k ±  0%       59.56k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=10                   1.690k ±  2%       1.694k ± 3%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                  3.269k ±  0%       3.280k ± 2%       ~ (p=0.026 n=6)
ArrayEncode_Int64_1B/n=1000                 21.90k ±  0%       21.91k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=10                   1.735k ±  1%       1.745k ± 2%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=100                  3.921k ±  0%       3.931k ± 1%       ~ (p=0.121 n=6)
ArrayEncode_Int64_2B/n=1000                 28.39k ±  0%       28.40k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                 2.494k ±  1%       2.506k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=100                11.27k ±  0%       11.26k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.4k ±  0%       101.2k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=10                   3.114k ±  6%       3.107k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                  5.530k ±  1%       5.519k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=1000                 35.24k ±  1%       35.25k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                   3.183k ±  1%       3.176k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100                  8.509k ±  1%       8.532k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=1000                 71.13k ±  1%       71.16k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                 3.459k ±  0%       3.469k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=100                12.11k ±  0%       12.11k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=1000               111.6k ±  1%       111.6k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=10                   2.931k ±  1%       2.937k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=100                  5.521k ±  1%       5.543k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=1000                 34.63k ±  1%       34.64k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10                   3.346k ±  1%       3.358k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=100                  8.683k ±  1%       8.714k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=1000                 73.33k ±  1%       73.48k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                 4.306k ±  1%       4.308k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=100                20.60k ±  0%       20.61k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000               196.8k ±  1%       195.8k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=10                    2.655k ±  1%       2.651k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                   4.493k ±  1%       4.468k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=1000                  26.42k ±  0%       26.36k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=10                    2.758k ±  1%       2.742k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=100                   4.818k ±  1%       4.804k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000                  29.12k ±  0%       29.04k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                       2.931k ±  1%       2.936k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                      6.842k ±  1%       6.822k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                     48.77k ±  0%       48.85k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_String/n=10                     4.661k ±  2%       4.606k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_String/n=100                    20.18k ±  1%       20.17k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=1000                   184.1k ±  1%       183.1k ± 0%       ~ (p=0.394 n=6)
UnionMapEncode/long                         3.185k ±  6%       3.063k ± 4%       ~ (p=0.132 n=6)
UnionMapEncode/string                       2.627k ± 10%       2.715k ± 6%       ~ (p=0.485 n=6)
TypeConvertersDecode/hit                     577.0 ±  1%        573.8 ± 1%       ~ (p=0.310 n=6)
TypeConvertersDecode/miss                    429.2 ± 15%        429.0 ± 0%       ~ (p=0.048 n=6)
GenericDecodeWithConverter                  5.102k ±  1%       5.119k ± 1%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/ptr            2.791k ±  3%       2.791k ± 1%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/slice          2.721k ±  3%       2.722k ± 1%       ~ (p=0.818 n=6)
EmbeddedValDecode                           1.341k ±  2%       1.340k ± 0%       ~ (p=0.026 n=6)
EmbeddedPtrDecode                           1.351k ±  0%       1.372k ± 2%       ~ (p=0.368 n=6)
EmbeddedValEncode                           1.236k ±  2%       1.308k ± 6%       ~ (p=0.026 n=6)
EmbeddedPtrEncode                           1.259k ±  2%       1.261k ± 4%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10             5.138k ±  3%       5.117k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100            37.02k ±  0%       36.94k ± 0%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/1000           358.6k ±  0%       358.9k ± 0%       ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=0                1.201k ±  5%       1.208k ± 6%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2                1.250k ±  7%       1.265k ± 4%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0              1.176k ±  4%       1.162k ± 1%       ~ (p=0.041 n=6)
EnumEncode/symbols=100/index=99             5.444k ±  1%       5.434k ± 0%  -0.18% (p=0.009 n=6)
MapTextUnmarshalerDecode/10                 19.73k ±  2%       20.00k ± 3%       ~ (p=0.132 n=6)
MapTextUnmarshalerDecode/100                174.1k ±  3%       174.5k ± 1%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000               2.155M ±  4%       2.177M ± 2%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                   9.382k ±  2%       9.324k ± 2%       ~ (p=0.132 n=6)
MapTextMarshalerEncode/100                  69.22k ±  0%       69.25k ± 1%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/1000                 757.4k ±  1%       757.8k ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                         12.15k ±  2%       12.13k ± 1%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                        94.86k ±  0%       94.82k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                       946.0k ±  0%       946.4k ± 0%       ~ (p=1.000 n=6)
SuperheroDecode                             3.996k ±  1%       3.982k ± 1%       ~ (p=0.394 n=6)
SuperheroEncode                             3.268k ±  1%       3.273k ± 2%       ~ (p=0.310 n=6)
PartialSuperheroDecode                      1.721k ±  1%       1.722k ± 1%       ~ (p=0.619 n=6)
SuperheroGenericDecode                      41.63k ±  2%       41.25k ± 1%       ~ (p=0.180 n=6)
SuperheroReadNext                           15.60k ±  9%       15.86k ± 5%       ~ (p=0.937 n=6)
SuperheroGenericEncode                      30.71k ±  1%       30.78k ± 1%       ~ (p=0.589 n=6)
SuperheroWriteFlush                         2.851k ±  1%       2.865k ± 1%       ~ (p=0.180 n=6)
MapDecode/n=10                              42.09k ±  1%       42.34k ± 1%       ~ (p=0.485 n=6)
MapDecode/n=50                              181.6k ±  1%       182.4k ± 1%       ~ (p=1.000 n=6)
MapDecode/n=200                             811.8k ±  1%       816.5k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=10                       126.8k ±  1%       127.5k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=50                       572.8k ±  1%       570.7k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                      2.363M ±  1%       2.356M ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/128                          70.34k ±  1%       70.66k ± 1%       ~ (p=0.240 n=6)
DecodeSlabSize/512                          66.02k ±  0%       65.89k ± 0%       ~ (p=0.589 n=6)
DecodeSlabSize/1024                         65.44k ±  1%       65.43k ± 0%       ~ (p=0.818 n=6)
DecodeSlabSize/4096                         64.89k ±  1%       64.97k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/128                      49.97k ±  1%       50.04k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/512                      49.60k ±  0%       49.60k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                     49.59k ±  0%       49.59k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/4096                     49.55k ±  1%       49.56k ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                       78.00k ±  1%       78.37k ± 1%       ~ (p=0.180 n=6)
DecodeReadBufSize/512                       69.72k ±  1%       69.98k ± 1%       ~ (p=0.180 n=6)
DecodeReadBufSize/1024                      68.53k ±  1%       68.59k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/4096                      68.41k ±  1%       68.41k ± 1%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                       968.3 ±  2%        980.5 ± 6%       ~ (p=0.290 n=6)
NullableUnionSliceDecode                    1.134k ±  2%       1.120k ± 1%       ~ (p=0.310 n=6)
SkipUnionRecordDecode                       1.641k ±  1%       1.642k ± 1%       ~ (p=0.699 n=6)
SkipRecursiveUnionDecode                    5.223k ±  1%       5.224k ± 1%       ~ (p=0.485 n=6)
RecursiveRecordDecode                       75.61k ±  1%       76.00k ± 2%       ~ (p=0.310 n=6)
RecursiveArrayDecode                        244.4k ±  1%       243.7k ± 1%       ~ (p=0.485 n=6)
ResolvedRecordDecode                        1.882k ±  1%       1.872k ± 1%       ~ (p=0.589 n=6)
RecursiveReadNext                           2.438M ±  5%       2.523M ± 6%       ~ (p=1.000 n=6)
LargeBlockDecode/long_array                 2.601M ±  0%       2.599M ± 1%       ~ (p=0.818 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.132 n=6)
LargeBlockDecode/generic_array              83.30M ±  0%       83.35M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                        85.69M ±  0%       85.77M ± 0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2                85.21k ±  2%       85.45k ± 2%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32               88.83k ±  2%       88.94k ± 1%       ~ (p=0.937 n=6)
UnionGenericDecode                          16.82k ±  1%       16.91k ± 1%       ~ (p=0.394 n=6)
UnionGenericEncode                          10.31k ±  1%       10.19k ± 1%       ~ (p=0.015 n=6)
UnionMapStructDecode                        13.55k ±  2%       13.60k ± 2%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/registered        3.925k ±  2%       3.932k ± 1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/unregistered      12.82k ±  1%       12.63k ± 2%       ~ (p=0.065 n=6)
CodecBuildDisableCaching                    50.08k ±  4%       50.69k ± 2%       ~ (p=0.310 n=6)
SchemaParse                                 544.0k ±  1%       544.3k ± 1%       ~ (p=0.485 n=6)
geomean                                     19.80k             19.83k       +0.14%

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
ArrayDecode_Int32_1B/n=1000                849.0 ±  0%       850.0 ±  0%       ~ (p=0.032 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                883.5 ±  1%       885.0 ±  0%       ~ (p=0.578 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              909.5 ±  1%       910.5 ±  0%       ~ (p=0.848 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                889.0 ±  0%       891.0 ±  0%       ~ (p=0.061 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                967.5 ±  1%       969.5 ±  0%       ~ (p=0.331 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.127Ki ±  3%     1.127Ki ±  3%       ~ (p=0.911 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 846.0 ±  1%       845.0 ±  0%       ~ (p=0.262 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 890.5 ±  0%       890.0 ±  2%       ~ (p=0.734 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    826.0 ±  0%       826.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.801Ki ±  0%     1.801Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.907Ki ±  1%     9.879Ki ±  0%       ~ (p=0.188 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.390Ki ±  0%       ~ (p=0.994 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  5%       19.00 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                648.0 ±  0%       648.0 ±  0%       ~ (p=0.864 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.880Ki ±  0%       ~ (p=0.147 n=6)
MapTextUnmarshalerDecode/1000            96.73Ki ±  0%     97.00Ki ±  0%       ~ (p=0.106 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.17Ki ±  1%     16.36Ki ±  2%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.530Ki ±  0%       ~ (p=0.481 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  0%     34.47Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  2%       ~ (p=0.273 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 10%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.025Ki ±  0%     2.024Ki ±  0%       ~ (p=0.368 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.627Ki ±  0%       ~ (p=0.013 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=0.455 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.749Ki ±  0%     2.748Ki ±  0%       ~ (p=0.398 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.25Ki ±  0%       ~ (p=0.346 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=0.455 n=6)
MapGenericDecode/n=10                    7.785Ki ±  0%     7.780Ki ±  0%       ~ (p=0.065 n=6)
MapGenericDecode/n=50                    34.12Ki ±  0%     34.16Ki ±  0%       ~ (p=0.329 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=0.455 n=6)
DecodeSlabSize/128                       3.206Ki ±  0%     3.207Ki ±  0%       ~ (p=0.113 n=6)
DecodeSlabSize/512                       2.705Ki ±  0%     2.704Ki ±  0%       ~ (p=0.271 n=6)
DecodeSlabSize/1024                      2.638Ki ±  0%     2.639Ki ±  0%       ~ (p=0.957 n=6)
DecodeSlabSize/4096                      2.635Ki ±  1%     2.640Ki ±  1%       ~ (p=0.271 n=6)
EncodeWriteBufSize/128                     96.00 ±  4%       96.00 ±  8%       ~ (p=0.851 n=6)
EncodeWriteBufSize/512                     77.00 ±  1%       76.00 ±  3%       ~ (p=0.238 n=6)
EncodeWriteBufSize/1024                    73.00 ±  4%       72.00 ±  3%       ~ (p=0.372 n=6)
EncodeWriteBufSize/4096                    19.00 ±  5%       19.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.159Ki ±  0%     4.161Ki ±  0%       ~ (p=0.045 n=6)
DecodeReadBufSize/512                    3.987Ki ±  0%     3.987Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.391Ki ±  0%     4.391Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.361Ki ±  0%     7.361Ki ±  0%       ~ (p=0.524 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ± 33%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.171 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.738 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.472 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.448 n=6)
UnionConverterEncoderBuild/2             8.046Ki ±  0%     8.064Ki ±  0%       ~ (p=0.193 n=6)
UnionConverterEncoderBuild/32            8.232Ki ±  0%     8.210Ki ±  0%       ~ (p=0.381 n=6)
UnionGenericDecode                       1.256Ki ±  0%     1.256Ki ±  0%       ~ (p=0.758 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       919.0 ±  0%       918.0 ±  0%       ~ (p=0.407 n=6)
UnionResolvedStructDecode/registered       113.5 ±  0%       113.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       900.0 ±  0%       ~ (p=0.232 n=6)
CodecBuildDisableCaching                 3.784Ki ±  0%     3.784Ki ±  0%       ~ (p=0.394 n=6)
SchemaParse                              39.94Ki ±  0%     39.92Ki ±  0%       ~ (p=0.106 n=6)
geomean                                                ²                  -0.01%               ²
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
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%       ~ (p=0.455 n=6)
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
LargeBlockDecode/record_array             52.00 ± 4%      52.50 ± 3%       ~ (p=0.472 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.448 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 1%       1.509M ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        104.1k ± 1%       103.8k ± 3%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       65.98k ± 4%       68.07k ± 4%       ~ (p=0.310 n=6)
geomean                               218.0k            220.1k       +0.97%

                                │   base.txt    │               head.txt                │
                                │     B/op      │     B/op       vs base                │
DeflateEncode                     168.2Ki ±  0%   168.2Ki ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    36.76Ki ± 11%   36.46Ki ± 11%       ~ (p=0.842 n=6)
ZstdEncodeDecodeHighEntropyLong   37.19Ki ±  3%   36.57Ki ±  2%       ~ (p=0.143 n=6)
geomean                           61.27Ki         60.76Ki        -0.83%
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
Crc64/64KB             853.3k ± 0%       853.4k ± 0%       ~ (p=0.180 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.331 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.288 n=6)
Sum/BigEndian          53.37k ± 0%       53.36k ± 0%       ~ (p=0.039 n=6)
Sum/LittleEndian       53.36k ± 0%       53.34k ± 0%       ~ (p=0.132 n=6)
geomean                70.46k            70.46k       -0.01%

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
