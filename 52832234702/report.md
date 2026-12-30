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
ArrayEncode_Int32_1B/n=10                   1.699k ±  2%       1.709k ± 3%       ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=100                  3.275k ±  1%       3.277k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                 21.92k ±  0%       21.91k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                   1.740k ±  1%       1.753k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                  3.930k ±  0%       3.928k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000                 28.43k ±  1%       28.48k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=10                 2.052k ±  1%       2.049k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100                7.045k ±  0%       7.050k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=1000               59.50k ±  0%       59.45k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=10                   1.698k ±  3%       1.711k ± 3%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                  3.269k ±  0%       3.270k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                 21.91k ±  0%       21.91k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=10                   1.730k ±  2%       1.754k ± 1%       ~ (p=0.026 n=6)
ArrayEncode_Int64_2B/n=100                  3.918k ±  0%       3.930k ± 0%       ~ (p=0.026 n=6)
ArrayEncode_Int64_2B/n=1000                 28.38k ±  0%       28.42k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10                 2.508k ±  1%       2.502k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%       11.25k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%       101.2k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=10                   3.139k ±  2%       3.168k ± 3%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=100                  5.522k ±  1%       5.531k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=1000                 35.22k ±  0%       35.17k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10                   3.213k ±  2%       3.183k ± 1%       ~ (p=0.368 n=6)
ArrayDecode_Int32_2B/n=100                  8.533k ±  1%       8.564k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=1000                 71.05k ±  0%       71.03k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                 3.457k ±  1%       3.478k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=100                12.10k ±  1%       12.11k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%       111.5k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=10                   2.951k ±  1%       2.929k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=100                  5.496k ±  1%       5.532k ± 1%       ~ (p=0.015 n=6)
ArrayDecode_Int64_1B/n=1000                 34.70k ±  0%       34.64k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=10                   3.353k ±  1%       3.348k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=100                  8.721k ±  0%       8.716k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000                 73.44k ±  0%       73.20k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_Wide/n=10                 4.313k ±  1%       4.320k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.60k ±  0%       20.59k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000               196.5k ±  0%       196.6k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                    2.656k ±  1%       2.662k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                   4.461k ±  1%       4.451k ± 1%       ~ (p=0.665 n=6)
ArrayDecode_Float32/n=1000                  26.40k ±  0%       26.29k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=10                    2.764k ±  2%       2.767k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100                   4.827k ±  1%       4.805k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=1000                  29.02k ±  0%       29.10k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Bool/n=10                       2.959k ±  2%       2.948k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                      6.838k ±  0%       6.817k ± 0%       ~ (p=0.026 n=6)
ArrayDecode_Bool/n=1000                     48.87k ±  1%       48.96k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_String/n=10                     4.693k ±  3%       4.671k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=100                    20.13k ±  1%       20.16k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_String/n=1000                   183.5k ±  1%       183.6k ± 1%       ~ (p=0.818 n=6)
UnionMapEncode/long                         3.077k ±  6%       3.138k ± 7%       ~ (p=0.485 n=6)
UnionMapEncode/string                       2.731k ±  8%       2.758k ± 8%       ~ (p=0.699 n=6)
TypeConvertersDecode/hit                     577.0 ±  2%        581.3 ± 3%       ~ (p=0.485 n=6)
TypeConvertersDecode/miss                    428.9 ± 15%        429.0 ± 0%       ~ (p=0.641 n=6)
GenericDecodeWithConverter                  5.108k ±  1%       5.140k ± 1%       ~ (p=0.065 n=6)
NullableUnionConverterDecode/ptr            2.804k ±  3%       2.785k ± 1%       ~ (p=0.065 n=6)
NullableUnionConverterDecode/slice          2.754k ±  2%       2.716k ± 0%       ~ (p=0.026 n=6)
EmbeddedValDecode                           1.341k ±  2%       1.342k ± 2%       ~ (p=0.937 n=6)
EmbeddedPtrDecode                           1.364k ±  3%       1.354k ± 2%       ~ (p=0.485 n=6)
EmbeddedValEncode                           1.260k ±  6%       1.292k ± 5%       ~ (p=0.699 n=6)
EmbeddedPtrEncode                           1.263k ±  6%       1.261k ± 2%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/10             5.113k ±  3%       5.109k ± 2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%       36.89k ± 0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000           359.0k ±  0%       358.5k ± 0%       ~ (p=0.026 n=6)
EnumEncode/symbols=3/index=0                1.193k ±  5%       1.199k ± 3%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2                1.228k ±  7%       1.281k ± 6%       ~ (p=0.169 n=6)
EnumEncode/symbols=100/index=0              1.168k ±  8%       1.203k ± 4%       ~ (p=0.699 n=6)
EnumEncode/symbols=100/index=99             5.439k ±  2%       5.476k ± 1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10                 19.89k ±  5%       19.95k ± 1%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100                173.7k ±  5%       173.9k ± 1%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/1000               2.128M ±  3%       2.164M ± 3%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                   9.355k ±  6%       9.355k ± 0%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/100                  69.17k ±  0%       69.25k ± 1%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000                 758.9k ±  1%       756.3k ± 1%       ~ (p=0.589 n=6)
MapTimeKeyEncode/10                         12.18k ±  2%       12.02k ± 4%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                        94.92k ±  0%       94.90k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                       948.3k ±  0%       947.7k ± 1%       ~ (p=0.937 n=6)
SuperheroDecode                             3.983k ±  1%       3.981k ± 0%       ~ (p=1.000 n=6)
SuperheroEncode                             3.247k ±  1%       3.276k ± 1%       ~ (p=0.026 n=6)
PartialSuperheroDecode                      1.699k ±  1%       1.699k ± 2%       ~ (p=0.818 n=6)
SuperheroGenericDecode                      41.75k ±  1%       41.72k ± 0%       ~ (p=0.699 n=6)
SuperheroReadNext                           15.60k ±  4%       15.58k ± 5%       ~ (p=1.000 n=6)
SuperheroGenericEncode                      30.73k ±  2%       30.72k ± 2%       ~ (p=0.818 n=6)
SuperheroWriteFlush                         2.837k ±  1%       2.847k ± 1%       ~ (p=0.089 n=6)
MapDecode/n=10                              42.17k ±  0%       42.28k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=50                              182.5k ±  1%       181.4k ± 1%       ~ (p=0.180 n=6)
MapDecode/n=200                             814.2k ±  1%       813.7k ± 0%       ~ (p=0.699 n=6)
MapGenericDecode/n=10                       127.2k ±  1%       126.6k ± 1%       ~ (p=0.065 n=6)
MapGenericDecode/n=50                       569.4k ±  2%       572.6k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                      2.371M ±  1%       2.355M ± 1%       ~ (p=0.132 n=6)
DecodeSlabSize/128                          70.44k ±  1%       70.37k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                          66.12k ±  0%       66.13k ± 1%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                         65.38k ±  1%       65.35k ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/4096                         65.23k ±  1%       64.93k ± 1%       ~ (p=0.394 n=6)
EncodeWriteBufSize/128                      50.01k ±  0%       50.05k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/512                      49.59k ±  0%       49.60k ± 0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/1024                     49.56k ±  0%       49.60k ± 0%       ~ (p=0.026 n=6)
EncodeWriteBufSize/4096                     49.54k ±  0%       49.56k ± 0%       ~ (p=0.485 n=6)
DecodeReadBufSize/128                       78.32k ±  0%       78.12k ± 0%       ~ (p=0.132 n=6)
DecodeReadBufSize/512                       69.67k ±  1%       70.01k ± 1%       ~ (p=0.026 n=6)
DecodeReadBufSize/1024                      68.93k ±  1%       68.68k ± 0%       ~ (p=0.093 n=6)
DecodeReadBufSize/4096                      68.61k ±  1%       68.26k ± 1%       ~ (p=0.485 n=6)
NullableUnionPtrDecode                       992.3 ±  3%        992.0 ± 2%       ~ (p=0.855 n=6)
NullableUnionSliceDecode                    1.133k ±  2%       1.133k ± 3%       ~ (p=0.970 n=6)
SkipUnionRecordDecode                       1.643k ±  2%       1.642k ± 2%       ~ (p=1.000 n=6)
SkipRecursiveUnionDecode                    5.223k ±  1%       5.224k ± 1%       ~ (p=0.818 n=6)
RecursiveRecordDecode                       75.51k ±  3%       76.13k ± 2%       ~ (p=0.699 n=6)
RecursiveArrayDecode                        244.2k ±  1%       245.4k ± 1%       ~ (p=0.589 n=6)
ResolvedRecordDecode                        1.860k ±  1%       1.882k ± 1%       ~ (p=0.485 n=6)
RecursiveReadNext                           2.443M ±  6%       2.457M ± 4%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array                 2.597M ±  1%       2.599M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%       83.30M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                        85.78M ±  0%       85.65M ± 0%       ~ (p=0.065 n=6)
UnionConverterEncoderBuild/2                84.94k ±  3%       86.39k ± 3%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/32               88.80k ±  1%       88.41k ± 1%       ~ (p=0.240 n=6)
UnionGenericDecode                          16.91k ±  2%       16.79k ± 1%       ~ (p=0.394 n=6)
UnionGenericEncode                          10.35k ±  1%       10.32k ± 2%       ~ (p=0.589 n=6)
UnionMapStructDecode                        13.59k ±  2%       13.58k ± 1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered        3.958k ±  3%       3.946k ± 1%       ~ (p=0.485 n=6)
UnionResolvedStructDecode/unregistered      12.71k ±  2%       12.79k ± 1%       ~ (p=0.180 n=6)
CodecBuildDisableCaching                    50.87k ±  2%       50.14k ± 1%       ~ (p=0.180 n=6)
SchemaParse                                 543.3k ±  3%       543.8k ± 1%       ~ (p=0.937 n=6)
geomean                                     19.82k             19.84k       +0.14%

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
ArrayDecode_Int32_1B/n=1000                847.0 ±  0%       846.0 ±  0%       ~ (p=0.054 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                878.0 ±  0%       878.0 ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              902.5 ±  0%       903.0 ±  0%       ~ (p=0.729 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                886.0 ±  1%       884.0 ±  0%       ~ (p=0.022 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                957.0 ±  1%       956.0 ±  1%       ~ (p=0.381 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.085Ki ±  3%     1.094Ki ±  7%       ~ (p=0.470 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 844.0 ±  0%       843.0 ±  0%       ~ (p=0.045 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 887.0 ±  3%       886.5 ±  0%       ~ (p=0.563 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.5 ±  1%       824.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.800Ki ±  1%     1.800Ki ±  0%       ~ (p=0.424 n=6)
ArrayDecode_String/n=1000                9.844Ki ±  1%     9.844Ki ±  2%       ~ (p=1.000 n=6)
UnionMapEncode/long                        3.000 ± 33%       3.000 ± 33%       ~ (p=0.545 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       416.0 ±  0%       ~ (p=0.061 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ± 17%       6.000 ±  0%       ~ (p=0.455 n=6)
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ±  0%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            74.00 ±  1%       73.00 ±  1%       ~ (p=0.242 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.390Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                648.0 ±  0%       649.5 ±  0%       ~ (p=0.067 n=6)
MapTextUnmarshalerDecode/100             4.884Ki ±  0%     4.881Ki ±  0%       ~ (p=0.229 n=6)
MapTextUnmarshalerDecode/1000            97.00Ki ±  0%     96.72Ki ±  0%       ~ (p=0.063 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  0%     16.36Ki ±  2%       ~ (p=0.455 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.530Ki ±  0%     2.531Ki ±  0%       ~ (p=0.210 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  3%     35.61Ki ±  3%       ~ (p=0.242 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     11.00 ±  9%       10.00 ± 10%       ~ (p=0.242 n=6)
SuperheroGenericDecode                   2.022Ki ±  0%     2.024Ki ±  0%       ~ (p=0.615 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=0.576 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.747Ki ±  0%     2.750Ki ±  0%       ~ (p=0.177 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.25Ki ±  0%       ~ (p=0.597 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.792Ki ±  0%     7.789Ki ±  0%       ~ (p=0.736 n=6)
MapGenericDecode/n=50                    34.12Ki ±  0%     34.16Ki ±  0%       ~ (p=0.671 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.5Ki ±  0%       ~ (p=0.364 n=6)
DecodeSlabSize/128                       3.207Ki ±  0%     3.204Ki ±  0%       ~ (p=0.452 n=6)
DecodeSlabSize/512                       2.703Ki ±  0%     2.704Ki ±  0%       ~ (p=0.381 n=6)
DecodeSlabSize/1024                      2.636Ki ±  0%     2.635Ki ±  0%       ~ (p=0.695 n=6)
DecodeSlabSize/4096                      2.636Ki ±  1%     2.633Ki ±  1%       ~ (p=0.686 n=6)
EncodeWriteBufSize/128                     91.00 ±  8%       90.50 ±  3%       ~ (p=0.790 n=6)
EncodeWriteBufSize/512                     73.00 ±  5%       73.50 ± 17%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    68.50 ±  4%       70.00 ± 10%       ~ (p=0.177 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       18.00 ± 11%       ~ (p=0.273 n=6)
DecodeReadBufSize/128                    4.158Ki ±  0%     4.159Ki ±  0%       ~ (p=0.777 n=6)
DecodeReadBufSize/512                    3.987Ki ±  0%     3.989Ki ±  0%       ~ (p=0.106 n=6)
DecodeReadBufSize/1024                   4.391Ki ±  0%     4.391Ki ±  0%       ~ (p=0.998 n=6)
DecodeReadBufSize/4096                   7.358Ki ±  0%     7.360Ki ±  0%       ~ (p=0.617 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.273 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.074 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.080 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.437 n=6)
UnionConverterEncoderBuild/2             8.077Ki ±  1%     8.075Ki ±  0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32            8.235Ki ±  1%     8.231Ki ±  1%       ~ (p=0.937 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.254Ki ±  0%       ~ (p=0.405 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.991 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     901.5 ±  0%       901.5 ±  0%       ~ (p=0.708 n=6)
CodecBuildDisableCaching                 3.786Ki ±  0%     3.785Ki ±  0%       ~ (p=0.565 n=6)
SchemaParse                              39.94Ki ±  0%     39.94Ki ±  0%       ~ (p=0.911 n=6)
geomean                                                ²                  -0.04%               ²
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
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%       ~ (p=0.545 n=6)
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
LargeBlockDecode/record_array             52.50 ± 3%      52.50 ± 3%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.080 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.437 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.505M ± 1%       1.509M ± 1%       ~ (p=0.240 n=6)
ZstdEncodeDecodeLowEntropyLong        104.6k ± 2%       104.3k ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeHighEntropyLong       68.29k ± 3%       67.77k ± 3%       ~ (p=0.485 n=6)
geomean                               220.7k            220.1k       -0.24%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    38.11Ki ± 6%   36.98Ki ± 3%       ~ (p=0.173 n=6)
ZstdEncodeDecodeHighEntropyLong   36.68Ki ± 5%   36.58Ki ± 1%       ~ (p=0.582 n=6)
geomean                           61.73Ki        61.05Ki       -1.09%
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
Crc64/64KB             853.3k ± 0%       853.2k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.626 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.900 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.143 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
geomean                70.46k            70.46k       -0.00%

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
EncodeSmall              1.032k ± 0%       1.032k ± 3%       ~ (p=0.729 n=6)
EncodeRecord             1.306k ± 2%       1.294k ± 4%       ~ (p=0.180 n=6)
AppendEncodeSmall         865.6 ± 3%        865.4 ± 0%       ~ (p=0.695 n=6)
AppendEncodeRecord       1.106k ± 2%       1.106k ± 0%       ~ (p=0.416 n=6)
geomean                  1.066k            1.063k       -0.25%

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
