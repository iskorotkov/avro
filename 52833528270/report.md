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
ArrayEncode_Int32_1B/n=10                   1.676k ±  2%       1.680k ± 3%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=100                  3.271k ±  0%       3.273k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                 21.91k ±  0%       21.87k ± 1%       ~ (p=0.093 n=6)
ArrayEncode_Int32_2B/n=10                   1.726k ±  2%       1.731k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=100                  3.923k ±  1%       3.925k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000                 28.37k ±  0%       28.39k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=10                 2.051k ±  1%       2.051k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=100                7.037k ±  0%       7.044k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=1000               59.47k ±  0%       59.48k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10                   1.696k ±  3%       1.702k ± 4%       ~ (p=0.784 n=6)
ArrayEncode_Int64_1B/n=100                  3.269k ±  1%       3.260k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=1000                 21.85k ±  1%       21.88k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=10                   1.732k ±  1%       1.731k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=100                  3.921k ±  0%       3.926k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=1000                 28.38k ±  0%       28.37k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10                 2.496k ±  1%       2.494k ± 1%       ~ (p=0.667 n=6)
ArrayEncode_Int64_Wide/n=100                11.27k ±  0%       11.25k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%       101.1k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                   3.115k ±  1%       3.121k ± 2%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=100                  5.537k ±  0%       5.515k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Int32_1B/n=1000                 35.19k ±  0%       35.15k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=10                   3.182k ±  1%       3.187k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=100                  8.547k ±  0%       8.529k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 71.07k ±  0%       71.05k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                 3.467k ±  1%       3.470k ± 1%       ~ (p=0.455 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  1%       12.12k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000               111.6k ±  0%       111.5k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=10                   2.950k ±  1%       2.922k ± 2%       ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=100                  5.529k ±  1%       5.540k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=1000                 34.61k ±  1%       34.60k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10                   3.367k ±  1%       3.365k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                  8.725k ±  1%       8.701k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_2B/n=1000                 73.22k ±  0%       73.40k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10                 4.317k ±  1%       4.298k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.63k ±  0%       20.60k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=1000               196.0k ±  0%       196.5k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=10                    2.654k ±  1%       2.652k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                   4.476k ±  1%       4.475k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=1000                  26.36k ±  1%       26.34k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                    2.758k ±  1%       2.776k ± 3%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100                   4.809k ±  1%       4.807k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                  29.02k ±  1%       29.09k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_Bool/n=10                       2.938k ±  1%       2.945k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                      6.826k ±  1%       6.799k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                     48.94k ±  0%       49.00k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=10                     4.683k ±  1%       4.655k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_String/n=100                    20.08k ±  0%       20.07k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                   183.1k ±  1%       182.9k ± 1%       ~ (p=0.699 n=6)
UnionMapEncode/long                         3.058k ± 14%       3.057k ± 5%       ~ (p=0.699 n=6)
UnionMapEncode/string                       2.745k ±  7%       2.760k ± 4%       ~ (p=0.818 n=6)
TypeConvertersDecode/hit                     576.9 ±  1%        584.7 ± 2%       ~ (p=0.087 n=6)
TypeConvertersDecode/miss                    429.0 ±  0%        429.0 ± 0%       ~ (p=0.857 n=6)
GenericDecodeWithConverter                  5.128k ±  2%       5.130k ± 1%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr            2.782k ±  1%       2.789k ± 3%       ~ (p=0.310 n=6)
NullableUnionConverterDecode/slice          2.711k ±  1%       2.725k ± 3%       ~ (p=0.619 n=6)
EmbeddedValDecode                           1.353k ±  1%       1.341k ± 2%       ~ (p=0.160 n=6)
EmbeddedPtrDecode                           1.374k ±  2%       1.363k ± 1%       ~ (p=0.554 n=6)
EmbeddedValEncode                           1.296k ±  5%       1.354k ± 9%       ~ (p=0.240 n=6)
EmbeddedPtrEncode                           1.264k ±  8%       1.262k ± 5%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/10             5.137k ±  3%       5.123k ± 2%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%       36.94k ± 0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000           358.9k ±  0%       358.8k ± 0%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                1.196k ±  5%       1.183k ± 6%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2                1.230k ±  5%       1.237k ± 7%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=0              1.134k ±  8%       1.154k ± 5%       ~ (p=0.132 n=6)
EnumEncode/symbols=100/index=99             5.415k ±  0%       5.431k ± 1%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/10                 20.06k ±  2%       19.83k ± 1%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100                173.7k ±  2%       173.8k ± 3%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000               2.153M ±  3%       2.167M ± 4%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/10                   9.401k ±  2%       9.340k ± 1%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.20k ±  1%       69.10k ± 0%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/1000                 757.8k ±  0%       757.6k ± 0%       ~ (p=0.485 n=6)
MapTimeKeyEncode/10                         12.08k ±  2%       12.03k ± 2%       ~ (p=0.041 n=6)
MapTimeKeyEncode/100                        94.91k ±  0%       94.82k ± 0%       ~ (p=0.240 n=6)
MapTimeKeyEncode/1000                       947.1k ±  0%       946.6k ± 0%       ~ (p=0.485 n=6)
SuperheroDecode                             3.980k ±  0%       3.968k ± 1%       ~ (p=0.558 n=6)
SuperheroEncode                             3.287k ±  2%       3.273k ± 1%       ~ (p=0.418 n=6)
PartialSuperheroDecode                      1.713k ±  2%       1.711k ± 3%       ~ (p=0.937 n=6)
SuperheroGenericDecode                      41.68k ±  1%       41.31k ± 1%       ~ (p=0.394 n=6)
SuperheroReadNext                           15.66k ±  3%       15.73k ± 7%       ~ (p=0.699 n=6)
SuperheroGenericEncode                      30.62k ±  3%       30.64k ± 1%       ~ (p=0.937 n=6)
SuperheroWriteFlush                         2.863k ±  1%       2.859k ± 0%       ~ (p=0.132 n=6)
MapDecode/n=10                              42.14k ±  1%       42.31k ± 1%       ~ (p=0.310 n=6)
MapDecode/n=50                              181.9k ±  1%       182.3k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=200                             815.4k ±  1%       813.9k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=10                       127.3k ±  1%       126.8k ± 2%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                       573.1k ±  1%       575.0k ± 2%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                      2.369M ±  0%       2.354M ± 1%       ~ (p=0.015 n=6)
DecodeSlabSize/128                          70.47k ±  5%       70.29k ± 1%       ~ (p=0.394 n=6)
DecodeSlabSize/512                          65.82k ±  1%       66.01k ± 1%       ~ (p=0.180 n=6)
DecodeSlabSize/1024                         65.46k ±  1%       65.54k ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/4096                         65.02k ±  0%       64.82k ± 1%       ~ (p=0.310 n=6)
EncodeWriteBufSize/128                      49.87k ±  0%       49.96k ± 0%       ~ (p=0.180 n=6)
EncodeWriteBufSize/512                      49.60k ±  1%       49.60k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                     49.56k ±  0%       49.57k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                     49.54k ±  0%       49.52k ± 0%       ~ (p=0.310 n=6)
DecodeReadBufSize/128                       78.09k ±  1%       77.98k ± 0%       ~ (p=0.699 n=6)
DecodeReadBufSize/512                       69.90k ±  1%       69.60k ± 1%       ~ (p=0.132 n=6)
DecodeReadBufSize/1024                      68.31k ±  0%       68.40k ± 1%       ~ (p=0.394 n=6)
DecodeReadBufSize/4096                      68.60k ±  1%       68.22k ± 0%       ~ (p=0.132 n=6)
NullableUnionPtrDecode                       992.3 ±  2%        980.1 ± 1%       ~ (p=0.924 n=6)
NullableUnionSliceDecode                    1.123k ±  1%       1.130k ± 2%       ~ (p=0.937 n=6)
SkipUnionRecordDecode                       1.630k ±  1%       1.631k ± 1%       ~ (p=0.859 n=6)
SkipRecursiveUnionDecode                    5.208k ±  0%       5.219k ± 1%       ~ (p=0.937 n=6)
RecursiveRecordDecode                       75.48k ±  3%       75.56k ± 2%       ~ (p=0.937 n=6)
RecursiveArrayDecode                        243.6k ±  1%       243.4k ± 1%       ~ (p=0.589 n=6)
ResolvedRecordDecode                        1.882k ±  1%       1.883k ± 1%       ~ (p=0.974 n=6)
RecursiveReadNext                           2.545M ±  5%       2.410M ± 5%       ~ (p=0.015 n=6)
LargeBlockDecode/long_array                 2.595M ±  0%       2.596M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array              83.34M ±  0%       83.33M ± 0%       ~ (p=0.589 n=6)
LargeBlockDecode/map                        85.78M ±  0%       85.65M ± 0%       ~ (p=0.026 n=6)
UnionConverterEncoderBuild/2                84.27k ±  2%       84.90k ± 2%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32               88.78k ±  1%       88.20k ± 1%       ~ (p=0.093 n=6)
UnionGenericDecode                          16.97k ±  2%       16.86k ± 2%       ~ (p=0.589 n=6)
UnionGenericEncode                          10.35k ±  2%       10.31k ± 2%       ~ (p=0.818 n=6)
UnionMapStructDecode                        13.55k ±  1%       13.61k ± 1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/registered        3.943k ±  1%       3.954k ± 1%       ~ (p=0.485 n=6)
UnionResolvedStructDecode/unregistered      12.67k ±  2%       12.77k ± 2%       ~ (p=0.818 n=6)
CodecBuildDisableCaching                    51.14k ±  2%       50.75k ± 3%       ~ (p=0.937 n=6)
SchemaParse                                 550.8k ±  2%       542.7k ± 1%       ~ (p=0.240 n=6)
geomean                                     19.82k             19.81k       -0.06%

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
ArrayDecode_Int32_1B/n=1000                846.5 ±  0%       847.0 ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                878.0 ±  0%       879.5 ±  1%       ~ (p=0.286 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              901.0 ±  1%       901.5 ±  0%       ~ (p=0.985 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                884.0 ±  0%       883.5 ±  0%       ~ (p=0.894 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                953.0 ±  1%       955.5 ±  1%       ~ (p=0.411 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.082Ki ±  1%     1.085Ki ±  5%       ~ (p=0.145 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 844.0 ±  0%       843.0 ±  0%       ~ (p=0.567 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 885.0 ±  1%       885.0 ±  0%       ~ (p=0.965 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.5 ±  0%       824.0 ±  0%       ~ (p=0.545 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.827Ki ±  0%     9.811Ki ±  0%       ~ (p=0.654 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 416.0 ±  0%       415.0 ±  0%       ~ (p=0.567 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       74.00 ±  1%       ~ (p=0.242 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.393Ki ±  0%     4.387Ki ±  0%       ~ (p=0.080 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.0 ±  0%       649.0 ±  0%       ~ (p=0.706 n=6)
MapTextUnmarshalerDecode/100             4.889Ki ±  0%     4.882Ki ±  0%       ~ (p=0.139 n=6)
MapTextUnmarshalerDecode/1000            96.72Ki ±  0%     96.86Ki ±  0%       ~ (p=0.623 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  2%     16.17Ki ±  1%       ~ (p=0.121 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/100                     2.530Ki ±  0%     2.531Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    35.61Ki ±  3%     35.61Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  0%       53.00 ±  2%       ~ (p=0.455 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.50 ±  5%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.024Ki ±  0%     2.023Ki ±  0%       ~ (p=0.665 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=0.864 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.749Ki ±  0%     2.750Ki ±  0%       ~ (p=0.472 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.972 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.788Ki ±  0%     7.791Ki ±  0%       ~ (p=0.561 n=6)
MapGenericDecode/n=50                    34.12Ki ±  0%     34.12Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=0.727 n=6)
DecodeSlabSize/128                       3.208Ki ±  7%     3.203Ki ±  0%       ~ (p=0.087 n=6)
DecodeSlabSize/512                       2.704Ki ±  2%     2.703Ki ±  0%       ~ (p=0.610 n=6)
DecodeSlabSize/1024                      2.636Ki ±  2%     2.634Ki ±  0%       ~ (p=0.301 n=6)
DecodeSlabSize/4096                      2.636Ki ±  1%     2.637Ki ±  0%       ~ (p=0.697 n=6)
EncodeWriteBufSize/128                     90.50 ±  6%       91.00 ±  3%       ~ (p=0.903 n=6)
EncodeWriteBufSize/512                     73.50 ± 63%       73.00 ±  5%       ~ (p=0.457 n=6)
EncodeWriteBufSize/1024                    69.00 ±  7%       68.50 ±  4%       ~ (p=0.446 n=6)
EncodeWriteBufSize/4096                    18.00 ±  0%       18.00 ±  6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.157Ki ±  1%     4.158Ki ±  0%       ~ (p=0.939 n=6)
DecodeReadBufSize/512                    3.986Ki ±  1%     3.984Ki ±  0%       ~ (p=0.268 n=6)
DecodeReadBufSize/1024                   4.389Ki ±  0%     4.389Ki ±  0%       ~ (p=0.545 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.358Ki ±  0%       ~ (p=0.011 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.022 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.080 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.158 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.182 n=6)
UnionConverterEncoderBuild/2             8.047Ki ±  1%     8.053Ki ±  1%       ~ (p=0.985 n=6)
UnionConverterEncoderBuild/32            8.240Ki ±  1%     8.228Ki ±  0%       ~ (p=0.506 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.254Ki ±  0%       ~ (p=0.732 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered       114.0 ±  1%       114.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       901.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.786Ki ±  0%     3.785Ki ±  0%       ~ (p=0.238 n=6)
SchemaParse                              39.93Ki ±  0%     39.95Ki ±  0%       ~ (p=0.786 n=6)
geomean                                                ²                  -0.05%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt    │              head.txt               │
                                       │   allocs/op    │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±  0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±  0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±  0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±  0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±  0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±  0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±  0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±  0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ± 0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     5.000 ±  0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            57.00 ±  0%      57.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±  0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ±  0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ±  0%     3.041k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ± 15%      26.00 ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                        6.000 ± 17%      6.000 ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                       3.000 ± 33%      3.000 ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  3%      29.00 ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                     12.00 ±  8%      12.00 ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    9.000 ±  0%      9.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ±  6%      53.50 ± 5%       ~ (p=0.158 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ± 0%       ~ (p=0.182 n=6)
UnionConverterEncoderBuild/2              202.0 ±  0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             203.0 ±  0%      202.5 ± 0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ±  0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.516M ± 1%       1.507M ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 3%       105.1k ± 2%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       67.77k ± 4%       68.35k ± 5%       ~ (p=0.589 n=6)
geomean                               220.2k            221.2k       +0.44%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    36.87Ki ± 4%   37.89Ki ± 5%       ~ (p=0.160 n=6)
ZstdEncodeDecodeHighEntropyLong   36.53Ki ± 1%   36.74Ki ± 1%       ~ (p=0.143 n=6)
geomean                           60.97Ki        61.64Ki       +1.11%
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
Crc64/64KB             853.0k ± 0%       853.1k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.240 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.459 n=6)
Sum/BigEndian          53.37k ± 0%       53.36k ± 0%       ~ (p=0.011 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.240 n=6)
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
EncodeSmall              1.035k ± 0%       1.032k ± 0%       ~ (p=0.167 n=6)
EncodeRecord             1.300k ± 8%       1.298k ± 5%       ~ (p=0.900 n=6)
AppendEncodeSmall         865.1 ± 3%        865.2 ± 0%       ~ (p=0.933 n=6)
AppendEncodeRecord       1.106k ± 2%       1.106k ± 0%       ~ (p=0.195 n=6)
geomean                  1.065k            1.064k       -0.12%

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
