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
ArrayEncode_Int32_1B/n=10                    1.670k ± 1%       1.664k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=100                   3.275k ± 0%       3.271k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=1000                  21.89k ± 0%       21.85k ± 0%       ~ (p=0.041 n=6)
ArrayEncode_Int32_2B/n=10                    1.725k ± 2%       1.740k ± 1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=100                   3.918k ± 0%       3.925k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=1000                  28.38k ± 0%       28.40k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10                  2.057k ± 0%       2.059k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100                 7.048k ± 0%       7.048k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=1000                59.42k ± 0%       59.47k ± 0%       ~ (p=0.288 n=6)
ArrayEncode_Int64_1B/n=10                    1.695k ± 2%       1.694k ± 3%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=100                   3.276k ± 0%       3.260k ± 0%       ~ (p=0.009 n=6)
ArrayEncode_Int64_1B/n=1000                  21.91k ± 0%       21.87k ± 0%       ~ (p=0.026 n=6)
ArrayEncode_Int64_2B/n=10                    1.727k ± 2%       1.731k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=100                   3.924k ± 1%       3.929k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=1000                  28.35k ± 0%       28.39k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=10                  2.498k ± 1%       2.494k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%       11.25k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%       101.1k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                    3.071k ± 2%       3.089k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=100                   5.518k ± 1%       5.540k ± 1%       ~ (p=0.026 n=6)
ArrayDecode_Int32_1B/n=1000                  35.17k ± 0%       35.17k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                    3.188k ± 1%       3.175k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=100                   8.533k ± 0%       8.544k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=1000                  70.86k ± 1%       71.04k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                  3.456k ± 1%       3.451k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 1%       12.12k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=1000                111.4k ± 0%       111.4k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=10                    2.936k ± 1%       2.929k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                   5.534k ± 0%       5.516k ± 0%       ~ (p=0.015 n=6)
ArrayDecode_Int64_1B/n=1000                  34.62k ± 1%       34.67k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int64_2B/n=10                    3.349k ± 1%       3.343k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                   8.723k ± 0%       8.704k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                  73.36k ± 0%       73.34k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                  4.291k ± 1%       4.284k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%       20.63k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000                196.4k ± 0%       196.0k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                     2.653k ± 2%       2.649k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                    4.465k ± 1%       4.466k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000                   26.35k ± 1%       26.37k ± 1%       ~ (p=0.368 n=6)
ArrayDecode_Float64/n=10                     2.739k ± 1%       2.752k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=100                    4.796k ± 1%       4.816k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Float64/n=1000                   29.01k ± 0%       29.00k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=10                        2.926k ± 1%       2.927k ± 1%       ~ (p=0.729 n=6)
ArrayDecode_Bool/n=100                       6.806k ± 1%       6.831k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=1000                      48.91k ± 1%       48.79k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                      4.643k ± 1%       4.647k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100                     20.15k ± 0%       20.15k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                    182.6k ± 1%       183.0k ± 1%       ~ (p=0.589 n=6)
UnionMapEncode/long                          2.991k ± 3%       2.953k ± 7%       ~ (p=0.485 n=6)
UnionMapEncode/string                        2.709k ± 2%       2.637k ± 3%       ~ (p=0.093 n=6)
TypeConvertersDecode/hit                      570.5 ± 1%        573.5 ± 1%       ~ (p=0.132 n=6)
TypeConvertersDecode/miss                     428.4 ± 0%        428.9 ± 0%       ~ (p=0.351 n=6)
GenericDecodeWithConverter                   5.090k ± 1%       5.071k ± 0%       ~ (p=0.132 n=6)
NullableUnionConverterDecode/ptr             2.768k ± 0%       2.777k ± 0%       ~ (p=0.126 n=6)
NullableUnionConverterDecode/slice           2.705k ± 2%       2.702k ± 2%       ~ (p=0.937 n=6)
EmbeddedValDecode                            1.337k ± 2%       1.337k ± 2%       ~ (p=0.732 n=6)
EmbeddedPtrDecode                            1.346k ± 2%       1.347k ± 2%       ~ (p=0.253 n=6)
EmbeddedValEncode                            1.261k ± 5%       1.244k ± 7%       ~ (p=0.937 n=6)
EmbeddedPtrEncode                            1.234k ± 2%       1.246k ± 5%       ~ (p=0.387 n=6)
EnumArrayTextMarshalerEncode/10              5.086k ± 1%       5.068k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100             36.87k ± 0%       36.89k ± 0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000            358.0k ± 0%       358.2k ± 0%       ~ (p=0.026 n=6)
EnumEncode/symbols=3/index=0                 1.143k ± 5%       1.186k ± 5%       ~ (p=0.193 n=6)
EnumEncode/symbols=3/index=2                 1.224k ± 5%       1.225k ± 7%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0               1.137k ± 2%       1.139k ± 9%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99              5.386k ± 0%       5.396k ± 2%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/10                  19.75k ± 4%       19.89k ± 3%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/100                 173.3k ± 3%       173.4k ± 3%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/1000                2.170M ± 4%       2.132M ± 3%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                    9.377k ± 1%       9.303k ± 3%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/100                   69.03k ± 0%       69.02k ± 0%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000                  755.2k ± 0%       756.2k ± 1%       ~ (p=0.310 n=6)
MapTimeKeyEncode/10                          12.01k ± 2%       11.99k ± 1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                         94.78k ± 0%       94.81k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                        944.1k ± 0%       944.9k ± 0%       ~ (p=0.310 n=6)
SuperheroDecode                              3.947k ± 1%       3.926k ± 1%       ~ (p=0.093 n=6)
SuperheroEncode                              3.250k ± 1%       3.262k ± 1%       ~ (p=0.394 n=6)
PartialSuperheroDecode                       1.692k ± 1%       1.703k ± 1%       ~ (p=0.621 n=6)
SuperheroGenericDecode                       41.34k ± 2%       40.86k ± 1%       ~ (p=0.132 n=6)
SuperheroReadNext                            15.31k ± 2%       15.35k ± 2%       ~ (p=0.937 n=6)
SuperheroGenericEncode                       30.63k ± 1%       30.77k ± 1%       ~ (p=0.485 n=6)
SuperheroWriteFlush                          2.839k ± 0%       2.845k ± 1%       ~ (p=0.937 n=6)
MapDecode/n=10                               41.83k ± 1%       41.65k ± 1%       ~ (p=0.240 n=6)
MapDecode/n=50                               182.1k ± 1%       182.8k ± 1%       ~ (p=0.485 n=6)
MapDecode/n=200                              812.1k ± 1%       809.7k ± 1%       ~ (p=0.589 n=6)
MapGenericDecode/n=10                        125.7k ± 1%       126.0k ± 1%       ~ (p=0.937 n=6)
MapGenericDecode/n=50                        574.8k ± 1%       573.1k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=200                       2.359M ± 1%       2.354M ± 1%       ~ (p=0.699 n=6)
DecodeSlabSize/128                           69.86k ± 1%       70.09k ± 1%       ~ (p=0.310 n=6)
DecodeSlabSize/512                           65.58k ± 0%       65.64k ± 0%       ~ (p=0.699 n=6)
DecodeSlabSize/1024                          64.93k ± 1%       65.04k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                          64.62k ± 0%       64.67k ± 1%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                       49.74k ± 0%       49.81k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/512                       49.45k ± 0%       49.45k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/1024                      49.42k ± 0%       49.44k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                      49.39k ± 0%       49.41k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/128                        77.71k ± 0%       77.61k ± 0%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                        69.42k ± 0%       69.58k ± 1%       ~ (p=0.589 n=6)
DecodeReadBufSize/1024                       68.06k ± 1%       68.23k ± 1%       ~ (p=0.240 n=6)
DecodeReadBufSize/4096                       68.24k ± 0%       68.12k ± 0%       ~ (p=0.589 n=6)
NullableUnionPtrDecode                        967.3 ± 2%        991.3 ± 2%       ~ (p=0.201 n=6)
NullableUnionSliceDecode                     1.129k ± 2%       1.122k ± 1%       ~ (p=0.699 n=6)
SkipUnionRecordDecode                        1.614k ± 3%       1.637k ± 1%       ~ (p=0.959 n=6)
SkipRecursiveUnionDecode                     5.215k ± 0%       5.217k ± 1%       ~ (p=0.394 n=6)
RecursiveRecordDecode                        75.75k ± 2%       75.14k ± 1%       ~ (p=0.180 n=6)
RecursiveArrayDecode                         244.0k ± 1%       243.4k ± 0%       ~ (p=0.065 n=6)
ResolvedRecordDecode                         1.882k ± 1%       1.882k ± 1%       ~ (p=0.732 n=6)
RecursiveReadNext                            2.472M ± 5%       2.482M ± 4%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array                  2.596M ± 0%       2.598M ± 1%       ~ (p=0.485 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array               83.35M ± 0%       83.32M ± 0%       ~ (p=0.394 n=6)
LargeBlockDecode/map                         85.66M ± 0%       85.76M ± 0%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                 85.27k ± 2%       85.05k ± 2%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/32                86.30k ± 2%       86.20k ± 2%       ~ (p=0.937 n=6)
UnionGenericDecode                           16.72k ± 1%       16.67k ± 0%       ~ (p=0.589 n=6)
UnionGenericEncode                           10.29k ± 2%       10.18k ± 3%       ~ (p=0.818 n=6)
UnionMapStructDecode                         13.55k ± 2%       13.48k ± 2%       ~ (p=0.310 n=6)
UnionResolvedStructDecode/registered         3.884k ± 1%       3.861k ± 1%       ~ (p=0.026 n=6)
UnionResolvedStructDecode/unregistered       12.61k ± 1%       12.62k ± 1%       ~ (p=0.937 n=6)
CodecBuildDisableCaching                     50.06k ± 2%       50.85k ± 2%       ~ (p=0.015 n=6)
SchemaParse                                  540.1k ± 1%       539.2k ± 1%       ~ (p=0.818 n=6)
geomean                                      19.72k            19.72k       +0.01%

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
ArrayDecode_Int32_1B/n=1000                837.0 ±  0%       836.5 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.0 ±  0%       861.0 ±  0%       ~ (p=0.600 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.0 ±  0%       878.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.5 ±  0%       865.0 ±  0%       ~ (p=0.727 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                918.5 ±  0%       918.5 ±  0%       ~ (p=0.734 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.010Ki ±  4%     1.012Ki ±  3%       ~ (p=0.413 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 833.5 ±  0%       834.5 ±  0%       ~ (p=0.610 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 863.5 ±  0%       865.0 ±  0%       ~ (p=0.353 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=0.545 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.598Ki ±  0%     9.603Ki ±  0%       ~ (p=1.000 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  3%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.358Ki ±  0%     4.361Ki ±  0%       ~ (p=0.219 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.0 ±  0%       645.0 ±  0%       ~ (p=0.275 n=6)
MapTextUnmarshalerDecode/100             4.892Ki ±  0%     4.887Ki ±  0%       ~ (p=0.846 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.82Ki ±  0%       ~ (p=0.045 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.58Ki ±  1%     15.64Ki ±  1%       ~ (p=0.545 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.510Ki ±  0%     2.511Ki ±  0%       ~ (p=0.593 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  2%     31.82Ki ±  1%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  0%       51.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.011Ki ±  0%     2.011Ki ±  0%       ~ (p=1.000 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.739Ki ±  0%     2.740Ki ±  0%       ~ (p=0.314 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.368 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=0.706 n=6)
MapGenericDecode/n=10                    7.768Ki ±  0%     7.769Ki ±  0%       ~ (p=0.465 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.697 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.455 n=6)
DecodeSlabSize/128                       3.185Ki ±  0%     3.183Ki ±  0%       ~ (p=0.011 n=6)
DecodeSlabSize/512                       2.683Ki ±  0%     2.684Ki ±  0%       ~ (p=0.519 n=6)
DecodeSlabSize/1024                      2.614Ki ±  0%     2.618Ki ±  0%       ~ (p=0.113 n=6)
DecodeSlabSize/4096                      2.617Ki ±  1%     2.621Ki ±  0%       ~ (p=0.236 n=6)
EncodeWriteBufSize/128                     68.00 ±  1%       68.00 ±  4%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     55.00 ±  5%       54.00 ±  2%       ~ (p=0.448 n=6)
EncodeWriteBufSize/1024                    51.00 ± 10%       51.50 ±  3%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    13.00 ±  0%       13.00 ±  8%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.134Ki ±  0%     4.135Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.967Ki ±  0%       ~ (p=0.210 n=6)
DecodeReadBufSize/1024                   4.370Ki ±  0%     4.371Ki ±  0%       ~ (p=0.524 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       3.000 ± 33%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.450 n=6)
ResolvedRecordDecode                       4.000 ± 25%       3.500 ± 14%       ~ (p=0.545 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.184 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.535 n=6)
UnionConverterEncoderBuild/2             8.047Ki ±  0%     8.029Ki ±  1%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32            8.184Ki ±  1%     8.160Ki ±  1%       ~ (p=0.240 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  4%       ~ (p=0.455 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.0 ±  0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     899.5 ±  0%       899.5 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=0.589 n=6)
SchemaParse                              39.93Ki ±  0%     39.95Ki ±  0%       ~ (p=0.084 n=6)
geomean                                                ²                  +0.03%               ²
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
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 1%      123.0 ± 1%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 3%      53.00 ± 4%       ~ (p=0.675 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.535 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      201.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.512M ± 1%       1.508M ± 2%       ~ (p=0.485 n=6)
ZstdEncodeDecodeLowEntropyLong        104.1k ± 1%       103.7k ± 1%       ~ (p=0.240 n=6)
ZstdEncodeDecodeHighEntropyLong       67.47k ± 1%       66.92k ± 2%       ~ (p=0.132 n=6)
geomean                               219.8k            218.7k       -0.48%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    29.84Ki ± 6%   29.92Ki ± 6%       ~ (p=0.673 n=6)
ZstdEncodeDecodeHighEntropyLong   35.64Ki ± 2%   35.34Ki ± 1%       ~ (p=0.329 n=6)
geomean                           50.74Ki        50.64Ki       -0.20%
¹ all samples are equal

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
DeflateEncode                     4.000 ± 0%   4.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.884        2.884       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.589 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.426 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.097 n=6)
Sum/BigEndian          53.36k ± 0%       53.35k ± 0%       ~ (p=0.065 n=6)
Sum/LittleEndian       53.36k ± 0%       53.33k ± 0%       ~ (p=0.063 n=6)
geomean                70.45k            70.44k       -0.02%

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
