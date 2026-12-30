## Benchmark report

**Changes over 4%: 5 worse, 0 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +16.29% |
| `SkipUnionRecordDecode` | instructions/op | +7.13% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.44% |
| `RecursiveReadNext` | instructions/op | +10.00% |
| `SchemaParse` | instructions/op | +7.49% |

`ddf0165` (base) vs `cc14cb0` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                │
                                       │ instructions/op │ instructions/op  vs base               │
ArrayEncode_Int32_1B/n=10                    1.664k ± 3%       1.670k ± 4%        ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=100                   3.274k ± 0%       3.272k ± 1%        ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%       21.93k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10                    1.751k ± 1%       1.738k ± 1%        ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=100                   3.930k ± 0%       3.918k ± 0%        ~ (p=0.180 n=6)
ArrayEncode_Int32_2B/n=1000                  28.40k ± 0%       28.35k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=10                  2.062k ± 1%       2.055k ± 1%        ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=100                 7.049k ± 0%       7.056k ± 0%        ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=1000                59.49k ± 0%       59.37k ± 0%        ~ (p=0.093 n=6)
ArrayEncode_Int64_1B/n=10                    1.705k ± 2%       1.724k ± 3%        ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=100                   3.267k ± 1%       3.265k ± 3%        ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=1000                  21.87k ± 0%       21.91k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=10                    1.744k ± 1%       1.729k ± 1%        ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                   3.922k ± 1%       3.921k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                  28.35k ± 0%       28.37k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.498k ± 1%       2.496k ± 1%        ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                 11.28k ± 0%       11.25k ± 0%        ~ (p=0.132 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%       101.1k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                    3.149k ± 3%       3.113k ± 2%        ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=100                   5.533k ± 1%       5.526k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=1000                  35.20k ± 0%       35.22k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=10                    3.193k ± 1%       3.192k ± 1%        ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=100                   8.499k ± 0%       8.528k ± 0%        ~ (p=0.093 n=6)
ArrayDecode_Int32_2B/n=1000                  71.05k ± 0%       71.08k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                  3.461k ± 1%       3.476k ± 1%        ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 0%       12.14k ± 1%        ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=1000                111.6k ± 0%       111.5k ± 0%        ~ (p=0.026 n=6)
ArrayDecode_Int64_1B/n=10                    2.938k ± 1%       2.922k ± 1%        ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=100                   5.511k ± 1%       5.524k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=1000                  34.64k ± 0%       34.62k ± 0%        ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=10                    3.364k ± 2%       3.351k ± 1%        ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=100                   8.690k ± 1%       8.710k ± 1%        ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=1000                  73.47k ± 1%       73.38k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10                  4.322k ± 1%       4.295k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Int64_Wide/n=100                 20.60k ± 1%       20.62k ± 0%        ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=1000                196.4k ± 0%       196.4k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                     2.669k ± 1%       2.641k ± 1%        ~ (p=0.015 n=6)
ArrayDecode_Float32/n=100                    4.477k ± 1%       4.465k ± 1%        ~ (p=0.310 n=6)
ArrayDecode_Float32/n=1000                   26.41k ± 0%       26.42k ± 0%        ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                     2.749k ± 1%       2.758k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100                    4.806k ± 1%       4.811k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Float64/n=1000                   29.10k ± 0%       29.00k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Bool/n=10                        2.958k ± 2%       2.933k ± 1%        ~ (p=0.310 n=6)
ArrayDecode_Bool/n=100                       6.811k ± 1%       6.801k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Bool/n=1000                      48.96k ± 1%       48.88k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_String/n=10                      4.657k ± 2%       4.654k ± 1%        ~ (p=0.937 n=6)
ArrayDecode_String/n=100                     20.13k ± 1%       20.14k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_String/n=1000                    183.1k ± 1%       183.0k ± 1%        ~ (p=0.937 n=6)
UnionMapEncode/long                          2.962k ± 7%       3.032k ± 5%        ~ (p=0.589 n=6)
UnionMapEncode/string                        2.570k ± 8%       2.735k ± 4%        ~ (p=0.065 n=6)
TypeConvertersDecode/hit                      574.0 ± 3%        575.0 ± 1%        ~ (p=0.909 n=6)
TypeConvertersDecode/miss                     429.0 ± 0%        428.9 ± 0%        ~ (p=0.883 n=6)
GenericDecodeWithConverter                   5.078k ± 3%       5.131k ± 1%        ~ (p=0.180 n=6)
NullableUnionConverterDecode/ptr             2.783k ± 0%       2.780k ± 3%        ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice           2.717k ± 1%       2.741k ± 1%        ~ (p=0.394 n=6)
EmbeddedValDecode                            1.351k ± 1%       1.340k ± 2%        ~ (p=0.903 n=6)
EmbeddedPtrDecode                            1.362k ± 1%       1.350k ± 0%        ~ (p=0.197 n=6)
EmbeddedValEncode                            1.258k ± 2%       1.245k ± 1%        ~ (p=0.190 n=6)
EmbeddedPtrEncode                            1.249k ± 1%       1.258k ± 2%        ~ (p=0.905 n=6)
EnumArrayTextMarshalerEncode/10              5.110k ± 1%       5.115k ± 1%        ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100             36.94k ± 0%       37.00k ± 0%        ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000            358.7k ± 1%       358.4k ± 0%        ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=0                 1.226k ± 5%       1.196k ± 5%        ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=2                 1.292k ± 7%       1.253k ± 6%        ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0               1.207k ± 6%       1.158k ± 5%        ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=99              5.471k ± 1%       5.428k ± 1%        ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                  20.00k ± 1%       20.03k ± 3%        ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100                 173.2k ± 3%       174.3k ± 1%        ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/1000                2.093M ± 4%       2.134M ± 2%        ~ (p=0.180 n=6)
MapTextMarshalerEncode/10                    9.346k ± 2%       9.359k ± 3%        ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                   69.02k ± 0%       69.18k ± 1%        ~ (p=0.240 n=6)
MapTextMarshalerEncode/1000                  757.9k ± 0%       756.8k ± 1%        ~ (p=0.937 n=6)
MapTimeKeyEncode/10                          12.14k ± 2%       12.17k ± 3%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                         94.81k ± 0%       94.99k ± 0%        ~ (p=0.310 n=6)
MapTimeKeyEncode/1000                        948.3k ± 0%       945.9k ± 1%        ~ (p=0.589 n=6)
SuperheroDecode                              3.973k ± 1%       3.971k ± 1%        ~ (p=0.554 n=6)
SuperheroEncode                              3.268k ± 1%       3.259k ± 1%        ~ (p=0.818 n=6)
PartialSuperheroDecode                       1.709k ± 1%       1.696k ± 3%        ~ (p=0.937 n=6)
SuperheroGenericDecode                       41.10k ± 1%       41.64k ± 1%        ~ (p=0.041 n=6)
SuperheroReadNext                            15.38k ± 2%       17.89k ± 3%  +16.29% (p=0.002 n=6)
SuperheroGenericEncode                       30.51k ± 2%       30.76k ± 1%        ~ (p=0.485 n=6)
SuperheroWriteFlush                          2.856k ± 1%       2.839k ± 1%        ~ (p=0.589 n=6)
MapDecode/n=10                               41.93k ± 1%       42.12k ± 1%        ~ (p=0.310 n=6)
MapDecode/n=50                               182.0k ± 1%       182.5k ± 1%        ~ (p=0.485 n=6)
MapDecode/n=200                              815.1k ± 1%       813.5k ± 0%        ~ (p=0.394 n=6)
MapGenericDecode/n=10                        127.2k ± 1%       126.8k ± 1%        ~ (p=0.132 n=6)
MapGenericDecode/n=50                        575.4k ± 2%       571.8k ± 1%        ~ (p=0.180 n=6)
MapGenericDecode/n=200                       2.364M ± 1%       2.367M ± 2%        ~ (p=0.818 n=6)
DecodeSlabSize/128                           70.05k ± 1%       70.30k ± 1%        ~ (p=0.394 n=6)
DecodeSlabSize/512                           65.68k ± 1%       65.75k ± 1%        ~ (p=0.937 n=6)
DecodeSlabSize/1024                          65.55k ± 0%       65.35k ± 1%        ~ (p=0.589 n=6)
DecodeSlabSize/4096                          64.97k ± 1%       64.99k ± 0%        ~ (p=1.000 n=6)
EncodeWriteBufSize/128                       50.01k ± 0%       49.97k ± 0%        ~ (p=0.310 n=6)
EncodeWriteBufSize/512                       49.57k ± 0%       49.58k ± 0%        ~ (p=0.818 n=6)
EncodeWriteBufSize/1024                      49.56k ± 0%       49.55k ± 0%        ~ (p=0.394 n=6)
EncodeWriteBufSize/4096                      49.53k ± 0%       49.52k ± 0%        ~ (p=0.485 n=6)
DecodeReadBufSize/128                        77.99k ± 1%       77.81k ± 1%        ~ (p=0.310 n=6)
DecodeReadBufSize/512                        69.84k ± 1%       69.96k ± 1%        ~ (p=0.818 n=6)
DecodeReadBufSize/1024                       68.44k ± 1%       68.53k ± 1%        ~ (p=0.394 n=6)
DecodeReadBufSize/4096                       68.41k ± 1%       68.51k ± 0%        ~ (p=0.937 n=6)
NullableUnionPtrDecode                        979.8 ± 6%        980.1 ± 1%        ~ (p=0.844 n=6)
NullableUnionSliceDecode                     1.133k ± 2%       1.121k ± 4%        ~ (p=0.310 n=6)
SkipUnionRecordDecode                        1.629k ± 2%       1.746k ± 1%   +7.13% (p=0.002 n=6)
SkipRecursiveUnionDecode                     5.221k ± 0%       5.922k ± 0%  +13.44% (p=0.002 n=6)
RecursiveRecordDecode                        75.42k ± 2%       75.41k ± 2%        ~ (p=0.818 n=6)
RecursiveArrayDecode                         242.6k ± 0%       243.6k ± 1%        ~ (p=0.041 n=6)
ResolvedRecordDecode                         1.882k ± 1%       1.883k ± 1%        ~ (p=0.485 n=6)
RecursiveReadNext                            2.488M ± 3%       2.737M ± 7%  +10.00% (p=0.002 n=6)
LargeBlockDecode/long_array                  2.598M ± 0%       2.598M ± 1%        ~ (p=0.818 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%        ~ (p=0.132 n=6)
LargeBlockDecode/generic_array               83.35M ± 0%       83.34M ± 0%        ~ (p=0.699 n=6)
LargeBlockDecode/map                         85.63M ± 0%       85.76M ± 0%        ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2                 85.76k ± 1%       85.37k ± 2%        ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32                88.51k ± 1%       88.87k ± 1%        ~ (p=0.240 n=6)
UnionGenericDecode                           16.89k ± 1%       16.78k ± 2%        ~ (p=0.589 n=6)
UnionGenericEncode                           10.30k ± 2%       10.35k ± 2%        ~ (p=0.818 n=6)
UnionMapStructDecode                         13.59k ± 2%       13.60k ± 2%        ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered         3.927k ± 1%       3.914k ± 1%        ~ (p=0.394 n=6)
UnionResolvedStructDecode/unregistered       12.72k ± 2%       12.67k ± 1%        ~ (p=0.699 n=6)
CodecBuildDisableCaching                     50.51k ± 4%       50.09k ± 4%        ~ (p=0.394 n=6)
SchemaParse                                  541.1k ± 2%       581.6k ± 1%   +7.49% (p=0.002 n=6)
geomean                                      19.80k            19.87k        +0.38%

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
ArrayDecode_Int32_1B/n=1000                845.0 ±  0%       845.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                875.5 ±  0%       876.0 ±  1%       ~ (p=0.403 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              899.5 ±  0%       899.5 ±  0%       ~ (p=0.773 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                881.0 ±  0%       881.5 ±  0%       ~ (p=0.723 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                950.0 ±  0%       950.5 ±  0%       ~ (p=0.457 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.079Ki ±  1%     1.079Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 842.0 ±  0%       842.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 881.5 ±  0%       883.0 ±  0%       ~ (p=0.697 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.803Ki ±  2%     9.819Ki ±  1%       ~ (p=0.141 n=6)
UnionMapEncode/long                        3.000 ± 33%       3.000 ± 33%       ~ (p=1.000 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.384Ki ±  0%     4.387Ki ±  0%       ~ (p=0.697 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       647.0 ±  0%       ~ (p=0.864 n=6)
MapTextUnmarshalerDecode/100             4.889Ki ±  0%     4.895Ki ±  0%       ~ (p=0.368 n=6)
MapTextUnmarshalerDecode/1000            96.74Ki ±  0%     96.78Ki ±  0%       ~ (p=0.340 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       344.5 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.97Ki ±  2%     15.97Ki ±  1%       ~ (p=0.545 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.525Ki ±  0%     2.527Ki ±  1%       ~ (p=0.141 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  0%     34.47Ki ±  5%       ~ (p=1.000 n=6)
SuperheroDecode                            52.00 ±  2%       52.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.014Ki ±  0%     2.020Ki ±  0%       ~ (p=0.011 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.746Ki ±  0%     2.746Ki ±  0%       ~ (p=0.907 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.773 n=6)
MapDecode/n=200                          54.61Ki ±  0%     54.61Ki ±  0%       ~ (p=0.455 n=6)
MapGenericDecode/n=10                    7.783Ki ±  0%     7.779Ki ±  0%       ~ (p=0.887 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.15Ki ±  0%       ~ (p=0.595 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.202Ki ±  0%     3.202Ki ±  0%       ~ (p=0.961 n=6)
DecodeSlabSize/512                       2.699Ki ±  0%     2.699Ki ±  0%       ~ (p=0.740 n=6)
DecodeSlabSize/1024                      2.631Ki ±  0%     2.633Ki ±  0%       ~ (p=0.214 n=6)
DecodeSlabSize/4096                      2.629Ki ±  1%     2.633Ki ±  0%       ~ (p=0.861 n=6)
EncodeWriteBufSize/128                     89.00 ±  4%       88.50 ±  6%       ~ (p=0.372 n=6)
EncodeWriteBufSize/512                     71.00 ±  3%       71.50 ±  8%       ~ (p=0.565 n=6)
EncodeWriteBufSize/1024                    67.50 ±  4%       67.00 ±  3%       ~ (p=0.444 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       17.50 ±  3%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.154Ki ±  0%     4.153Ki ±  0%       ~ (p=0.372 n=6)
DecodeReadBufSize/512                    3.983Ki ±  0%     3.982Ki ±  0%       ~ (p=0.632 n=6)
DecodeReadBufSize/1024                   4.387Ki ±  0%     4.387Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.357Ki ±  0%     7.356Ki ±  0%       ~ (p=0.141 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 50%       3.000 ± 33%       ~ (p=0.045 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.729 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.892 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.333 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.032 n=6)
UnionConverterEncoderBuild/2             8.047Ki ±  0%     8.048Ki ±  0%       ~ (p=0.461 n=6)
UnionConverterEncoderBuild/32            8.202Ki ±  1%     8.184Ki ±  1%       ~ (p=0.394 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.5 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.783Ki ±  0%     3.783Ki ±  0%       ~ (p=0.288 n=6)
SchemaParse                              39.92Ki ±  0%     39.93Ki ±  0%       ~ (p=0.413 n=6)
geomean                                                ²                  +0.31%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt               │
                                       │   allocs/op   │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     5.000 ± 0%      5.000 ± 20%       ~ (p=1.000 n=6)
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ±  2%       ~ (p=0.455 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 2%      53.00 ±  6%       ~ (p=0.333 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.032 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                 -0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 1%       1.507M ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        104.4k ± 2%       104.3k ± 2%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       68.12k ± 1%       68.28k ± 1%       ~ (p=0.394 n=6)
geomean                               220.5k            220.5k       +0.01%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 16%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    35.24Ki ± 5%   34.89Ki ±  7%       ~ (p=0.844 n=6)
ZstdEncodeDecodeHighEntropyLong   36.23Ki ± 1%   36.35Ki ±  1%       ~ (p=0.563 n=6)
geomean                           59.89Ki        59.76Ki        -0.21%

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
Crc64/64KB             853.2k ± 0%       853.3k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.623 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.223 n=6)
Sum/BigEndian          53.36k ± 0%       53.35k ± 0%       ~ (p=0.853 n=6)
Sum/LittleEndian       53.36k ± 0%       53.34k ± 0%       ~ (p=0.394 n=6)
geomean                70.45k            70.45k       -0.01%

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
