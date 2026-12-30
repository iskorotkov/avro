## Benchmark report

**Changes over 3%: 18 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `EmbeddedValEncode` | instructions/op | +3.62% |
| `EmbeddedPtrEncode` | instructions/op | +4.40% |
| `SuperheroDecode` | instructions/op | +4.16% |
| `SuperheroEncode` | instructions/op | +5.68% |
| `SuperheroWriteFlush` | instructions/op | +6.47% |
| `DecodeSlabSize/128` | instructions/op | +6.31% |
| `DecodeSlabSize/512` | instructions/op | +6.13% |
| `DecodeSlabSize/1024` | instructions/op | +6.39% |
| `DecodeSlabSize/4096` | instructions/op | +6.42% |
| `EncodeWriteBufSize/128` | instructions/op | +9.24% |
| `EncodeWriteBufSize/512` | instructions/op | +9.24% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.22% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.23% |
| `DecodeReadBufSize/128` | instructions/op | +5.19% |
| `DecodeReadBufSize/512` | instructions/op | +5.85% |
| `DecodeReadBufSize/1024` | instructions/op | +6.25% |
| `DecodeReadBufSize/4096` | instructions/op | +6.12% |
| `LargeBlockDecode/record_array` | instructions/op | +5.66% |

`ddf0165` (base) vs `3828736` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │               head.txt                │
                                       │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10                    1.656k ± 1%       1.665k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100                   3.271k ± 0%       3.272k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 0%       21.91k ± 0%       ~ (p=0.065 n=6)
ArrayEncode_Int32_2B/n=10                    1.728k ± 1%       1.727k ± 1%       ~ (p=0.667 n=6)
ArrayEncode_Int32_2B/n=100                   3.919k ± 0%       3.920k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=1000                  28.36k ± 0%       28.35k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=10                  2.049k ± 0%       2.048k ± 0%       ~ (p=0.734 n=6)
ArrayEncode_Int32_Wide/n=100                 7.041k ± 0%       7.044k ± 0%       ~ (p=0.368 n=6)
ArrayEncode_Int32_Wide/n=1000                59.36k ± 0%       59.40k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10                    1.668k ± 1%       1.684k ± 4%       ~ (p=0.093 n=6)
ArrayEncode_Int64_1B/n=100                   3.265k ± 0%       3.266k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=1000                  21.88k ± 0%       21.91k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=10                    1.726k ± 1%       1.728k ± 1%       ~ (p=0.416 n=6)
ArrayEncode_Int64_2B/n=100                   3.920k ± 0%       3.922k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000                  28.34k ± 0%       28.34k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10                  2.488k ± 0%       2.495k ± 0%       ~ (p=0.048 n=6)
ArrayEncode_Int64_Wide/n=100                 11.24k ± 0%       11.26k ± 0%  +0.19% (p=0.006 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%       101.0k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                    3.057k ± 2%       3.072k ± 2%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=100                   5.515k ± 1%       5.530k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=1000                  35.20k ± 0%       35.21k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=10                    3.155k ± 1%       3.156k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                   8.549k ± 1%       8.539k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=1000                  70.96k ± 1%       71.01k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                  3.453k ± 0%       3.453k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 0%       12.11k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000                111.4k ± 0%       111.3k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                    2.905k ± 0%       2.918k ± 0%  +0.44% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100                   5.524k ± 0%       5.530k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000                  34.59k ± 0%       34.65k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                    3.327k ± 1%       3.327k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                   8.712k ± 0%       8.703k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000                  73.41k ± 1%       73.42k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10                  4.283k ± 0%       4.285k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.62k ± 0%       20.61k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000                196.5k ± 0%       196.2k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                     2.631k ± 0%       2.638k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_Float32/n=100                    4.466k ± 1%       4.471k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000                   26.30k ± 1%       26.37k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                     2.719k ± 1%       2.709k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=100                    4.811k ± 1%       4.801k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=1000                   28.91k ± 1%       28.94k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=10                        2.898k ± 1%       2.907k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                       6.840k ± 1%       6.818k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=1000                      49.00k ± 0%       48.90k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=10                      4.621k ± 2%       4.649k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                     20.15k ± 0%       20.16k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_String/n=1000                    183.1k ± 0%       182.2k ± 1%       ~ (p=0.180 n=6)
UnionMapEncode/long                          2.948k ± 5%       2.887k ± 6%       ~ (p=0.180 n=6)
UnionMapEncode/string                        2.637k ± 4%       2.633k ± 4%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                      570.2 ± 1%        570.1 ± 0%       ~ (p=0.561 n=6)
TypeConvertersDecode/miss                     428.8 ± 0%        428.9 ± 0%       ~ (p=0.710 n=6)
GenericDecodeWithConverter                   5.080k ± 1%       5.100k ± 0%       ~ (p=0.093 n=6)
NullableUnionConverterDecode/ptr             2.771k ± 0%       2.776k ± 3%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/slice           2.707k ± 1%       2.707k ± 1%       ~ (p=0.937 n=6)
EmbeddedValDecode                            1.334k ± 4%       1.375k ± 1%       ~ (p=0.015 n=6)
EmbeddedPtrDecode                            1.345k ± 2%       1.374k ± 2%  +2.17% (p=0.002 n=6)
EmbeddedValEncode                            1.242k ± 2%       1.287k ± 2%  +3.62% (p=0.009 n=6)
EmbeddedPtrEncode                            1.234k ± 2%       1.289k ± 2%  +4.40% (p=0.002 n=6)
EnumArrayTextMarshalerEncode/10              5.054k ± 5%       5.039k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100             36.88k ± 0%       36.86k ± 0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000            357.8k ± 0%       358.2k ± 0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                 1.166k ± 3%       1.192k ± 4%       ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2                 1.226k ± 4%       1.223k ± 4%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0               1.153k ± 2%       1.131k ± 4%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=99              5.397k ± 1%       5.385k ± 1%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                  19.62k ± 1%       19.73k ± 1%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/100                 171.1k ± 4%       173.2k ± 4%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/1000                2.091M ± 1%       2.116M ± 3%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/10                    9.300k ± 1%       9.294k ± 1%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/100                   69.08k ± 0%       69.18k ± 0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                  754.9k ± 1%       755.2k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                          12.00k ± 1%       11.98k ± 1%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                         94.72k ± 0%       94.60k ± 0%       ~ (p=0.026 n=6)
MapTimeKeyEncode/1000                        943.9k ± 0%       944.3k ± 0%       ~ (p=0.818 n=6)
SuperheroDecode                              3.932k ± 1%       4.096k ± 1%  +4.16% (p=0.002 n=6)
SuperheroEncode                              3.251k ± 1%       3.435k ± 1%  +5.68% (p=0.002 n=6)
PartialSuperheroDecode                       1.711k ± 1%       1.738k ± 1%  +1.59% (p=0.002 n=6)
SuperheroGenericDecode                       40.76k ± 2%       41.33k ± 1%       ~ (p=0.093 n=6)
SuperheroReadNext                            15.48k ± 1%       15.56k ± 2%       ~ (p=0.589 n=6)
SuperheroGenericEncode                       30.58k ± 1%       30.44k ± 2%       ~ (p=0.937 n=6)
SuperheroWriteFlush                          2.849k ± 1%       3.034k ± 1%  +6.47% (p=0.002 n=6)
MapDecode/n=10                               41.59k ± 0%       41.89k ± 0%  +0.73% (p=0.002 n=6)
MapDecode/n=50                               181.5k ± 1%       183.4k ± 1%       ~ (p=0.015 n=6)
MapDecode/n=200                              808.1k ± 1%       818.3k ± 1%  +1.26% (p=0.004 n=6)
MapGenericDecode/n=10                        124.0k ± 1%       126.1k ± 2%       ~ (p=0.041 n=6)
MapGenericDecode/n=50                        572.1k ± 2%       573.0k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                       2.348M ± 1%       2.353M ± 1%       ~ (p=0.699 n=6)
DecodeSlabSize/128                           69.47k ± 0%       73.85k ± 1%  +6.31% (p=0.002 n=6)
DecodeSlabSize/512                           65.47k ± 0%       69.48k ± 0%  +6.13% (p=0.002 n=6)
DecodeSlabSize/1024                          64.94k ± 1%       69.09k ± 0%  +6.39% (p=0.002 n=6)
DecodeSlabSize/4096                          64.55k ± 0%       68.69k ± 0%  +6.42% (p=0.002 n=6)
EncodeWriteBufSize/128                       49.63k ± 0%       54.22k ± 0%  +9.24% (p=0.002 n=6)
EncodeWriteBufSize/512                       49.36k ± 0%       53.92k ± 0%  +9.24% (p=0.002 n=6)
EncodeWriteBufSize/1024                      49.36k ± 0%       53.91k ± 0%  +9.22% (p=0.002 n=6)
EncodeWriteBufSize/4096                      49.34k ± 0%       53.89k ± 0%  +9.23% (p=0.002 n=6)
DecodeReadBufSize/128                        77.28k ± 0%       81.29k ± 1%  +5.19% (p=0.002 n=6)
DecodeReadBufSize/512                        69.32k ± 0%       73.37k ± 1%  +5.85% (p=0.002 n=6)
DecodeReadBufSize/1024                       67.86k ± 1%       72.10k ± 1%  +6.25% (p=0.002 n=6)
DecodeReadBufSize/4096                       67.71k ± 0%       71.85k ± 1%  +6.12% (p=0.002 n=6)
NullableUnionPtrDecode                        978.4 ± 1%        978.8 ± 1%       ~ (p=0.961 n=6)
NullableUnionSliceDecode                     1.109k ± 2%       1.128k ± 2%       ~ (p=0.143 n=6)
SkipUnionRecordDecode                        1.637k ± 1%       1.653k ± 1%       ~ (p=0.132 n=6)
SkipRecursiveUnionDecode                     5.213k ± 0%       5.225k ± 0%       ~ (p=0.818 n=6)
RecursiveRecordDecode                        75.25k ± 1%       76.83k ± 1%  +2.10% (p=0.002 n=6)
RecursiveArrayDecode                         242.7k ± 1%       249.2k ± 1%  +2.67% (p=0.002 n=6)
ResolvedRecordDecode                         1.881k ± 1%       1.914k ± 1%  +1.74% (p=0.009 n=6)
RecursiveReadNext                            2.471M ± 6%       2.539M ± 6%       ~ (p=0.310 n=6)
LargeBlockDecode/long_array                  2.594M ± 0%       2.600M ± 0%       ~ (p=0.240 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       29.83M ± 0%  +5.66% (p=0.002 n=6)
LargeBlockDecode/generic_array               83.41M ± 0%       83.37M ± 0%       ~ (p=0.394 n=6)
LargeBlockDecode/map                         85.69M ± 0%       85.68M ± 0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                 85.97k ± 2%       85.86k ± 1%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32                85.34k ± 1%       86.32k ± 2%       ~ (p=0.180 n=6)
UnionGenericDecode                           16.56k ± 1%       16.66k ± 1%       ~ (p=0.132 n=6)
UnionGenericEncode                           10.15k ± 2%       10.19k ± 2%       ~ (p=0.589 n=6)
UnionMapStructDecode                         13.38k ± 1%       13.48k ± 1%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered         3.841k ± 0%       3.879k ± 1%  +0.98% (p=0.002 n=6)
UnionResolvedStructDecode/unregistered       12.53k ± 1%       12.61k ± 0%       ~ (p=0.180 n=6)
CodecBuildDisableCaching                     50.07k ± 2%       50.92k ± 2%       ~ (p=0.026 n=6)
SchemaParse                                  537.6k ± 2%       538.9k ± 1%       ~ (p=0.485 n=6)
geomean                                      19.66k            19.91k       +1.23%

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
ArrayDecode_Int32_1B/n=1000                831.5 ± 0%       832.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                851.0 ± 0%       851.5 ±  0%       ~ (p=0.719 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              865.0 ± 0%       865.0 ±  0%       ~ (p=0.766 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.0 ± 0%       855.0 ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                897.5 ± 0%       898.5 ±  0%       ~ (p=0.545 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              996.0 ± 0%       996.5 ±  0%       ~ (p=0.740 n=6)
ArrayDecode_Float32/n=10                   808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 830.0 ± 0%       830.0 ±  0%       ~ (p=0.511 n=6)
ArrayDecode_Float64/n=10                   808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 854.5 ± 0%       854.0 ±  0%       ~ (p=0.530 n=6)
ArrayDecode_Bool/n=10                      808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ± 0%       818.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ± 0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ± 0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.454Ki ± 0%     9.454Ki ±  0%       ~ (p=0.273 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ± 1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ± 0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.343Ki ± 0%     4.345Ki ±  0%       ~ (p=0.210 n=6)
EnumEncode/symbols=3/index=0               17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ± 0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ± 0%       644.5 ±  0%       ~ (p=0.545 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ± 0%     4.887Ki ±  0%       ~ (p=0.171 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ± 0%     96.82Ki ±  0%       ~ (p=0.939 n=6)
MapTextMarshalerEncode/10                  344.0 ± 0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ± 0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.25Ki ± 0%     15.25Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                        441.0 ± 0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.500Ki ± 0%     2.501Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    30.62Ki ± 3%     30.62Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            50.00 ± 0%       50.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ± 0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.006Ki ± 0%     2.009Ki ±  0%       ~ (p=0.089 n=6)
SuperheroReadNext                        1.625Ki ± 0%     1.625Ki ±  0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                     112.0 ± 1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.734Ki ± 0%     2.735Ki ±  0%       ~ (p=0.654 n=6)
MapDecode/n=50                           11.24Ki ± 0%     11.24Ki ±  0%       ~ (p=0.284 n=6)
MapDecode/n=200                          54.63Ki ± 0%     54.66Ki ±  0%       ~ (p=0.364 n=6)
MapGenericDecode/n=10                    7.761Ki ± 0%     7.760Ki ±  0%       ~ (p=0.784 n=6)
MapGenericDecode/n=50                    34.16Ki ± 0%     34.15Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.4Ki ± 0%     149.4Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.171Ki ± 0%     3.171Ki ±  0%       ~ (p=0.998 n=6)
DecodeSlabSize/512                       2.672Ki ± 0%     2.672Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                      2.605Ki ± 0%     2.605Ki ±  0%       ~ (p=0.775 n=6)
DecodeSlabSize/4096                      2.605Ki ± 0%     2.607Ki ±  0%       ~ (p=0.998 n=6)
EncodeWriteBufSize/128                     54.00 ± 4%       54.50 ±  3%       ~ (p=0.719 n=6)
EncodeWriteBufSize/512                     42.00 ± 5%       43.00 ±  5%       ~ (p=0.784 n=6)
EncodeWriteBufSize/1024                    40.50 ± 1%       41.00 ±  0%       ~ (p=0.182 n=6)
EncodeWriteBufSize/4096                    11.00 ± 9%       11.00 ±  9%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.120Ki ± 0%     4.121Ki ±  0%       ~ (p=0.563 n=6)
DecodeReadBufSize/512                    3.955Ki ± 0%     3.955Ki ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/1024                   4.360Ki ± 0%     4.360Ki ±  0%       ~ (p=0.152 n=6)
DecodeReadBufSize/4096                   7.329Ki ± 0%     7.329Ki ±  0%       ~ (p=0.526 n=6)
NullableUnionPtrDecode                     0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ± 0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 0%       2.000 ± 50%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ± 0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ± 0%     11.42Ki ±  0%       ~ (p=0.139 n=6)
ResolvedRecordDecode                       4.000 ± 0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ± 0%     721.6Ki ±  0%       ~ (p=0.452 n=6)
LargeBlockDecode/long_array              784.1Ki ± 0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ± 0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ± 0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ± 0%     4.565Mi ±  0%       ~ (p=0.494 n=6)
UnionConverterEncoderBuild/2             8.083Ki ± 1%     8.060Ki ±  0%       ~ (p=0.240 n=6)
UnionConverterEncoderBuild/32            8.161Ki ± 0%     8.154Ki ±  1%       ~ (p=0.485 n=6)
UnionGenericDecode                       1.252Ki ± 0%     1.253Ki ±  0%       ~ (p=0.567 n=6)
UnionGenericEncode                         25.00 ± 0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ± 0%       915.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ± 0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     899.0 ± 0%       899.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.776Ki ± 0%     3.777Ki ±  0%       ~ (p=0.045 n=6)
SchemaParse                              39.93Ki ± 0%     39.93Ki ±  0%       ~ (p=0.981 n=6)
geomean                                               ²                  +0.04%               ²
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
LargeBlockDecode/record_array             52.50 ± 5%      52.50 ± 3%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.494 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.514M ± 1%       1.507M ± 2%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.3k ± 1%       104.5k ± 2%       ~ (p=0.180 n=6)
ZstdEncodeDecodeHighEntropyLong       66.71k ± 1%       66.86k ± 1%       ~ (p=0.699 n=6)
geomean                               218.5k            219.2k       +0.30%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     97.60Ki ± 11%   97.60Ki ± 11%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    28.18Ki ±  6%   29.83Ki ±  6%       ~ (p=0.128 n=6)
ZstdEncodeDecodeHighEntropyLong   34.21Ki ±  1%   34.32Ki ±  1%       ~ (p=0.558 n=6)
geomean                           45.49Ki         46.41Ki        +2.02%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.240 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.727 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.288 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.223 n=6)
geomean                70.44k            70.44k       -0.00%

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
EncodeSmall              1.029k ± 0%       1.031k ± 0%  +0.17% (p=0.006 n=6)
EncodeRecord             1.286k ± 1%       1.313k ± 2%  +2.10% (p=0.002 n=6)
AppendEncodeSmall         862.3 ± 0%        862.5 ± 3%       ~ (p=0.193 n=6)
AppendEncodeRecord       1.105k ± 0%       1.123k ± 2%  +1.62% (p=0.002 n=6)
geomean                  1.060k            1.070k       +0.97%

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
