## Benchmark report

**Changes over 3%: 5 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +14.45% |
| `SkipUnionRecordDecode` | instructions/op | +6.49% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.49% |
| `RecursiveReadNext` | instructions/op | +9.24% |
| `SchemaParse` | instructions/op | +7.76% |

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
ArrayEncode_Int32_1B/n=10                    1.659k ± 1%       1.657k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=100                   3.277k ± 1%       3.275k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 0%       21.86k ± 0%        ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=10                    1.726k ± 0%       1.730k ± 1%        ~ (p=0.035 n=6)
ArrayEncode_Int32_2B/n=100                   3.920k ± 0%       3.923k ± 0%        ~ (p=0.457 n=6)
ArrayEncode_Int32_2B/n=1000                  28.34k ± 0%       28.37k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10                  2.046k ± 0%       2.048k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100                 7.032k ± 0%       7.038k ± 0%        ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=1000                59.45k ± 0%       59.43k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=10                    1.665k ± 4%       1.705k ± 2%        ~ (p=0.260 n=6)
ArrayEncode_Int64_1B/n=100                   3.273k ± 1%       3.266k ± 0%        ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=1000                  21.86k ± 0%       21.89k ± 0%        ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                    1.728k ± 1%       1.730k ± 1%        ~ (p=0.509 n=6)
ArrayEncode_Int64_2B/n=100                   3.924k ± 1%       3.921k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000                  28.38k ± 0%       28.31k ± 0%        ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=10                  2.491k ± 1%       2.489k ± 0%        ~ (p=0.255 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%       11.24k ± 0%        ~ (p=0.290 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%       101.1k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                    3.068k ± 3%       3.030k ± 2%        ~ (p=0.041 n=6)
ArrayDecode_Int32_1B/n=100                   5.526k ± 1%       5.523k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                  35.26k ± 0%       35.22k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=10                    3.153k ± 1%       3.152k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100                   8.545k ± 0%       8.547k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                  71.03k ± 0%       71.01k ± 0%        ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                  3.455k ± 1%       3.452k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=100                 12.13k ± 0%       12.12k ± 0%        ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 0%       111.5k ± 0%        ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                    2.913k ± 0%       2.917k ± 0%        ~ (p=0.855 n=6)
ArrayDecode_Int64_1B/n=100                   5.510k ± 0%       5.521k ± 1%        ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000                  34.59k ± 0%       34.60k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10                    3.322k ± 1%       3.316k ± 0%        ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=100                   8.730k ± 0%       8.721k ± 0%        ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000                  73.41k ± 0%       73.29k ± 0%        ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=10                  4.282k ± 0%       4.280k ± 0%        ~ (p=0.734 n=6)
ArrayDecode_Int64_Wide/n=100                 20.60k ± 0%       20.64k ± 0%        ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=1000                196.1k ± 0%       196.3k ± 0%        ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                     2.651k ± 1%       2.640k ± 0%        ~ (p=0.026 n=6)
ArrayDecode_Float32/n=100                    4.487k ± 0%       4.472k ± 0%        ~ (p=0.026 n=6)
ArrayDecode_Float32/n=1000                   26.28k ± 1%       26.45k ± 1%        ~ (p=0.240 n=6)
ArrayDecode_Float64/n=10                     2.730k ± 1%       2.731k ± 1%        ~ (p=0.732 n=6)
ArrayDecode_Float64/n=100                    4.814k ± 1%       4.822k ± 1%        ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000                   28.93k ± 0%       29.03k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Bool/n=10                        2.912k ± 1%       2.927k ± 2%        ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                       6.819k ± 0%       6.819k ± 1%        ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                      48.89k ± 1%       48.82k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_String/n=10                      4.676k ± 1%       4.639k ± 1%        ~ (p=0.026 n=6)
ArrayDecode_String/n=100                     20.11k ± 0%       20.16k ± 0%        ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                    183.6k ± 1%       182.9k ± 1%        ~ (p=0.310 n=6)
UnionMapEncode/long                          2.989k ± 8%       2.962k ± 6%        ~ (p=0.818 n=6)
UnionMapEncode/string                        2.552k ± 6%       2.630k ± 1%        ~ (p=0.240 n=6)
TypeConvertersDecode/hit                      573.4 ± 1%        570.3 ± 1%        ~ (p=0.093 n=6)
TypeConvertersDecode/miss                     428.8 ± 0%        428.8 ± 0%        ~ (p=0.636 n=6)
GenericDecodeWithConverter                   5.071k ± 1%       5.076k ± 1%        ~ (p=0.310 n=6)
NullableUnionConverterDecode/ptr             2.770k ± 0%       2.772k ± 0%        ~ (p=0.589 n=6)
NullableUnionConverterDecode/slice           2.697k ± 0%       2.715k ± 1%        ~ (p=0.026 n=6)
EmbeddedValDecode                            1.357k ± 2%       1.346k ± 1%        ~ (p=0.699 n=6)
EmbeddedPtrDecode                            1.369k ± 0%       1.346k ± 2%   -1.72% (p=0.009 n=6)
EmbeddedValEncode                            1.230k ± 6%       1.255k ± 4%        ~ (p=0.420 n=6)
EmbeddedPtrEncode                            1.235k ± 4%       1.246k ± 1%        ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10              5.049k ± 1%       5.070k ± 0%        ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/100             36.93k ± 0%       36.89k ± 0%        ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000            358.0k ± 0%       358.2k ± 0%        ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=0                 1.173k ± 3%       1.195k ± 3%        ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2                 1.221k ± 3%       1.227k ± 2%        ~ (p=0.619 n=6)
EnumEncode/symbols=100/index=0               1.145k ± 3%       1.129k ± 2%        ~ (p=0.132 n=6)
EnumEncode/symbols=100/index=99              5.386k ± 1%       5.383k ± 0%        ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                  19.62k ± 1%       19.65k ± 1%        ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100                 170.9k ± 4%       172.8k ± 4%        ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000                2.123M ± 3%       2.106M ± 3%        ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                    9.275k ± 2%       9.282k ± 1%        ~ (p=0.818 n=6)
MapTextMarshalerEncode/100                   69.20k ± 0%       69.02k ± 0%        ~ (p=0.132 n=6)
MapTextMarshalerEncode/1000                  754.9k ± 0%       755.1k ± 0%        ~ (p=0.394 n=6)
MapTimeKeyEncode/10                          11.92k ± 1%       11.94k ± 4%        ~ (p=0.937 n=6)
MapTimeKeyEncode/100                         94.65k ± 0%       94.68k ± 0%        ~ (p=0.589 n=6)
MapTimeKeyEncode/1000                        943.6k ± 0%       944.1k ± 0%        ~ (p=0.937 n=6)
SuperheroDecode                              3.915k ± 1%       3.917k ± 0%        ~ (p=0.937 n=6)
SuperheroEncode                              3.260k ± 1%       3.256k ± 1%        ~ (p=0.093 n=6)
PartialSuperheroDecode                       1.699k ± 1%       1.710k ± 1%        ~ (p=0.461 n=6)
SuperheroGenericDecode                       41.00k ± 1%       40.69k ± 1%        ~ (p=0.026 n=6)
SuperheroReadNext                            15.56k ± 2%       17.81k ± 1%  +14.45% (p=0.002 n=6)
SuperheroGenericEncode                       30.63k ± 2%       30.37k ± 1%        ~ (p=0.699 n=6)
SuperheroWriteFlush                          2.852k ± 1%       2.843k ± 1%        ~ (p=0.165 n=6)
MapDecode/n=10                               41.47k ± 1%       41.51k ± 1%        ~ (p=0.818 n=6)
MapDecode/n=50                               182.8k ± 1%       182.4k ± 1%        ~ (p=0.818 n=6)
MapDecode/n=200                              808.5k ± 1%       809.5k ± 1%        ~ (p=0.699 n=6)
MapGenericDecode/n=10                        124.2k ± 1%       124.5k ± 1%        ~ (p=0.589 n=6)
MapGenericDecode/n=50                        568.3k ± 2%       573.5k ± 1%        ~ (p=0.065 n=6)
MapGenericDecode/n=200                       2.338M ± 1%       2.348M ± 1%        ~ (p=0.589 n=6)
DecodeSlabSize/128                           69.62k ± 0%       69.61k ± 1%        ~ (p=0.589 n=6)
DecodeSlabSize/512                           65.59k ± 1%       65.49k ± 0%        ~ (p=0.240 n=6)
DecodeSlabSize/1024                          64.93k ± 0%       64.72k ± 1%        ~ (p=0.240 n=6)
DecodeSlabSize/4096                          64.61k ± 0%       64.53k ± 0%        ~ (p=0.240 n=6)
EncodeWriteBufSize/128                       49.70k ± 0%       49.69k ± 0%        ~ (p=0.818 n=6)
EncodeWriteBufSize/512                       49.37k ± 0%       49.38k ± 0%        ~ (p=0.180 n=6)
EncodeWriteBufSize/1024                      49.36k ± 0%       49.36k ± 0%        ~ (p=0.394 n=6)
EncodeWriteBufSize/4096                      49.34k ± 0%       49.34k ± 0%        ~ (p=0.699 n=6)
DecodeReadBufSize/128                        77.17k ± 0%       77.31k ± 0%        ~ (p=0.310 n=6)
DecodeReadBufSize/512                        69.35k ± 1%       69.44k ± 0%        ~ (p=0.485 n=6)
DecodeReadBufSize/1024                       68.02k ± 1%       68.08k ± 1%        ~ (p=0.485 n=6)
DecodeReadBufSize/4096                       67.94k ± 1%       67.70k ± 0%        ~ (p=0.132 n=6)
NullableUnionPtrDecode                        967.1 ± 2%        990.9 ± 0%        ~ (p=0.080 n=6)
NullableUnionSliceDecode                     1.128k ± 2%       1.121k ± 1%        ~ (p=0.900 n=6)
SkipUnionRecordDecode                        1.636k ± 1%       1.742k ± 1%   +6.49% (p=0.002 n=6)
SkipRecursiveUnionDecode                     5.211k ± 0%       5.914k ± 0%  +13.49% (p=0.002 n=6)
RecursiveRecordDecode                        75.49k ± 1%       75.12k ± 2%        ~ (p=0.394 n=6)
RecursiveArrayDecode                         242.7k ± 1%       244.3k ± 0%        ~ (p=0.065 n=6)
ResolvedRecordDecode                         1.869k ± 1%       1.882k ± 1%        ~ (p=0.180 n=6)
RecursiveReadNext                            2.505M ± 4%       2.736M ± 5%   +9.24% (p=0.004 n=6)
LargeBlockDecode/long_array                  2.600M ± 1%       2.600M ± 0%        ~ (p=0.589 n=6)
LargeBlockDecode/record_array                28.23M ± 0%       28.23M ± 0%        ~ (p=0.937 n=6)
LargeBlockDecode/generic_array               83.39M ± 0%       83.36M ± 0%        ~ (p=0.699 n=6)
LargeBlockDecode/map                         85.81M ± 0%       85.68M ± 0%        ~ (p=0.093 n=6)
UnionConverterEncoderBuild/2                 85.60k ± 1%       85.81k ± 1%        ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32                85.15k ± 4%       84.41k ± 1%        ~ (p=0.310 n=6)
UnionGenericDecode                           16.56k ± 1%       16.57k ± 1%        ~ (p=0.937 n=6)
UnionGenericEncode                           10.14k ± 1%       10.16k ± 2%        ~ (p=0.937 n=6)
UnionMapStructDecode                         13.39k ± 1%       13.33k ± 3%        ~ (p=0.699 n=6)
UnionResolvedStructDecode/registered         3.864k ± 1%       3.835k ± 1%        ~ (p=0.394 n=6)
UnionResolvedStructDecode/unregistered       12.53k ± 1%       12.55k ± 1%        ~ (p=0.937 n=6)
CodecBuildDisableCaching                     50.32k ± 2%       50.37k ± 1%        ~ (p=0.818 n=6)
SchemaParse                                  538.2k ± 1%       579.9k ± 1%   +7.76% (p=0.002 n=6)
geomean                                      19.68k            19.77k        +0.45%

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
ArrayDecode_Int32_1B/n=1000                832.0 ±  0%       832.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                851.5 ±  0%       851.0 ±  0%       ~ (p=0.602 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              866.5 ±  0%       866.0 ±  0%       ~ (p=0.602 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.5 ±  1%       855.5 ±  0%       ~ (p=0.729 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                898.5 ±  0%       898.0 ±  0%       ~ (p=0.498 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              998.0 ±  0%       998.5 ±  0%       ~ (p=0.665 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 830.0 ±  0%       830.0 ±  0%       ~ (p=0.688 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 855.5 ±  1%       856.0 ±  0%       ~ (p=0.981 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ±  0%       818.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.470Ki ±  0%     9.463Ki ±  0%       ~ (p=0.524 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.345Ki ±  0%     4.345Ki ±  0%       ~ (p=0.636 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.5 ±  0%       645.5 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.883Ki ±  0%     4.882Ki ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.82Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.25Ki ±  0%     15.25Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.501Ki ±  0%     2.501Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    29.91Ki ±  2%     30.27Ki ±  1%       ~ (p=0.675 n=6)
SuperheroDecode                            50.00 ±  0%       50.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.009Ki ±  0%     2.008Ki ±  0%       ~ (p=0.065 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.734Ki ±  0%     2.734Ki ±  0%       ~ (p=0.907 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.24Ki ±  0%       ~ (p=0.110 n=6)
MapDecode/n=200                          54.60Ki ±  0%     54.66Ki ±  0%       ~ (p=0.165 n=6)
MapGenericDecode/n=10                    7.764Ki ±  0%     7.762Ki ±  0%       ~ (p=0.292 n=6)
MapGenericDecode/n=50                    34.12Ki ±  0%     34.14Ki ±  0%       ~ (p=0.766 n=6)
MapGenericDecode/n=200                   149.4Ki ±  0%     149.5Ki ±  0%       ~ (p=0.364 n=6)
DecodeSlabSize/128                       3.171Ki ±  0%     3.172Ki ±  0%       ~ (p=0.429 n=6)
DecodeSlabSize/512                       2.673Ki ±  0%     2.672Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                      2.605Ki ±  0%     2.605Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                      2.602Ki ±  0%     2.605Ki ±  0%       ~ (p=0.281 n=6)
EncodeWriteBufSize/128                     55.00 ±  2%       54.00 ±  6%       ~ (p=0.827 n=6)
EncodeWriteBufSize/512                     43.00 ±  5%       43.50 ±  1%       ~ (p=0.675 n=6)
EncodeWriteBufSize/1024                    41.00 ±  2%       41.00 ±  2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    11.00 ± 27%       11.00 ±  9%       ~ (p=0.545 n=6)
DecodeReadBufSize/128                    4.121Ki ±  0%     4.121Ki ±  0%       ~ (p=0.998 n=6)
DecodeReadBufSize/512                    3.955Ki ±  0%     3.956Ki ±  0%       ~ (p=0.061 n=6)
DecodeReadBufSize/1024                   4.360Ki ±  0%     4.361Ki ±  0%       ~ (p=0.177 n=6)
DecodeReadBufSize/4096                   7.330Ki ±  0%     7.330Ki ±  0%       ~ (p=0.364 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.500 ± 20%       ~ (p=0.182 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.42Ki ±  0%       ~ (p=0.292 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.719 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.494 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.048 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.234 n=6)
UnionConverterEncoderBuild/2             8.057Ki ±  1%     8.068Ki ±  0%       ~ (p=0.619 n=6)
UnionConverterEncoderBuild/32            8.164Ki ±  1%     8.167Ki ±  1%       ~ (p=0.558 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ±  0%       915.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     899.0 ±  0%       898.0 ±  0%       ~ (p=0.242 n=6)
CodecBuildDisableCaching                 3.777Ki ±  0%     3.777Ki ±  0%       ~ (p=0.870 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.565 n=6)
geomean                                                ²                  +0.19%               ²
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
DecodeReadBufSize/128                     28.00 ± 4%      28.00 ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             52.50 ± 5%      53.00 ± 2%       ~ (p=0.494 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.045 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.234 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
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
DeflateEncode                         1.510M ± 0%       1.506M ± 0%       ~ (p=0.240 n=6)
ZstdEncodeDecodeLowEntropyLong        103.4k ± 1%       103.6k ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       67.08k ± 2%       67.30k ± 0%       ~ (p=0.485 n=6)
geomean                               218.8k            218.9k       +0.07%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     97.60Ki ± 11%   97.60Ki ± 26%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    29.34Ki ±  5%   29.15Ki ±  3%       ~ (p=0.981 n=6)
ZstdEncodeDecodeHighEntropyLong   34.39Ki ±  1%   34.61Ki ±  1%       ~ (p=0.145 n=6)
geomean                           46.18Ki         46.18Ki        -0.01%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.970 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.065 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.249 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.937 n=6)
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

pkg: github.com/iskorotkov/avro/v2/soe
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.029k ± 0%       1.029k ± 0%       ~ (p=0.530 n=6)
EncodeRecord             1.295k ± 3%       1.296k ± 2%       ~ (p=0.937 n=6)
AppendEncodeSmall         862.4 ± 0%        862.4 ± 0%       ~ (p=0.998 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.615 n=6)
geomean                  1.062k            1.062k       +0.02%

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
