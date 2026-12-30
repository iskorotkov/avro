## Benchmark report

**Changes over 4%: 2 worse, 1 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroGenericEncode` | instructions/op | +500.67% |
| `SuperheroGenericEncode` | B/op | +36.59% |
| `SuperheroGenericEncode` | allocs/op | -66.67% |

`448fc27` (base) vs `f9476b6` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                 │
                                       │ instructions/op │ instructions/op  vs base                │
ArrayEncode_Int32_1B/n=10                    1.671k ± 1%      1.664k ±  1%         ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=100                   3.270k ± 0%      3.272k ±  1%         ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%      21.88k ±  0%         ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                    1.731k ± 0%      1.728k ±  0%         ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=100                   3.922k ± 0%      3.926k ±  0%         ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=1000                  28.35k ± 0%      28.35k ±  0%         ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=10                  2.045k ± 0%      2.050k ±  1%         ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=100                 7.038k ± 0%      7.045k ±  0%         ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=1000                59.42k ± 0%      59.40k ±  0%         ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10                    1.679k ± 3%      1.667k ±  5%         ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                   3.259k ± 2%      3.269k ±  3%         ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%      21.90k ±  0%         ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=10                    1.726k ± 4%      1.727k ±  1%         ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=100                   3.927k ± 1%      3.919k ±  1%         ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%      28.33k ±  0%         ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10                  2.486k ± 2%      2.488k ±  1%         ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=100                 11.26k ± 0%      11.24k ±  0%         ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%      101.0k ±  0%         ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                    3.053k ± 2%      3.036k ±  1%         ~ (p=0.065 n=6)
ArrayDecode_Int32_1B/n=100                   5.522k ± 0%      5.522k ±  0%         ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=1000                  35.13k ± 0%      35.21k ±  0%         ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=10                    3.157k ± 4%      3.166k ±  1%         ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                   8.547k ± 0%      8.548k ±  1%         ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=1000                  70.75k ± 1%      70.92k ±  0%         ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                  3.444k ± 1%      3.445k ±  0%         ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100                 12.10k ± 0%      12.10k ±  0%         ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000                111.0k ± 1%      111.2k ±  0%         ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=10                    2.915k ± 1%      2.927k ±  1%         ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=100                   5.538k ± 0%      5.524k ±  0%         ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=1000                  34.56k ± 0%      34.57k ±  1%         ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                    3.330k ± 1%      3.323k ±  1%         ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=100                   8.696k ± 0%      8.726k ±  0%         ~ (p=0.041 n=6)
ArrayDecode_Int64_2B/n=1000                  73.04k ± 1%      73.27k ±  0%         ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=10                  4.288k ± 1%      4.289k ±  1%         ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.64k ± 0%      20.62k ±  0%         ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000                196.1k ± 0%      196.5k ±  0%         ~ (p=0.240 n=6)
ArrayDecode_Float32/n=10                     2.637k ± 1%      2.639k ±  1%         ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                    4.477k ± 1%      4.476k ±  1%         ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                   26.40k ± 1%      26.36k ±  1%         ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                     2.731k ± 1%      2.727k ±  1%         ~ (p=1.000 n=6)
ArrayDecode_Float64/n=100                    4.812k ± 1%      4.820k ±  1%         ~ (p=0.223 n=6)
ArrayDecode_Float64/n=1000                   28.83k ± 1%      29.09k ±  1%         ~ (p=0.065 n=6)
ArrayDecode_Bool/n=10                        2.903k ± 2%      2.891k ±  1%         ~ (p=0.310 n=6)
ArrayDecode_Bool/n=100                       6.832k ± 0%      6.824k ±  0%         ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                      48.85k ± 1%      48.80k ±  1%         ~ (p=0.310 n=6)
ArrayDecode_String/n=10                      4.628k ± 1%      4.616k ±  1%         ~ (p=0.485 n=6)
ArrayDecode_String/n=100                     20.16k ± 0%      20.09k ±  0%         ~ (p=0.065 n=6)
ArrayDecode_String/n=1000                    182.7k ± 0%      183.0k ±  1%         ~ (p=0.589 n=6)
EmbeddedValDecode                            1.341k ± 2%      1.335k ±  4%         ~ (p=0.058 n=6)
EmbeddedPtrDecode                            1.348k ± 2%      1.345k ±  2%         ~ (p=0.485 n=6)
EmbeddedValEncode                            1.269k ± 3%      1.254k ±  2%         ~ (p=0.132 n=6)
EmbeddedPtrEncode                            1.256k ± 2%      1.245k ±  1%         ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10              5.050k ± 2%      5.048k ±  1%         ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100             36.85k ± 0%      36.82k ±  0%         ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/1000            358.0k ± 0%      358.0k ±  0%         ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0                 1.189k ± 5%      1.162k ±  5%         ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=2                 1.248k ± 3%      1.221k ±  7%         ~ (p=0.786 n=6)
EnumEncode/symbols=100/index=0               1.132k ± 2%      1.138k ±  2%         ~ (p=0.699 n=6)
EnumEncode/symbols=100/index=99              5.380k ± 0%      5.376k ±  1%         ~ (p=0.784 n=6)
MapTextUnmarshalerDecode/10                  19.70k ± 1%      19.61k ±  2%         ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/100                 173.8k ± 4%      170.3k ±  4%         ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/1000                2.175M ± 4%      2.098M ±  5%         ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                    9.322k ± 1%      9.303k ±  2%         ~ (p=0.818 n=6)
MapTextMarshalerEncode/100                   69.09k ± 0%      69.03k ±  0%         ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000                  754.3k ± 0%      754.4k ±  0%         ~ (p=0.589 n=6)
MapTimeKeyEncode/10                          11.94k ± 1%      11.94k ±  1%         ~ (p=0.937 n=6)
MapTimeKeyEncode/100                         94.80k ± 0%      94.77k ±  0%         ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                        944.2k ± 0%      945.3k ±  0%         ~ (p=0.394 n=6)
SuperheroDecode                              3.911k ± 1%      3.920k ±  0%         ~ (p=0.485 n=6)
SuperheroEncode                              3.258k ± 1%      3.237k ±  1%         ~ (p=0.240 n=6)
PartialSuperheroDecode                       1.699k ± 1%      1.700k ±  1%         ~ (p=0.310 n=6)
SuperheroGenericDecode                       41.41k ± 3%      41.07k ±  1%         ~ (p=0.026 n=6)
SuperheroReadNext                            15.20k ± 3%      15.32k ±  7%         ~ (p=0.485 n=6)
SuperheroGenericEncode                       5.067k ± 2%     30.434k ±  2%  +500.67% (p=0.002 n=6)
SuperheroWriteFlush                          2.843k ± 1%      2.827k ±  1%         ~ (p=0.394 n=6)
MapDecode/n=10                               41.47k ± 1%      41.64k ±  0%         ~ (p=0.240 n=6)
MapDecode/n=50                               182.4k ± 1%      182.6k ±  1%         ~ (p=0.818 n=6)
MapDecode/n=200                              812.0k ± 1%      810.4k ±  0%         ~ (p=0.310 n=6)
MapGenericDecode/n=10                        123.3k ± 1%      125.2k ±  2%         ~ (p=0.026 n=6)
MapGenericDecode/n=50                        568.8k ± 1%      571.9k ±  1%         ~ (p=0.310 n=6)
MapGenericDecode/n=200                       2.337M ± 1%      2.351M ±  2%         ~ (p=0.818 n=6)
DecodeSlabSize/128                           69.56k ± 1%      69.72k ±  1%         ~ (p=0.589 n=6)
DecodeSlabSize/512                           65.53k ± 0%      65.33k ±  1%         ~ (p=0.093 n=6)
DecodeSlabSize/1024                          64.80k ± 0%      64.83k ±  0%         ~ (p=0.937 n=6)
DecodeSlabSize/4096                          64.71k ± 0%      64.64k ±  0%         ~ (p=0.699 n=6)
EncodeWriteBufSize/128                       49.65k ± 0%      49.65k ±  0%         ~ (p=0.818 n=6)
EncodeWriteBufSize/512                       49.37k ± 0%      49.37k ±  0%         ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                      49.37k ± 0%      49.36k ±  0%         ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                      49.35k ± 0%      49.35k ±  0%         ~ (p=1.000 n=6)
DecodeReadBufSize/128                        77.23k ± 0%      77.37k ±  0%         ~ (p=0.180 n=6)
DecodeReadBufSize/512                        69.31k ± 1%      69.34k ±  0%         ~ (p=0.818 n=6)
DecodeReadBufSize/1024                       68.11k ± 0%      68.04k ±  0%         ~ (p=0.485 n=6)
DecodeReadBufSize/4096                       67.82k ± 0%      67.78k ±  1%         ~ (p=0.485 n=6)
NullableUnionPtrDecode                        979.9 ± 1%       966.9 ±  2%         ~ (p=0.061 n=6)
NullableUnionSliceDecode                     1.133k ± 2%      1.128k ±  2%         ~ (p=0.260 n=6)
SkipUnionRecordDecode                        1.637k ± 1%      1.636k ±  2%         ~ (p=0.619 n=6)
SkipRecursiveUnionDecode                     5.211k ± 0%      5.209k ±  0%         ~ (p=1.000 n=6)
RecursiveRecordDecode                        75.22k ± 1%      75.17k ±  2%         ~ (p=0.699 n=6)
RecursiveReadNext                            2.478M ± 3%      2.420M ±  9%         ~ (p=0.818 n=6)
LargeBlockDecode/long_array                  2.595M ± 0%      2.597M ±  0%         ~ (p=0.937 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%         ~ (p=0.485 n=6)
LargeBlockDecode/generic_array               83.43M ± 0%      83.37M ±  0%         ~ (p=0.180 n=6)
LargeBlockDecode/map                         85.81M ± 0%      85.70M ±  0%         ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2                 85.91k ± 3%      85.40k ±  1%         ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32                85.10k ± 2%      85.17k ±  1%         ~ (p=0.937 n=6)
UnionMapEncode/long                                           2.904k ±  4%
UnionMapEncode/string                                         2.631k ±  3%
TypeConvertersDecode/hit                                       577.2 ±  1%
TypeConvertersDecode/miss                                      428.8 ± 15%
GenericDecodeWithConverter                                    5.081k ±  2%
NullableUnionConverterDecode/ptr                              2.764k ±  1%
NullableUnionConverterDecode/slice                            2.707k ±  2%
RecursiveArrayDecode                                          243.1k ±  1%
ResolvedRecordDecode                                          1.882k ±  1%
UnionGenericDecode                                            16.58k ±  1%
UnionGenericEncode                                            10.22k ±  3%
UnionMapStructDecode                                          13.30k ±  1%
UnionResolvedStructDecode/registered                          3.849k ±  1%
UnionResolvedStructDecode/unregistered                        12.53k ±  1%
CodecBuildDisableCaching                                      50.03k ±  3%
SchemaParse                                                   536.9k ±  3%
geomean                                      22.43k           19.66k          +1.57%

                                       │    base.txt     │                head.txt                │
                                       │      B/op       │     B/op       vs base                 │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                832.5 ±  3%       832.0 ±  2%        ~ (p=0.526 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                852.0 ±  3%       850.5 ±  0%        ~ (p=0.448 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              865.0 ±  0%       865.5 ±  0%        ~ (p=0.364 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.0 ±  0%       856.5 ±  1%        ~ (p=0.188 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                898.5 ±  0%       898.0 ±  0%        ~ (p=0.931 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              996.5 ±  0%       999.0 ±  1%        ~ (p=0.422 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 830.5 ±  0%       830.0 ±  0%        ~ (p=0.602 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 855.0 ±  0%       856.0 ±  1%        ~ (p=0.273 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ±  0%       818.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.463Ki ±  1%     9.457Ki ±  0%        ~ (p=1.000 n=6)
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.345Ki ±  0%     4.345Ki ±  0%        ~ (p=0.706 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.5 ±  0%        ~ (p=0.238 n=6)
MapTextUnmarshalerDecode/100             4.887Ki ±  0%     4.881Ki ±  0%        ~ (p=0.050 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.82Ki ±  0%        ~ (p=0.455 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.25Ki ±  0%     15.32Ki ±  1%        ~ (p=0.567 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.501Ki ±  0%     2.501Ki ±  0%        ~ (p=0.182 n=6)
MapTimeKeyEncode/1000                    30.62Ki ±  2%     30.62Ki ±  2%        ~ (p=1.000 n=6)
SuperheroDecode                            50.00 ±  0%       50.00 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%        ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     9.000 ± 11%      10.000 ±  0%        ~ (p=0.015 n=6)
SuperheroGenericDecode                   2.014Ki ±  0%     2.010Ki ±  0%        ~ (p=0.017 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%        ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                     82.00 ±  0%      112.00 ±  0%  +36.59% (p=0.002 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.733Ki ±  0%     2.735Ki ±  0%        ~ (p=0.361 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.23Ki ±  0%        ~ (p=0.156 n=6)
MapDecode/n=200                          54.61Ki ±  0%     54.67Ki ±  0%        ~ (p=0.286 n=6)
MapGenericDecode/n=10                    7.763Ki ±  0%     7.760Ki ±  0%        ~ (p=0.665 n=6)
MapGenericDecode/n=50                    34.14Ki ±  0%     34.12Ki ±  0%        ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.4Ki ±  0%        ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.171Ki ±  0%     3.172Ki ±  0%        ~ (p=0.080 n=6)
DecodeSlabSize/512                       2.672Ki ±  0%     2.673Ki ±  0%        ~ (p=0.177 n=6)
DecodeSlabSize/1024                      2.607Ki ±  0%     2.606Ki ±  0%        ~ (p=0.593 n=6)
DecodeSlabSize/4096                      2.610Ki ±  0%     2.601Ki ±  0%        ~ (p=0.030 n=6)
EncodeWriteBufSize/128                     54.00 ±  6%       55.50 ± 10%        ~ (p=0.335 n=6)
EncodeWriteBufSize/512                     43.50 ±  3%       43.50 ±  3%        ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    41.50 ±  1%       42.00 ±  2%        ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    11.00 ±  9%       10.50 ± 14%        ~ (p=0.697 n=6)
DecodeReadBufSize/128                    4.121Ki ±  0%     4.121Ki ±  0%        ~ (p=0.076 n=6)
DecodeReadBufSize/512                    3.956Ki ±  0%     3.955Ki ±  0%        ~ (p=0.236 n=6)
DecodeReadBufSize/1024                   4.360Ki ±  0%     4.360Ki ±  0%        ~ (p=0.318 n=6)
DecodeReadBufSize/4096                   7.330Ki ±  0%     7.330Ki ±  0%        ~ (p=0.457 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%        ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%        ~ (p=0.965 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%        ~ (p=0.455 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%        ~ (p=0.870 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%        ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%        ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.035Ki ±  1%     8.062Ki ±  0%        ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32            8.167Ki ±  1%     8.148Ki ±  1%        ~ (p=0.485 n=6)
UnionMapEncode/long                                          2.000 ±  0%
UnionMapEncode/string                                        8.000 ±  0%
TypeConvertersDecode/hit                                     0.000 ±  0%
TypeConvertersDecode/miss                                    0.000 ±  0%
GenericDecodeWithConverter                                   414.0 ±  0%
NullableUnionConverterDecode/ptr                             24.00 ±  0%
NullableUnionConverterDecode/slice                           53.00 ±  0%
RecursiveArrayDecode                                       11.42Ki ±  0%
ResolvedRecordDecode                                         3.500 ± 14%
UnionGenericDecode                                         1.252Ki ±  0%
UnionGenericEncode                                           25.00 ±  4%
UnionMapStructDecode                                         915.0 ±  0%
UnionResolvedStructDecode/registered                         112.0 ±  0%
UnionResolvedStructDecode/unregistered                       898.0 ±  0%
CodecBuildDisableCaching                                   3.776Ki ±  1%
SchemaParse                                                39.93Ki ±  0%
geomean                                                ²                   +0.39%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt               │
                                       │   allocs/op   │  allocs/op   vs base                 │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ± 0%        ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ± 0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ± 0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ± 0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ± 0%        ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ± 0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ± 0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ± 0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ± 0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ± 0%        ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    3.000 ± 0%      1.000 ± 0%  -66.67% (p=0.002 n=6)
SuperheroWriteFlush                       0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ± 0%        ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%        ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ± 0%      176.0 ± 0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%        ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ± 0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        25.00 ± 0%      25.00 ± 0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        5.000 ± 0%      5.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     28.00 ± 0%      28.00 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%        ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%        ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%        ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%        ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%        ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%        ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 4%      52.50 ± 3%        ~ (p=0.870 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%        ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%        ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              201.0 ± 0%      201.5 ± 0%        ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%        ~ (p=1.000 n=6) ¹
UnionMapEncode/long                                       1.000 ± 0%
UnionMapEncode/string                                     1.000 ± 0%
TypeConvertersDecode/hit                                  0.000 ± 0%
TypeConvertersDecode/miss                                 0.000 ± 0%
GenericDecodeWithConverter                                8.000 ± 0%
NullableUnionConverterDecode/ptr                          3.000 ± 0%
NullableUnionConverterDecode/slice                        2.000 ± 0%
RecursiveArrayDecode                                      122.0 ± 0%
ResolvedRecordDecode                                      0.000 ± 0%
UnionGenericDecode                                        24.00 ± 0%
UnionGenericEncode                                        1.000 ± 0%
UnionMapStructDecode                                      19.00 ± 0%
UnionResolvedStructDecode/registered                      3.000 ± 0%
UnionResolvedStructDecode/unregistered                    17.00 ± 0%
CodecBuildDisableCaching                                  70.00 ± 0%
SchemaParse                                               738.0 ± 0%
geomean                                              ²                 -1.05%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.510M ± 0%       1.515M ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong        103.4k ± 0%       104.5k ± 1%       ~ (p=0.015 n=6)
ZstdEncodeDecodeHighEntropyLong       67.19k ± 1%       66.96k ± 1%       ~ (p=0.394 n=6)
geomean                               218.9k            219.7k       +0.34%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     108.6Ki ± 0%   103.1Ki ± 50%       ~ (p=0.182 n=6)
ZstdEncodeDecodeLowEntropyLong    28.81Ki ± 5%   28.21Ki ± 16%       ~ (p=0.225 n=6)
ZstdEncodeDecodeHighEntropyLong   34.27Ki ± 0%   34.59Ki ±  6%       ~ (p=0.394 n=6)
geomean                           47.52Ki        46.51Ki        -2.11%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     4.000 ± 0%   4.000 ± 50%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.884        2.884        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.0k ± 0%       852.9k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.738 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.853 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.667 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.900 n=6)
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
                   │    head.txt     │
                   │ instructions/op │
EncodeSmall              1.044k ± 2%
EncodeRecord             1.316k ± 2%
AppendEncodeSmall         867.4 ± 0%
AppendEncodeRecord       1.110k ± 0%
geomean                  1.072k

                   │  head.txt  │
                   │    B/op    │
EncodeSmall          16.00 ± 0%
EncodeRecord         24.00 ± 0%
AppendEncodeSmall    1.000 ± 0%
AppendEncodeRecord   8.000 ± 0%
geomean              7.445

                   │  head.txt  │
                   │ allocs/op  │
EncodeSmall          2.000 ± 0%
EncodeRecord         2.000 ± 0%
AppendEncodeSmall    1.000 ± 0%
AppendEncodeRecord   1.000 ± 0%
geomean              1.414
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
