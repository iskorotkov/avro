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
ArrayEncode_Int32_1B/n=10                    1.679k ± 2%      1.660k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=100                   3.272k ± 0%      3.276k ±  1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=1000                  21.89k ± 0%      21.87k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10                    1.737k ± 1%      1.740k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=100                   3.924k ± 1%      3.931k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000                  28.36k ± 0%      28.35k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                  2.059k ± 1%      2.059k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=100                 7.040k ± 0%      7.040k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=1000                59.46k ± 0%      59.38k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=10                    1.697k ± 2%      1.685k ±  4%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=100                   3.268k ± 0%      3.267k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                  21.89k ± 0%      21.90k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                    1.729k ± 0%      1.739k ±  1%       ~ (p=0.457 n=6)
ArrayEncode_Int64_2B/n=100                   3.922k ± 0%      3.930k ±  1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=1000                  28.35k ± 0%      28.33k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=10                  2.493k ± 0%      2.498k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=100                 11.26k ± 0%      11.26k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%      101.2k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                    3.079k ± 1%      3.087k ±  3%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=100                   5.510k ± 1%      5.526k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=1000                  35.19k ± 0%      35.20k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=10                    3.182k ± 0%      3.181k ±  2%       ~ (p=0.970 n=6)
ArrayDecode_Int32_2B/n=100                   8.563k ± 1%      8.532k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=1000                  70.98k ± 0%      70.98k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                  3.470k ± 1%      3.473k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 1%      12.10k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000                111.2k ± 0%      111.4k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                    2.924k ± 1%      2.919k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=100                   5.525k ± 0%      5.526k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=1000                  34.69k ± 1%      34.60k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                    3.342k ± 1%      3.329k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=100                   8.714k ± 0%      8.722k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                  73.38k ± 0%      73.33k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                  4.289k ± 1%      4.296k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%      20.59k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=1000                196.3k ± 0%      196.4k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                     2.651k ± 1%      2.646k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                    4.479k ± 1%      4.479k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=1000                   26.36k ± 0%      26.23k ±  1%       ~ (p=0.041 n=6)
ArrayDecode_Float64/n=10                     2.746k ± 1%      2.747k ±  3%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=100                    4.806k ± 0%      4.806k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                   29.00k ± 1%      29.00k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                        2.893k ± 3%      2.919k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=100                       6.803k ± 1%      6.809k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=1000                      48.86k ± 1%      48.91k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                      4.646k ± 1%      4.671k ±  2%       ~ (p=0.589 n=6)
ArrayDecode_String/n=100                     20.12k ± 0%      20.20k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_String/n=1000                    183.1k ± 0%      182.7k ±  1%       ~ (p=0.589 n=6)
UnionMapEncode/long                          3.007k ± 5%      2.965k ±  4%       ~ (p=0.818 n=6)
UnionMapEncode/string                        2.713k ± 3%      2.627k ±  3%       ~ (p=0.041 n=6)
TypeConvertersDecode/hit                      572.0 ± 1%       570.3 ±  1%       ~ (p=0.418 n=6)
TypeConvertersDecode/miss                     428.8 ± 0%       428.9 ± 15%       ~ (p=0.714 n=6)
GenericDecodeWithConverter                   5.075k ± 1%      5.074k ±  1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr             2.768k ± 0%      2.773k ±  1%       ~ (p=0.190 n=6)
NullableUnionConverterDecode/slice           2.710k ± 1%      2.705k ±  2%       ~ (p=0.485 n=6)
EmbeddedValDecode                            1.348k ± 1%      1.335k ±  2%       ~ (p=0.485 n=6)
EmbeddedPtrDecode                            1.357k ± 1%      1.347k ±  2%       ~ (p=0.699 n=6)
EmbeddedValEncode                            1.256k ± 5%      1.253k ±  2%       ~ (p=0.221 n=6)
EmbeddedPtrEncode                            1.234k ± 2%      1.233k ±  0%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/10              5.090k ± 1%      5.081k ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100             36.94k ± 0%      36.90k ±  0%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/1000            359.0k ± 0%      358.2k ±  0%       ~ (p=0.180 n=6)
EnumEncode/symbols=3/index=0                 1.165k ± 6%      1.199k ±  3%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=2                 1.223k ± 7%      1.226k ±  1%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0               1.147k ± 2%      1.147k ±  3%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=99              5.406k ± 1%      5.403k ±  1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10                  19.62k ± 2%      19.77k ±  2%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/100                 173.3k ± 2%      174.2k ±  4%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000                2.089M ± 5%      2.139M ±  3%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/10                    9.333k ± 1%      9.342k ±  2%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                   69.02k ± 0%      69.11k ±  0%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/1000                  756.3k ± 0%      755.5k ±  0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/10                          11.95k ± 1%      11.96k ±  2%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                         94.74k ± 0%      94.68k ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                        945.8k ± 0%      945.0k ±  0%       ~ (p=0.485 n=6)
SuperheroDecode                              3.934k ± 1%      3.923k ±  1%       ~ (p=0.937 n=6)
SuperheroEncode                              3.256k ± 1%      3.263k ±  0%       ~ (p=0.485 n=6)
PartialSuperheroDecode                       1.713k ± 1%      1.713k ±  1%       ~ (p=0.974 n=6)
SuperheroGenericDecode                       40.96k ± 2%      40.86k ±  1%       ~ (p=0.818 n=6)
SuperheroReadNext                            15.27k ± 1%      15.46k ±  4%       ~ (p=0.240 n=6)
SuperheroGenericEncode                       30.64k ± 1%      30.40k ±  2%       ~ (p=0.589 n=6)
SuperheroWriteFlush                          2.854k ± 1%      2.855k ±  1%       ~ (p=1.000 n=6)
MapDecode/n=10                               41.77k ± 1%      41.69k ±  0%       ~ (p=0.699 n=6)
MapDecode/n=50                               181.9k ± 1%      182.0k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=200                              811.6k ± 1%      814.0k ±  1%       ~ (p=0.310 n=6)
MapGenericDecode/n=10                        125.9k ± 1%      125.5k ±  1%       ~ (p=0.699 n=6)
MapGenericDecode/n=50                        568.9k ± 1%      571.9k ±  1%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                       2.355M ± 1%      2.348M ±  1%       ~ (p=0.310 n=6)
DecodeSlabSize/128                           70.04k ± 1%      69.84k ±  0%       ~ (p=0.240 n=6)
DecodeSlabSize/512                           65.74k ± 1%      65.63k ±  0%       ~ (p=0.513 n=6)
DecodeSlabSize/1024                          64.97k ± 1%      64.92k ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/4096                          64.65k ± 0%      64.72k ±  1%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                       49.76k ± 0%      49.81k ±  0%       ~ (p=0.180 n=6)
EncodeWriteBufSize/512                       49.43k ± 0%      49.43k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/1024                      49.42k ± 0%      49.42k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                      49.41k ± 0%      49.40k ±  0%       ~ (p=0.310 n=6)
DecodeReadBufSize/128                        77.51k ± 1%      77.48k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/512                        69.65k ± 0%      69.50k ±  0%       ~ (p=0.093 n=6)
DecodeReadBufSize/1024                       68.19k ± 1%      68.17k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/4096                       67.94k ± 2%      68.05k ±  2%       ~ (p=0.485 n=6)
NullableUnionPtrDecode                        990.9 ± 2%       991.2 ±  2%       ~ (p=0.623 n=6)
NullableUnionSliceDecode                     1.108k ± 2%      1.131k ±  2%       ~ (p=0.240 n=6)
SkipUnionRecordDecode                        1.638k ± 1%      1.625k ±  4%       ~ (p=0.288 n=6)
SkipRecursiveUnionDecode                     5.213k ± 0%      5.191k ±  0%       ~ (p=0.310 n=6)
RecursiveRecordDecode                        75.69k ± 1%      75.38k ±  1%       ~ (p=0.394 n=6)
RecursiveArrayDecode                         244.0k ± 2%      242.7k ±  1%       ~ (p=0.093 n=6)
ResolvedRecordDecode                         1.882k ± 1%      1.882k ±  1%       ~ (p=0.905 n=6)
RecursiveReadNext                            2.475M ± 6%      2.459M ±  4%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array                  2.595M ± 0%      2.597M ±  1%       ~ (p=0.394 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.818 n=6)
LargeBlockDecode/generic_array               83.37M ± 0%      83.33M ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                         85.78M ± 0%      85.80M ±  0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                 85.06k ± 1%      85.16k ±  1%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32                85.97k ± 2%      85.95k ±  1%       ~ (p=0.937 n=6)
UnionGenericDecode                           16.59k ± 2%      16.60k ±  2%       ~ (p=0.974 n=6)
UnionGenericEncode                           10.20k ± 1%      10.16k ±  1%       ~ (p=0.310 n=6)
UnionMapStructDecode                         13.42k ± 1%      13.37k ±  2%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/registered         3.854k ± 1%      3.842k ±  2%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/unregistered       12.59k ± 1%      12.63k ±  1%       ~ (p=0.937 n=6)
CodecBuildDisableCaching                     50.28k ± 4%      50.40k ±  5%       ~ (p=0.937 n=6)
SchemaParse                                  537.7k ± 1%      537.6k ±  1%       ~ (p=0.937 n=6)
geomean                                      19.71k           19.71k        -0.02%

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
ArrayDecode_Int32_1B/n=1000                835.0 ±  0%       835.5 ±  0%       ~ (p=0.472 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                858.0 ±  0%       857.5 ±  1%       ~ (p=0.920 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              873.0 ±  1%       875.0 ±  1%       ~ (p=0.407 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                862.5 ±  0%       863.5 ±  1%       ~ (p=0.472 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                913.0 ±  0%       911.5 ±  2%       ~ (p=0.690 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.000Ki ±  1%     1.003Ki ±  2%       ~ (p=0.725 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 833.0 ±  0%       834.0 ±  0%       ~ (p=0.578 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 862.0 ±  0%       863.0 ±  0%       ~ (p=0.374 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    819.5 ±  0%       820.0 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.551Ki ±  1%     9.567Ki ±  1%       ~ (p=0.556 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.351Ki ±  0%     4.355Ki ±  0%       ~ (p=0.491 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.0 ±  0%       646.0 ±  0%       ~ (p=0.511 n=6)
MapTextUnmarshalerDecode/100             4.879Ki ±  0%     4.882Ki ±  0%       ~ (p=0.853 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.82Ki ±  0%       ~ (p=0.197 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.53Ki ±  1%     15.48Ki ±  1%       ~ (p=0.924 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.508Ki ±  0%     2.506Ki ±  0%       ~ (p=0.210 n=6)
MapTimeKeyEncode/1000                    31.05Ki ±  2%     31.30Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  2%       51.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.010Ki ±  0%     2.008Ki ±  0%       ~ (p=0.089 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.739Ki ±  0%     2.737Ki ±  0%       ~ (p=0.056 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.061 n=6)
MapDecode/n=200                          54.62Ki ±  0%     54.64Ki ±  0%       ~ (p=0.206 n=6)
MapGenericDecode/n=10                    7.767Ki ±  0%     7.770Ki ±  0%       ~ (p=0.509 n=6)
MapGenericDecode/n=50                    34.14Ki ±  0%     34.13Ki ±  0%       ~ (p=0.697 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.485 n=6)
DecodeSlabSize/128                       3.179Ki ±  0%     3.179Ki ±  0%       ~ (p=0.574 n=6)
DecodeSlabSize/512                       2.680Ki ±  0%     2.682Ki ±  0%       ~ (p=0.405 n=6)
DecodeSlabSize/1024                      2.614Ki ±  0%     2.613Ki ±  0%       ~ (p=0.463 n=6)
DecodeSlabSize/4096                      2.614Ki ±  1%     2.606Ki ±  0%  -0.30% (p=0.009 n=6)
EncodeWriteBufSize/128                     63.50 ± 12%       66.50 ±  5%       ~ (p=0.110 n=6)
EncodeWriteBufSize/512                     50.50 ± 13%       51.50 ±  9%       ~ (p=0.788 n=6)
EncodeWriteBufSize/1024                    48.00 ±  4%       49.00 ± 20%       ~ (p=0.530 n=6)
EncodeWriteBufSize/4096                    12.00 ± 17%       12.50 ±  4%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.129Ki ±  0%     4.130Ki ±  0%       ~ (p=0.361 n=6)
DecodeReadBufSize/512                    3.962Ki ±  0%     3.963Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.368Ki ±  0%     4.367Ki ±  0%       ~ (p=0.805 n=6)
DecodeReadBufSize/4096                   7.343Ki ±  1%     7.337Ki ±  1%       ~ (p=0.801 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 50%       2.000 ±  0%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.42Ki ±  0%       ~ (p=0.136 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.372 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.182 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.364 n=6)
UnionConverterEncoderBuild/2             8.045Ki ±  1%     8.041Ki ±  1%       ~ (p=0.418 n=6)
UnionConverterEncoderBuild/32            8.160Ki ±  1%     8.153Ki ±  1%       ~ (p=0.310 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.252Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.5 ±  0%       916.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ±  0%       ~ (p=0.273 n=6)
CodecBuildDisableCaching                 3.778Ki ±  0%     3.778Ki ±  0%       ~ (p=0.515 n=6)
SchemaParse                              39.92Ki ±  0%     39.93Ki ±  0%       ~ (p=0.333 n=6)
geomean                                                ²                  +0.11%               ²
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
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ± 1%      176.0 ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        25.00 ± 0%      25.00 ±  4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                        6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 9%      11.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.500 ± 7%      7.000 ± 14%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      122.0 ± 0%      122.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 3%      52.50 ±  5%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=0.182 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.364 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                 -0.05%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 1%       1.508M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.6k ± 1%       103.5k ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       66.77k ± 1%       66.89k ± 1%       ~ (p=0.818 n=6)
geomean                               218.5k            218.6k       +0.05%

                                │   base.txt   │              head.txt              │
                                │     B/op     │     B/op      vs base              │
DeflateEncode                     115.7Ki ± 6%   115.7Ki ± 6%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    29.60Ki ± 3%   29.94Ki ± 6%       ~ (p=0.909 n=6)
ZstdEncodeDecodeHighEntropyLong   34.68Ki ± 2%   34.83Ki ± 0%       ~ (p=0.621 n=6)
geomean                           49.16Ki        49.42Ki       +0.53%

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
Crc64/64KB             852.9k ± 0%       853.0k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.818 n=6)
Sum/BigEndian          53.35k ± 0%       53.34k ± 0%       ~ (p=0.699 n=6)
Sum/LittleEndian       53.35k ± 0%       53.32k ± 0%       ~ (p=0.132 n=6)
geomean                70.44k            70.43k       -0.02%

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
