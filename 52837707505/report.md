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
ArrayEncode_Int32_1B/n=10                    1.670k ± 1%      1.661k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=100                   3.274k ± 1%      3.280k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%      21.85k ±  0%       ~ (p=0.015 n=6)
ArrayEncode_Int32_2B/n=10                    1.739k ± 1%      1.752k ±  1%       ~ (p=0.329 n=6)
ArrayEncode_Int32_2B/n=100                   3.928k ± 0%      3.924k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000                  28.38k ± 0%      28.35k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=10                  2.055k ± 1%      2.055k ±  1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=100                 7.040k ± 0%      7.049k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=1000                59.31k ± 0%      59.43k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=10                    1.677k ± 1%      1.688k ±  4%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=100                   3.262k ± 0%      3.264k ±  2%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%      21.90k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=10                    1.729k ± 1%      1.727k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=100                   3.921k ± 0%      3.930k ±  0%       ~ (p=0.556 n=6)
ArrayEncode_Int64_2B/n=1000                  28.37k ± 0%      28.37k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                  2.494k ± 1%      2.495k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                 11.24k ± 0%      11.23k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%      101.1k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                    3.129k ± 3%      3.124k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                   5.532k ± 1%      5.520k ±  1%       ~ (p=0.667 n=6)
ArrayDecode_Int32_1B/n=1000                  35.18k ± 0%      35.18k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10                    3.174k ± 1%      3.170k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                   8.542k ± 0%      8.543k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                  71.07k ± 0%      71.05k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                  3.448k ± 1%      3.456k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=100                 12.10k ± 0%      12.10k ±  0%       ~ (p=0.729 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 0%      111.4k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                    2.925k ± 1%      2.931k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=100                   5.514k ± 1%      5.526k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000                  34.62k ± 1%      34.66k ±  0%  +0.11% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10                    3.333k ± 0%      3.354k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Int64_2B/n=100                   8.691k ± 1%      8.721k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_2B/n=1000                  73.40k ± 1%      73.39k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10                  4.305k ± 0%      4.303k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=100                 20.58k ± 0%      20.61k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000                196.5k ± 0%      196.6k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=10                     2.643k ± 1%      2.653k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                    4.461k ± 1%      4.455k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                   26.42k ± 0%      26.39k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=10                     2.756k ± 1%      2.765k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=100                    4.806k ± 1%      4.816k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000                   29.04k ± 1%      29.06k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                        2.922k ± 1%      2.925k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                       6.820k ± 1%      6.831k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                      48.91k ± 1%      48.90k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                      4.654k ± 1%      4.651k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                     20.14k ± 0%      20.17k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=1000                    183.5k ± 1%      183.0k ±  1%       ~ (p=0.240 n=6)
UnionMapEncode/long                          3.091k ± 5%      3.020k ±  3%       ~ (p=0.093 n=6)
UnionMapEncode/string                        2.726k ± 2%      2.671k ±  4%       ~ (p=0.180 n=6)
TypeConvertersDecode/hit                      572.7 ± 3%       571.4 ±  1%       ~ (p=0.853 n=6)
TypeConvertersDecode/miss                     428.8 ± 0%       428.9 ± 15%       ~ (p=0.247 n=6)
GenericDecodeWithConverter                   5.079k ± 1%      5.131k ±  1%       ~ (p=0.026 n=6)
NullableUnionConverterDecode/ptr             2.777k ± 3%      2.774k ±  1%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/slice           2.707k ± 0%      2.708k ±  2%       ~ (p=0.818 n=6)
EmbeddedValDecode                            1.339k ± 2%      1.339k ±  2%       ~ (p=0.855 n=6)
EmbeddedPtrDecode                            1.349k ± 2%      1.349k ±  2%       ~ (p=0.985 n=6)
EmbeddedValEncode                            1.255k ± 6%      1.258k ± 10%       ~ (p=0.818 n=6)
EmbeddedPtrEncode                            1.236k ± 6%      1.235k ±  6%       ~ (p=0.569 n=6)
EnumArrayTextMarshalerEncode/10              5.096k ± 2%      5.070k ±  2%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.96k ± 0%      36.92k ±  0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000            358.6k ± 0%      358.5k ±  0%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0                 1.222k ± 5%      1.205k ±  6%       ~ (p=0.180 n=6)
EnumEncode/symbols=3/index=2                 1.245k ± 7%      1.250k ±  5%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0               1.162k ± 4%      1.142k ±  6%       ~ (p=0.084 n=6)
EnumEncode/symbols=100/index=99              5.422k ± 1%      5.399k ±  2%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/10                  19.84k ± 2%      20.09k ±  3%       ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/100                 174.1k ± 1%      174.7k ±  0%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/1000                2.160M ± 3%      2.168M ±  3%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                    9.335k ± 4%      9.304k ±  0%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                   69.02k ± 0%      69.13k ±  0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                  756.6k ± 0%      755.8k ±  0%       ~ (p=0.485 n=6)
MapTimeKeyEncode/10                          11.97k ± 2%      12.02k ±  1%       ~ (p=0.394 n=6)
MapTimeKeyEncode/100                         94.69k ± 0%      94.68k ±  0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/1000                        946.8k ± 0%      945.0k ±  1%       ~ (p=0.394 n=6)
SuperheroDecode                              3.943k ± 1%      3.947k ±  0%       ~ (p=0.699 n=6)
SuperheroEncode                              3.269k ± 1%      3.269k ±  1%       ~ (p=0.619 n=6)
PartialSuperheroDecode                       1.706k ± 1%      1.705k ±  1%       ~ (p=0.699 n=6)
SuperheroGenericDecode                       41.19k ± 1%      40.97k ±  2%       ~ (p=0.818 n=6)
SuperheroReadNext                            15.55k ± 2%      15.62k ±  5%       ~ (p=0.394 n=6)
SuperheroGenericEncode                       30.46k ± 1%      30.62k ±  2%       ~ (p=0.818 n=6)
SuperheroWriteFlush                          2.843k ± 1%      2.844k ±  1%       ~ (p=0.699 n=6)
MapDecode/n=10                               41.99k ± 1%      41.91k ±  1%       ~ (p=0.485 n=6)
MapDecode/n=50                               182.1k ± 1%      181.6k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=200                              811.7k ± 1%      814.5k ±  1%       ~ (p=0.180 n=6)
MapGenericDecode/n=10                        127.2k ± 1%      125.9k ±  2%       ~ (p=0.240 n=6)
MapGenericDecode/n=50                        573.4k ± 1%      573.1k ±  2%       ~ (p=0.818 n=6)
MapGenericDecode/n=200                       2.357M ± 1%      2.378M ±  2%       ~ (p=0.310 n=6)
DecodeSlabSize/128                           70.07k ± 1%      70.18k ±  0%       ~ (p=0.589 n=6)
DecodeSlabSize/512                           65.99k ± 0%      65.86k ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/1024                          65.12k ± 0%      65.07k ±  1%       ~ (p=0.589 n=6)
DecodeSlabSize/4096                          64.78k ± 0%      64.70k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/128                       49.87k ± 0%      49.88k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/512                       49.50k ± 0%      49.50k ±  0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/1024                      49.48k ± 0%      49.49k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                      49.46k ± 0%      49.45k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                        77.72k ± 0%      77.92k ±  0%       ~ (p=0.015 n=6)
DecodeReadBufSize/512                        69.68k ± 0%      69.74k ±  1%       ~ (p=0.699 n=6)
DecodeReadBufSize/1024                       68.05k ± 1%      68.49k ±  1%       ~ (p=0.026 n=6)
DecodeReadBufSize/4096                       68.22k ± 1%      68.16k ±  1%       ~ (p=0.589 n=6)
NullableUnionPtrDecode                        990.7 ± 2%       991.7 ±  2%       ~ (p=0.323 n=6)
NullableUnionSliceDecode                     1.121k ± 3%      1.112k ±  2%       ~ (p=1.000 n=6)
SkipUnionRecordDecode                        1.632k ± 1%      1.640k ±  1%       ~ (p=0.452 n=6)
SkipRecursiveUnionDecode                     5.217k ± 0%      5.219k ±  0%       ~ (p=0.310 n=6)
RecursiveRecordDecode                        75.27k ± 1%      75.47k ±  2%       ~ (p=0.310 n=6)
RecursiveArrayDecode                         244.3k ± 1%      243.6k ±  0%       ~ (p=0.699 n=6)
ResolvedRecordDecode                         1.882k ± 1%      1.882k ±  1%       ~ (p=0.699 n=6)
RecursiveReadNext                            2.470M ± 6%      2.515M ±  6%       ~ (p=0.394 n=6)
LargeBlockDecode/long_array                  2.600M ± 0%      2.595M ±  0%       ~ (p=0.240 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array               83.33M ± 0%      83.32M ±  0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                         85.73M ± 0%      85.75M ±  0%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/2                 85.74k ± 3%      85.45k ±  1%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32                86.00k ± 2%      86.63k ±  2%       ~ (p=0.699 n=6)
UnionGenericDecode                           16.59k ± 1%      16.60k ±  2%       ~ (p=0.589 n=6)
UnionGenericEncode                           10.19k ± 2%      10.22k ±  2%       ~ (p=0.937 n=6)
UnionMapStructDecode                         13.65k ± 3%      13.47k ±  2%       ~ (p=0.485 n=6)
UnionResolvedStructDecode/registered         3.875k ± 1%      3.874k ±  2%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/unregistered       12.65k ± 1%      12.61k ±  1%       ~ (p=0.485 n=6)
CodecBuildDisableCaching                     49.81k ± 1%      50.85k ±  4%       ~ (p=0.009 n=6)
SchemaParse                                  542.6k ± 2%      539.1k ±  1%       ~ (p=0.394 n=6)
geomean                                      19.76k           19.76k        +0.01%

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
ArrayDecode_Int32_1B/n=1000                840.5 ±  0%       841.0 ±  0%       ~ (p=0.182 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                867.0 ±  0%       867.0 ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              886.0 ±  0%       886.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                872.0 ±  0%       872.5 ±  1%       ~ (p=0.455 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                931.0 ±  0%       932.5 ±  0%       ~ (p=0.167 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.039Ki ±  1%     1.044Ki ±  1%       ~ (p=0.361 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 838.0 ±  0%       838.0 ±  0%       ~ (p=0.974 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 871.0 ±  0%       873.0 ±  0%       ~ (p=0.152 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    822.0 ±  0%       822.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.700Ki ±  0%     9.700Ki ±  0%       ~ (p=1.000 n=6)
UnionMapEncode/long                        2.000 ± 50%       2.000 ±  0%       ~ (p=0.455 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.372Ki ±  0%     4.372Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       646.0 ±  0%       ~ (p=0.470 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.888Ki ±  0%       ~ (p=0.563 n=6)
MapTextUnmarshalerDecode/1000            96.74Ki ±  0%     96.76Ki ±  0%       ~ (p=0.697 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.82Ki ±  1%     15.82Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.516Ki ±  0%     2.516Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±  2%     32.76Ki ±  0%       ~ (p=1.000 n=6)
SuperheroDecode                            52.00 ±  2%       52.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.015Ki ±  0%     2.014Ki ±  0%       ~ (p=0.437 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.743Ki ±  0%     2.743Ki ±  0%       ~ (p=0.972 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.866 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.66Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.777Ki ±  0%     7.774Ki ±  0%       ~ (p=0.413 n=6)
MapGenericDecode/n=50                    34.11Ki ±  0%     34.15Ki ±  0%       ~ (p=0.106 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                       3.190Ki ±  0%     3.190Ki ±  0%       ~ (p=0.766 n=6)
DecodeSlabSize/512                       2.690Ki ±  0%     2.689Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                      2.623Ki ±  0%     2.624Ki ±  0%       ~ (p=0.688 n=6)
DecodeSlabSize/4096                      2.619Ki ±  1%     2.623Ki ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                     76.50 ±  3%       76.00 ±  4%       ~ (p=0.747 n=6)
EncodeWriteBufSize/512                     61.00 ±  2%       61.00 ±  3%       ~ (p=0.394 n=6)
EncodeWriteBufSize/1024                    57.50 ±  4%       56.50 ±  3%       ~ (p=0.236 n=6)
EncodeWriteBufSize/4096                    15.00 ±  7%       15.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.143Ki ±  0%     4.143Ki ±  0%       ~ (p=0.777 n=6)
DecodeReadBufSize/512                    3.973Ki ±  0%     3.972Ki ±  0%       ~ (p=0.892 n=6)
DecodeReadBufSize/1024                   4.376Ki ±  0%     4.376Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.347Ki ±  0%     7.347Ki ±  0%       ~ (p=0.461 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 50%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.44Ki ±  0%     11.43Ki ±  0%       ~ (p=0.130 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.636 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.610 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.297 n=6)
UnionConverterEncoderBuild/2             8.031Ki ±  0%     8.074Ki ±  1%       ~ (p=0.331 n=6)
UnionConverterEncoderBuild/32            8.181Ki ±  1%     8.224Ki ±  1%       ~ (p=0.240 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.254Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.50 ±  2%       26.00 ±  4%       ~ (p=0.545 n=6)
UnionMapStructDecode                       917.0 ±  0%       917.0 ±  0%       ~ (p=0.636 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.781Ki ±  0%     3.781Ki ±  0%       ~ (p=0.636 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.916 n=6)
geomean                                                ²                  +0.20%               ²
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
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ±  0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±  0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ±  0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        26.00 ±  0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±  0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ±  0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 11%      9.000 ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                    8.000 ± 12%      8.000 ± 0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ±  4%      53.00 ± 2%       ~ (p=0.610 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ± 0%       ~ (p=0.297 n=6)
UnionConverterEncoderBuild/2              201.0 ±  0%      202.0 ± 0%       ~ (p=0.242 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.517M ± 1%       1.510M ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        104.1k ± 2%       105.9k ± 2%       ~ (p=0.180 n=6)
ZstdEncodeDecodeHighEntropyLong       67.68k ± 1%       67.63k ± 3%       ~ (p=0.818 n=6)
geomean                               220.2k            221.1k       +0.41%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     141.8Ki ± 19%   141.8Ki ± 19%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    34.02Ki ±  5%   35.24Ki ±  4%       ~ (p=0.041 n=6)
ZstdEncodeDecodeHighEntropyLong   35.62Ki ±  1%   35.49Ki ±  2%       ~ (p=0.416 n=6)
geomean                           55.59Ki         56.18Ki        +1.06%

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
Crc64/64KB             853.2k ± 0%       853.2k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.36k ± 0%       53.37k ± 0%       ~ (p=0.394 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.485 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.907 n=6)
Sum/LittleEndian       53.35k ± 0%       53.34k ± 0%       ~ (p=0.894 n=6)
geomean                70.45k            70.45k       -0.00%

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
