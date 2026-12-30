## Benchmark report

**Changes over 4%: 17 worse, 0 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `EmbeddedValEncode` | instructions/op | +4.46% |
| `SuperheroDecode` | instructions/op | +4.32% |
| `SuperheroEncode` | instructions/op | +5.63% |
| `SuperheroWriteFlush` | instructions/op | +6.56% |
| `DecodeSlabSize/128` | instructions/op | +6.13% |
| `DecodeSlabSize/512` | instructions/op | +6.19% |
| `DecodeSlabSize/1024` | instructions/op | +5.97% |
| `DecodeSlabSize/4096` | instructions/op | +6.46% |
| `EncodeWriteBufSize/128` | instructions/op | +9.12% |
| `EncodeWriteBufSize/512` | instructions/op | +9.22% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.22% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.23% |
| `DecodeReadBufSize/128` | instructions/op | +5.19% |
| `DecodeReadBufSize/512` | instructions/op | +5.88% |
| `DecodeReadBufSize/1024` | instructions/op | +5.90% |
| `DecodeReadBufSize/4096` | instructions/op | +5.74% |
| `LargeBlockDecode/record_array` | instructions/op | +5.67% |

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
ArrayEncode_Int32_1B/n=10                    1.671k ± 2%      1.658k ±  2%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100                   3.274k ± 0%      3.278k ±  0%       ~ (p=0.420 n=6)
ArrayEncode_Int32_1B/n=1000                  21.87k ± 0%      21.89k ±  0%       ~ (p=0.028 n=6)
ArrayEncode_Int32_2B/n=10                    1.736k ± 1%      1.730k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=100                   3.927k ± 0%      3.922k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=1000                  28.42k ± 0%      28.34k ±  0%       ~ (p=0.041 n=6)
ArrayEncode_Int32_Wide/n=10                  2.047k ± 1%      2.054k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100                 7.037k ± 0%      7.037k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=1000                59.38k ± 0%      59.47k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=10                    1.698k ± 4%      1.670k ±  2%       ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=100                   3.277k ± 1%      3.268k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000                  21.91k ± 0%      21.88k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_2B/n=10                    1.736k ± 2%      1.727k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int64_2B/n=100                   3.928k ± 1%      3.918k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=1000                  28.34k ± 0%      28.34k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10                  2.492k ± 1%      2.491k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                 11.26k ± 0%      11.24k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%      101.1k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                    3.034k ± 3%      3.043k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=100                   5.517k ± 0%      5.509k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=1000                  35.17k ± 0%      35.21k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10                    3.160k ± 1%      3.163k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=100                   8.544k ± 0%      8.522k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=1000                  71.10k ± 1%      70.89k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                  3.452k ± 0%      3.452k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 0%      12.14k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 0%      111.5k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                    2.922k ± 1%      2.914k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=100                   5.520k ± 0%      5.522k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=1000                  34.64k ± 1%      34.55k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=10                    3.321k ± 0%      3.326k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                   8.719k ± 1%      8.730k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=1000                  73.42k ± 1%      73.04k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=10                  4.281k ± 0%      4.282k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%      20.59k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=1000                195.7k ± 0%      195.7k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                     2.637k ± 0%      2.644k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100                    4.491k ± 1%      4.471k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Float32/n=1000                   26.40k ± 0%      26.26k ±  1%       ~ (p=0.041 n=6)
ArrayDecode_Float64/n=10                     2.740k ± 2%      2.724k ±  1%       ~ (p=0.143 n=6)
ArrayDecode_Float64/n=100                    4.836k ± 1%      4.817k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=1000                   28.93k ± 1%      28.95k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                        2.885k ± 1%      2.890k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                       6.821k ± 0%      6.836k ±  0%       ~ (p=0.260 n=6)
ArrayDecode_Bool/n=1000                      48.93k ± 0%      48.61k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                      4.616k ± 1%      4.623k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=100                     20.14k ± 1%      20.18k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_String/n=1000                    183.1k ± 1%      183.1k ±  1%       ~ (p=1.000 n=6)
UnionMapEncode/long                          3.019k ± 8%      2.967k ±  5%       ~ (p=0.310 n=6)
UnionMapEncode/string                        2.645k ± 5%      2.579k ±  7%       ~ (p=0.240 n=6)
TypeConvertersDecode/hit                      573.4 ± 3%       572.1 ±  1%       ~ (p=0.619 n=6)
TypeConvertersDecode/miss                     428.8 ± 0%       428.9 ± 15%       ~ (p=0.903 n=6)
GenericDecodeWithConverter                   5.064k ± 1%      5.087k ±  1%       ~ (p=0.132 n=6)
NullableUnionConverterDecode/ptr             2.770k ± 2%      2.769k ±  0%       ~ (p=0.699 n=6)
NullableUnionConverterDecode/slice           2.702k ± 1%      2.700k ±  1%       ~ (p=0.485 n=6)
EmbeddedValDecode                            1.335k ± 2%      1.363k ±  2%  +2.11% (p=0.002 n=6)
EmbeddedPtrDecode                            1.357k ± 1%      1.374k ±  2%  +1.32% (p=0.002 n=6)
EmbeddedValEncode                            1.232k ± 3%      1.287k ±  2%  +4.46% (p=0.004 n=6)
EmbeddedPtrEncode                            1.256k ± 2%      1.289k ±  2%  +2.61% (p=0.009 n=6)
EnumArrayTextMarshalerEncode/10              5.045k ± 2%      5.037k ±  1%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.86k ± 0%      36.87k ±  0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000            357.8k ± 0%      358.0k ±  0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                 1.183k ± 5%      1.198k ±  3%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=2                 1.229k ± 6%      1.224k ±  8%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0               1.134k ± 7%      1.142k ±  3%       ~ (p=0.729 n=6)
EnumEncode/symbols=100/index=99              5.375k ± 2%      5.375k ±  1%       ~ (p=0.563 n=6)
MapTextUnmarshalerDecode/10                  19.60k ± 2%      19.48k ±  1%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/100                 173.5k ± 5%      172.1k ±  4%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000                2.161M ± 4%      2.105M ±  4%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                    9.342k ± 1%      9.301k ±  1%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/100                   68.98k ± 1%      69.10k ±  0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                  755.6k ± 0%      755.8k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                          11.87k ± 1%      11.92k ±  2%       ~ (p=0.093 n=6)
MapTimeKeyEncode/100                         94.70k ± 0%      94.72k ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                        944.1k ± 0%      943.4k ±  0%       ~ (p=0.015 n=6)
SuperheroDecode                              3.934k ± 1%      4.104k ±  1%  +4.32% (p=0.002 n=6)
SuperheroEncode                              3.258k ± 1%      3.442k ±  1%  +5.63% (p=0.002 n=6)
PartialSuperheroDecode                       1.711k ± 1%      1.749k ±  1%  +2.27% (p=0.002 n=6)
SuperheroGenericDecode                       40.73k ± 1%      40.88k ±  1%       ~ (p=0.699 n=6)
SuperheroReadNext                            15.28k ± 2%      15.30k ±  2%       ~ (p=0.937 n=6)
SuperheroGenericEncode                       30.58k ± 1%      30.45k ±  2%       ~ (p=0.589 n=6)
SuperheroWriteFlush                          2.852k ± 0%      3.039k ±  1%  +6.56% (p=0.002 n=6)
MapDecode/n=10                               41.48k ± 1%      41.90k ±  1%  +1.02% (p=0.002 n=6)
MapDecode/n=50                               182.0k ± 1%      183.3k ±  1%       ~ (p=0.093 n=6)
MapDecode/n=200                              810.1k ± 0%      817.5k ±  1%  +0.91% (p=0.004 n=6)
MapGenericDecode/n=10                        124.8k ± 1%      125.1k ±  1%       ~ (p=0.485 n=6)
MapGenericDecode/n=50                        571.2k ± 2%      573.0k ±  1%       ~ (p=0.394 n=6)
MapGenericDecode/n=200                       2.352M ± 1%      2.364M ±  1%       ~ (p=0.310 n=6)
DecodeSlabSize/128                           69.51k ± 0%      73.76k ±  0%  +6.13% (p=0.002 n=6)
DecodeSlabSize/512                           65.42k ± 1%      69.47k ±  1%  +6.19% (p=0.002 n=6)
DecodeSlabSize/1024                          64.87k ± 1%      68.75k ±  0%  +5.97% (p=0.002 n=6)
DecodeSlabSize/4096                          64.48k ± 1%      68.64k ±  0%  +6.46% (p=0.002 n=6)
EncodeWriteBufSize/128                       49.66k ± 0%      54.20k ±  0%  +9.12% (p=0.002 n=6)
EncodeWriteBufSize/512                       49.36k ± 0%      53.91k ±  0%  +9.22% (p=0.002 n=6)
EncodeWriteBufSize/1024                      49.36k ± 0%      53.91k ±  0%  +9.22% (p=0.002 n=6)
EncodeWriteBufSize/4096                      49.33k ± 0%      53.88k ±  0%  +9.23% (p=0.002 n=6)
DecodeReadBufSize/128                        77.35k ± 1%      81.36k ±  1%  +5.19% (p=0.002 n=6)
DecodeReadBufSize/512                        69.44k ± 0%      73.53k ±  0%  +5.88% (p=0.002 n=6)
DecodeReadBufSize/1024                       67.97k ± 1%      71.98k ±  0%  +5.90% (p=0.002 n=6)
DecodeReadBufSize/4096                       67.96k ± 0%      71.86k ±  1%  +5.74% (p=0.002 n=6)
NullableUnionPtrDecode                        990.8 ± 2%       990.9 ±  2%       ~ (p=0.818 n=6)
NullableUnionSliceDecode                     1.121k ± 1%      1.109k ±  4%       ~ (p=0.667 n=6)
SkipUnionRecordDecode                        1.637k ± 1%      1.654k ±  0%       ~ (p=0.063 n=6)
SkipRecursiveUnionDecode                     5.210k ± 0%      5.227k ±  0%       ~ (p=0.132 n=6)
RecursiveRecordDecode                        75.15k ± 1%      77.08k ±  1%  +2.57% (p=0.002 n=6)
RecursiveArrayDecode                         242.8k ± 1%      250.8k ±  1%  +3.31% (p=0.002 n=6)
ResolvedRecordDecode                         1.881k ± 1%      1.891k ±  1%  +0.50% (p=0.002 n=6)
RecursiveReadNext                            2.475M ± 4%      2.442M ±  3%       ~ (p=0.818 n=6)
LargeBlockDecode/long_array                  2.600M ± 0%      2.597M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      29.83M ±  0%  +5.67% (p=0.002 n=6)
LargeBlockDecode/generic_array               83.42M ± 0%      83.44M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                         85.71M ± 0%      85.73M ±  0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                 85.44k ± 1%      85.32k ±  2%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32                84.41k ± 2%      85.03k ±  1%       ~ (p=0.240 n=6)
UnionGenericDecode                           16.55k ± 2%      16.60k ±  1%       ~ (p=0.589 n=6)
UnionGenericEncode                           10.13k ± 2%      10.23k ±  3%       ~ (p=0.589 n=6)
UnionMapStructDecode                         13.40k ± 1%      13.39k ±  1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered         3.830k ± 1%      3.874k ±  2%  +1.16% (p=0.002 n=6)
UnionResolvedStructDecode/unregistered       12.55k ± 2%      12.62k ±  1%       ~ (p=0.132 n=6)
CodecBuildDisableCaching                     50.27k ± 4%      50.27k ±  1%       ~ (p=0.699 n=6)
SchemaParse                                  539.1k ± 1%      538.7k ±  2%       ~ (p=0.937 n=6)
geomean                                      19.69k           19.88k        +0.95%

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
ArrayDecode_Int32_2B/n=1000                850.0 ±  0%       850.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              865.0 ±  0%       865.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.0 ±  0%       855.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                896.5 ±  0%       898.0 ±  1%       ~ (p=0.370 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              993.0 ±  1%       993.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 829.0 ±  0%       829.5 ±  0%       ~ (p=0.924 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 854.5 ±  0%       854.5 ±  0%       ~ (p=0.654 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ±  0%       818.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.457Ki ±  0%     9.454Ki ±  0%       ~ (p=1.000 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.345Ki ±  0%     4.344Ki ±  0%       ~ (p=0.675 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.0 ±  0%       ~ (p=0.636 n=6)
MapTextUnmarshalerDecode/100             4.882Ki ±  0%     4.883Ki ±  0%       ~ (p=0.760 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.82Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.25Ki ±  0%     15.29Ki ±  0%       ~ (p=0.121 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.501Ki ±  0%     2.501Ki ±  0%       ~ (p=0.727 n=6)
MapTimeKeyEncode/1000                    30.62Ki ±  2%     30.62Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            50.00 ±  0%       50.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.007Ki ±  0%     2.008Ki ±  0%       ~ (p=0.318 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.734Ki ±  0%     2.734Ki ±  0%       ~ (p=0.801 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.411 n=6)
MapDecode/n=200                          54.61Ki ±  0%     54.62Ki ±  0%       ~ (p=0.935 n=6)
MapGenericDecode/n=10                    7.758Ki ±  0%     7.761Ki ±  0%       ~ (p=0.372 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.14Ki ±  0%       ~ (p=0.621 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.333 n=6)
DecodeSlabSize/128                       3.172Ki ±  0%     3.171Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                       2.672Ki ±  0%     2.672Ki ±  0%       ~ (p=0.288 n=6)
DecodeSlabSize/1024                      2.606Ki ±  0%     2.605Ki ±  0%       ~ (p=0.734 n=6)
DecodeSlabSize/4096                      2.602Ki ±  0%     2.604Ki ±  0%       ~ (p=0.229 n=6)
EncodeWriteBufSize/128                     54.00 ±  2%       53.50 ±  3%       ~ (p=0.740 n=6)
EncodeWriteBufSize/512                     42.50 ±  6%       42.50 ±  4%       ~ (p=0.535 n=6)
EncodeWriteBufSize/1024                    41.00 ±  2%       41.00 ±  2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    10.00 ± 10%       11.00 ±  9%       ~ (p=0.567 n=6)
DecodeReadBufSize/128                    4.121Ki ±  0%     4.120Ki ±  0%       ~ (p=0.364 n=6)
DecodeReadBufSize/512                    3.955Ki ±  0%     3.955Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.360Ki ±  0%     4.360Ki ±  0%       ~ (p=0.455 n=6)
DecodeReadBufSize/4096                   7.329Ki ±  0%     7.330Ki ±  0%       ~ (p=0.567 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.42Ki ±  0%       ~ (p=0.149 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.253 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.331 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.065Ki ±  0%     8.042Ki ±  0%       ~ (p=0.143 n=6)
UnionConverterEncoderBuild/32            8.155Ki ±  1%     8.149Ki ±  1%       ~ (p=0.818 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.253Ki ±  0%       ~ (p=0.242 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ±  0%       915.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     898.5 ±  0%       899.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.776Ki ±  0%     3.777Ki ±  0%       ~ (p=0.197 n=6)
SchemaParse                              39.94Ki ±  0%     39.94Ki ±  0%       ~ (p=0.606 n=6)
geomean                                                ²                  +0.07%               ²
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
LargeBlockDecode/record_array             53.00 ± 4%      53.50 ± 3%       ~ (p=0.331 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.0 ± 0%       ~ (p=0.567 n=6)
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
DeflateEncode                         1.517M ± 1%       1.508M ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeLowEntropyLong        103.3k ± 1%       104.2k ± 1%       ~ (p=0.065 n=6)
ZstdEncodeDecodeHighEntropyLong       66.28k ± 3%       67.14k ± 1%       ~ (p=0.310 n=6)
geomean                               218.2k            219.3k       +0.51%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     97.60Ki ± 11%   97.60Ki ± 11%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    28.07Ki ±  2%   28.95Ki ±  3%       ~ (p=0.063 n=6)
ZstdEncodeDecodeHighEntropyLong   34.03Ki ±  3%   34.69Ki ±  2%       ~ (p=0.054 n=6)
geomean                           45.34Ki         46.10Ki        +1.67%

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
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.221 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.132 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=1.000 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.699 n=6)
geomean                70.44k            70.45k       +0.00%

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
