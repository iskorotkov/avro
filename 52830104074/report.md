## Benchmark report

**Changes over 3%: 17 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `EmbeddedValDecode` | instructions/op | +3.81% |
| `SuperheroDecode` | instructions/op | +4.71% |
| `SuperheroEncode` | instructions/op | +5.98% |
| `SuperheroWriteFlush` | instructions/op | +6.87% |
| `DecodeSlabSize/128` | instructions/op | +6.28% |
| `DecodeSlabSize/512` | instructions/op | +6.63% |
| `DecodeSlabSize/1024` | instructions/op | +6.05% |
| `DecodeSlabSize/4096` | instructions/op | +6.00% |
| `EncodeWriteBufSize/128` | instructions/op | +8.89% |
| `EncodeWriteBufSize/512` | instructions/op | +9.19% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.20% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.21% |
| `DecodeReadBufSize/128` | instructions/op | +5.29% |
| `DecodeReadBufSize/512` | instructions/op | +5.96% |
| `DecodeReadBufSize/1024` | instructions/op | +6.11% |
| `DecodeReadBufSize/4096` | instructions/op | +6.00% |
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
ArrayEncode_Int32_1B/n=10                   1.664k ±  2%      1.665k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100                  3.272k ±  0%      3.277k ±  0%       ~ (p=0.372 n=6)
ArrayEncode_Int32_1B/n=1000                 21.88k ±  0%      21.89k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10                   1.730k ±  1%      1.748k ±  1%       ~ (p=0.093 n=6)
ArrayEncode_Int32_2B/n=100                  3.923k ±  0%      3.930k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=1000                 28.34k ±  0%      28.37k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int32_Wide/n=10                 2.051k ±  1%      2.053k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=100                7.040k ±  0%      7.046k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=1000               59.37k ±  0%      59.36k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10                   1.687k ±  2%      1.678k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=100                  3.269k ±  0%      3.257k ±  0%       ~ (p=0.041 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  1%      21.91k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                   1.732k ±  0%      1.742k ±  1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=100                  3.925k ±  0%      3.927k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.33k ±  0%      28.34k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                 2.499k ±  1%      2.497k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%      11.25k ±  0%       ~ (p=0.461 n=6)
ArrayEncode_Int64_Wide/n=1000               100.9k ±  0%      101.2k ±  0%  +0.21% (p=0.006 n=6)
ArrayDecode_Int32_1B/n=10                   3.090k ±  5%      3.046k ±  5%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=100                  5.507k ±  1%      5.505k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=1000                 35.17k ±  0%      35.15k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                   3.176k ±  0%      3.193k ±  1%       ~ (p=0.197 n=6)
ArrayDecode_Int32_2B/n=100                  8.554k ±  1%      8.544k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 71.05k ±  1%      70.97k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                 3.468k ±  1%      3.445k ±  1%       ~ (p=0.169 n=6)
ArrayDecode_Int32_Wide/n=100                12.13k ±  1%      12.12k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  1%      111.4k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                   2.931k ±  1%      2.920k ±  1%       ~ (p=0.558 n=6)
ArrayDecode_Int64_1B/n=100                  5.523k ±  0%      5.534k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000                 34.60k ±  0%      34.64k ±  0%       ~ (p=0.041 n=6)
ArrayDecode_Int64_2B/n=10                   3.338k ±  1%      3.336k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=100                  8.709k ±  0%      8.690k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=1000                 73.33k ±  0%      73.36k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10                 4.307k ±  1%      4.292k ±  1%       ~ (p=0.851 n=6)
ArrayDecode_Int64_Wide/n=100                20.63k ±  0%      20.58k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_Wide/n=1000               195.9k ±  0%      196.3k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                    2.643k ±  1%      2.641k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100                   4.484k ±  0%      4.463k ±  1%       ~ (p=0.167 n=6)
ArrayDecode_Float32/n=1000                  26.38k ±  1%      26.43k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=10                    2.748k ±  1%      2.737k ±  3%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100                   4.783k ±  1%      4.821k ±  1%       ~ (p=0.026 n=6)
ArrayDecode_Float64/n=1000                  28.93k ±  1%      28.88k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                       2.907k ±  1%      2.922k ±  1%       ~ (p=0.368 n=6)
ArrayDecode_Bool/n=100                      6.820k ±  1%      6.805k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                     48.84k ±  1%      48.83k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                     4.657k ±  1%      4.625k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=100                    20.15k ±  1%      20.14k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=1000                   183.0k ±  1%      182.3k ±  1%       ~ (p=0.310 n=6)
UnionMapEncode/long                         3.020k ±  7%      3.019k ±  4%       ~ (p=0.937 n=6)
UnionMapEncode/string                       2.658k ±  4%      2.619k ±  2%       ~ (p=0.015 n=6)
TypeConvertersDecode/hit                     571.6 ±  4%       572.0 ±  4%       ~ (p=0.937 n=6)
TypeConvertersDecode/miss                    428.8 ±  0%       428.8 ± 15%       ~ (p=1.000 n=6)
GenericDecodeWithConverter                  5.061k ±  0%      5.089k ±  1%       ~ (p=0.026 n=6)
NullableUnionConverterDecode/ptr            2.773k ±  1%      2.775k ±  1%       ~ (p=0.258 n=6)
NullableUnionConverterDecode/slice          2.709k ±  0%      2.714k ±  1%       ~ (p=0.065 n=6)
EmbeddedValDecode                           1.337k ±  2%      1.388k ±  0%  +3.81% (p=0.002 n=6)
EmbeddedPtrDecode                           1.361k ±  1%      1.378k ±  2%  +1.19% (p=0.004 n=6)
EmbeddedValEncode                           1.255k ±  6%      1.278k ±  1%       ~ (p=0.165 n=6)
EmbeddedPtrEncode                           1.257k ±  2%      1.291k ±  2%  +2.68% (p=0.002 n=6)
EnumArrayTextMarshalerEncode/10             5.071k ±  1%      5.089k ±  4%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/100            36.90k ±  0%      36.89k ±  0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000           358.3k ±  0%      358.4k ±  0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                1.195k ±  5%      1.187k ±  3%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2                1.242k ±  6%      1.238k ±  5%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0              1.160k ±  6%      1.132k ±  2%       ~ (p=0.132 n=6)
EnumEncode/symbols=100/index=99             5.405k ±  1%      5.389k ±  0%       ~ (p=0.058 n=6)
MapTextUnmarshalerDecode/10                 19.69k ±  5%      19.64k ±  3%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100                173.1k ±  5%      173.9k ±  2%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/1000               2.094M ±  4%      2.085M ±  4%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/10                   9.290k ±  0%      9.368k ±  1%  +0.84% (p=0.002 n=6)
MapTextMarshalerEncode/100                  69.03k ±  1%      69.04k ±  0%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/1000                 756.3k ±  0%      756.4k ±  0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                         11.99k ±  2%      12.06k ±  3%       ~ (p=0.394 n=6)
MapTimeKeyEncode/100                        94.79k ±  0%      94.69k ±  0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                       946.1k ±  0%      946.0k ±  0%       ~ (p=1.000 n=6)
SuperheroDecode                             3.924k ±  1%      4.109k ±  1%  +4.71% (p=0.002 n=6)
SuperheroEncode                             3.255k ±  1%      3.450k ±  1%  +5.98% (p=0.002 n=6)
PartialSuperheroDecode                      1.713k ±  1%      1.751k ±  1%  +2.19% (p=0.002 n=6)
SuperheroGenericDecode                      41.01k ±  2%      41.37k ±  1%       ~ (p=0.394 n=6)
SuperheroReadNext                           15.55k ±  2%      15.40k ±  2%       ~ (p=0.026 n=6)
SuperheroGenericEncode                      30.76k ±  3%      30.78k ±  2%       ~ (p=0.485 n=6)
SuperheroWriteFlush                         2.840k ±  1%      3.035k ±  0%  +6.87% (p=0.002 n=6)
MapDecode/n=10                              41.77k ±  1%      42.08k ±  1%       ~ (p=0.132 n=6)
MapDecode/n=50                              182.0k ±  1%      184.1k ±  1%  +1.16% (p=0.004 n=6)
MapDecode/n=200                             812.6k ±  1%      819.7k ±  0%       ~ (p=0.026 n=6)
MapGenericDecode/n=10                       125.2k ±  2%      125.9k ±  1%       ~ (p=0.589 n=6)
MapGenericDecode/n=50                       570.7k ±  2%      573.9k ±  1%       ~ (p=0.394 n=6)
MapGenericDecode/n=200                      2.347M ±  1%      2.362M ±  1%       ~ (p=0.132 n=6)
DecodeSlabSize/128                          69.79k ±  1%      74.17k ±  0%  +6.28% (p=0.002 n=6)
DecodeSlabSize/512                          65.50k ±  0%      69.84k ±  1%  +6.63% (p=0.002 n=6)
DecodeSlabSize/1024                         65.13k ±  1%      69.07k ±  0%  +6.05% (p=0.002 n=6)
DecodeSlabSize/4096                         64.75k ±  1%      68.64k ±  0%  +6.00% (p=0.002 n=6)
EncodeWriteBufSize/128                      49.81k ±  0%      54.23k ±  0%  +8.89% (p=0.002 n=6)
EncodeWriteBufSize/512                      49.46k ±  0%      54.00k ±  0%  +9.19% (p=0.002 n=6)
EncodeWriteBufSize/1024                     49.45k ±  0%      54.00k ±  0%  +9.20% (p=0.002 n=6)
EncodeWriteBufSize/4096                     49.40k ±  0%      53.95k ±  0%  +9.21% (p=0.002 n=6)
DecodeReadBufSize/128                       77.51k ±  1%      81.61k ±  0%  +5.29% (p=0.002 n=6)
DecodeReadBufSize/512                       69.54k ±  1%      73.69k ±  0%  +5.96% (p=0.002 n=6)
DecodeReadBufSize/1024                      68.11k ±  1%      72.27k ±  1%  +6.11% (p=0.002 n=6)
DecodeReadBufSize/4096                      67.97k ±  1%      72.05k ±  1%  +6.00% (p=0.002 n=6)
NullableUnionPtrDecode                       967.3 ±  3%       991.2 ±  2%       ~ (p=0.190 n=6)
NullableUnionSliceDecode                    1.131k ±  2%      1.107k ±  2%  -2.16% (p=0.009 n=6)
SkipUnionRecordDecode                       1.638k ±  1%      1.644k ±  2%       ~ (p=0.394 n=6)
SkipRecursiveUnionDecode                    5.215k ±  0%      5.233k ±  0%  +0.34% (p=0.002 n=6)
RecursiveRecordDecode                       75.42k ±  1%      77.02k ±  2%  +2.12% (p=0.002 n=6)
RecursiveArrayDecode                        243.9k ±  0%      249.1k ±  1%  +2.15% (p=0.002 n=6)
ResolvedRecordDecode                        1.882k ±  1%      1.915k ±  1%  +1.79% (p=0.002 n=6)
RecursiveReadNext                           2.508M ± 10%      2.490M ±  5%       ~ (p=0.310 n=6)
LargeBlockDecode/long_array                 2.599M ±  0%      2.597M ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      29.83M ±  0%  +5.66% (p=0.002 n=6)
LargeBlockDecode/generic_array              83.32M ±  0%      83.32M ±  0%       ~ (p=0.699 n=6)
LargeBlockDecode/map                        85.59M ±  0%      85.76M ±  0%       ~ (p=0.240 n=6)
UnionConverterEncoderBuild/2                85.71k ±  2%      85.43k ±  1%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32               85.65k ±  1%      86.27k ±  2%       ~ (p=0.132 n=6)
UnionGenericDecode                          16.60k ±  1%      16.68k ±  2%       ~ (p=0.310 n=6)
UnionGenericEncode                          10.21k ±  2%      10.24k ±  1%       ~ (p=0.589 n=6)
UnionMapStructDecode                        13.44k ±  1%      13.46k ±  1%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered        3.856k ±  1%      3.918k ±  1%  +1.61% (p=0.004 n=6)
UnionResolvedStructDecode/unregistered      12.62k ±  1%      12.57k ±  1%       ~ (p=0.394 n=6)
CodecBuildDisableCaching                    50.36k ±  3%      50.42k ±  2%       ~ (p=0.937 n=6)
SchemaParse                                 539.4k ±  2%      535.1k ±  3%       ~ (p=0.394 n=6)
geomean                                     19.72k            19.93k        +1.03%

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
ArrayDecode_Int32_1B/n=1000                836.5 ±  0%       836.0 ±  0%       ~ (p=0.364 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                861.5 ±  1%       860.0 ±  1%       ~ (p=0.827 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.0 ±  0%       878.0 ±  0%       ~ (p=0.991 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.0 ±  0%       864.0 ±  0%       ~ (p=0.561 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                918.0 ±  0%       916.5 ±  0%       ~ (p=0.368 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.5 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.010Ki ±  0%     1.013Ki ±  4%       ~ (p=0.132 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  0%       834.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 866.0 ±  0%       864.0 ±  0%       ~ (p=0.262 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.603Ki ±  0%     9.594Ki ±  0%       ~ (p=0.102 n=6)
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
EnumArrayTextMarshalerEncode/1000        4.353Ki ±  0%     4.358Ki ±  0%       ~ (p=0.797 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.5 ±  0%       645.0 ±  0%       ~ (p=0.729 n=6)
MapTextUnmarshalerDecode/100             4.892Ki ±  0%     4.898Ki ±  0%       ~ (p=0.134 n=6)
MapTextUnmarshalerDecode/1000            96.80Ki ±  0%     96.79Ki ±  0%       ~ (p=0.318 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.69Ki ±  1%     15.58Ki ±  1%       ~ (p=0.405 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/100                     2.512Ki ±  0%     2.511Ki ±  0%       ~ (p=0.297 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  2%       51.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.015Ki ±  0%     2.013Ki ±  0%       ~ (p=0.485 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.455 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.739Ki ±  0%     2.738Ki ±  0%       ~ (p=0.706 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.24Ki ±  0%       ~ (p=0.721 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.766Ki ±  0%     7.768Ki ±  0%       ~ (p=0.368 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.13Ki ±  0%       ~ (p=0.043 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.424 n=6)
DecodeSlabSize/128                       3.184Ki ±  0%     3.185Ki ±  0%       ~ (p=0.998 n=6)
DecodeSlabSize/512                       2.683Ki ±  0%     2.685Ki ±  0%       ~ (p=0.353 n=6)
DecodeSlabSize/1024                      2.617Ki ±  0%     2.617Ki ±  0%       ~ (p=0.853 n=6)
DecodeSlabSize/4096                      2.617Ki ±  0%     2.619Ki ±  0%       ~ (p=0.141 n=6)
EncodeWriteBufSize/128                     69.50 ±  4%       65.00 ±  5%       ~ (p=0.022 n=6)
EncodeWriteBufSize/512                     55.50 ±  3%       55.00 ±  4%       ~ (p=0.675 n=6)
EncodeWriteBufSize/1024                    52.50 ±  5%       51.50 ±  3%       ~ (p=0.513 n=6)
EncodeWriteBufSize/4096                    14.00 ±  7%       13.00 ±  8%       ~ (p=0.567 n=6)
DecodeReadBufSize/128                    4.133Ki ±  0%     4.133Ki ±  0%       ~ (p=0.989 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.967Ki ±  0%       ~ (p=0.184 n=6)
DecodeReadBufSize/1024                   4.371Ki ±  0%     4.372Ki ±  0%       ~ (p=0.119 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=0.753 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.022 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.786 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=0.455 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.621 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.680 n=6)
UnionConverterEncoderBuild/2             8.049Ki ±  0%     8.056Ki ±  0%       ~ (p=0.619 n=6)
UnionConverterEncoderBuild/32            8.164Ki ±  0%     8.186Ki ±  0%       ~ (p=0.011 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=0.636 n=6)
UnionGenericEncode                         25.00 ±  4%       25.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.5 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.778Ki ±  0%       ~ (p=0.697 n=6)
SchemaParse                              39.94Ki ±  0%     39.94Ki ±  0%       ~ (p=0.784 n=6)
geomean                                                ²                  -0.30%               ²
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
MapGenericDecode/n=10                     176.0 ± 0%      176.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ±  4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                        6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 14%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 1%      123.0 ±  0%       ~ (p=0.455 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 4%      52.00 ±  6%       ~ (p=0.621 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.680 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ±  0%       ~ (p=0.455 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                 -0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.506M ± 1%       1.512M ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeLowEntropyLong        103.2k ± 2%       103.9k ± 0%       ~ (p=0.240 n=6)
ZstdEncodeDecodeHighEntropyLong       67.63k ± 2%       67.58k ± 2%       ~ (p=0.937 n=6)
geomean                               219.1k            219.8k       +0.33%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 21%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    29.92Ki ± 3%   30.94Ki ±  5%       ~ (p=0.390 n=6)
ZstdEncodeDecodeHighEntropyLong   35.35Ki ± 2%   35.29Ki ±  2%       ~ (p=0.621 n=6)
geomean                           50.64Ki        51.19Ki        +1.07%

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
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.240 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.554 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.310 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.558 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.818 n=6)
geomean                70.45k            70.45k       +0.01%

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
EncodeSmall              1.030k ± 0%       1.032k ± 0%       ~ (p=0.370 n=6)
EncodeRecord             1.290k ± 1%       1.313k ± 1%  +1.79% (p=0.002 n=6)
AppendEncodeSmall         863.2 ± 0%        863.3 ± 0%       ~ (p=0.052 n=6)
AppendEncodeRecord       1.105k ± 0%       1.123k ± 0%  +1.56% (p=0.002 n=6)
geomean                  1.061k            1.070k       +0.88%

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
