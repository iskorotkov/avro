## Benchmark report

**Changes over 3%: 66 up, 6 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `ArrayDecode_Int32_1B/n=10` | instructions/op | +14.25% |
| `ArrayDecode_Int32_1B/n=100` | instructions/op | +7.46% |
| `ArrayDecode_Int32_1B/n=1000` | instructions/op | +8.42% |
| `ArrayDecode_Int32_2B/n=10` | instructions/op | +11.01% |
| `ArrayDecode_Int32_2B/n=100` | instructions/op | +5.08% |
| `ArrayDecode_Int32_2B/n=1000` | instructions/op | +4.01% |
| `ArrayDecode_Int32_Wide/n=10` | instructions/op | +10.14% |
| `ArrayDecode_Int32_Wide/n=100` | instructions/op | +3.59% |
| `ArrayDecode_Int64_1B/n=1000` | instructions/op | +3.91% |
| `ArrayDecode_Int64_2B/n=10` | instructions/op | +11.88% |
| `ArrayDecode_Int64_2B/n=100` | instructions/op | +5.28% |
| `ArrayDecode_Int64_2B/n=1000` | instructions/op | +6.49% |
| `ArrayDecode_Int64_Wide/n=10` | instructions/op | +10.09% |
| `ArrayDecode_Int64_Wide/n=100` | instructions/op | +3.65% |
| `ArrayDecode_Int64_Wide/n=1000` | instructions/op | +5.05% |
| `ArrayDecode_Float32/n=10` | instructions/op | +10.33% |
| `ArrayDecode_Float32/n=100` | instructions/op | +9.42% |
| `ArrayDecode_Float32/n=1000` | instructions/op | +11.84% |
| `ArrayDecode_Float64/n=10` | instructions/op | +12.42% |
| `ArrayDecode_Float64/n=100` | instructions/op | +7.78% |
| `ArrayDecode_Float64/n=1000` | instructions/op | +10.49% |
| `ArrayDecode_Bool/n=10` | instructions/op | +7.74% |
| `ArrayDecode_Bool/n=100` | instructions/op | +4.84% |
| `ArrayDecode_Bool/n=1000` | instructions/op | +5.68% |
| `ArrayDecode_String/n=100` | instructions/op | -6.76% |
| `ArrayDecode_String/n=1000` | instructions/op | -6.90% |
| `MapTextUnmarshalerDecode/10` | instructions/op | +10.18% |
| `MapTextUnmarshalerDecode/100` | instructions/op | +14.97% |
| `MapTextUnmarshalerDecode/1000` | instructions/op | +8.61% |
| `MapTextMarshalerEncode/10` | instructions/op | +7.10% |
| `MapTextMarshalerEncode/100` | instructions/op | +6.91% |
| `MapTextMarshalerEncode/1000` | instructions/op | +6.67% |
| `MapTimeKeyEncode/10` | instructions/op | +4.74% |
| `MapTimeKeyEncode/100` | instructions/op | +6.37% |
| `MapTimeKeyEncode/1000` | instructions/op | +6.84% |
| `SuperheroDecode` | instructions/op | +8.69% |
| `SkipRecursiveUnionDecode` | instructions/op | +32.27% |
| `UnionConverterEncoderBuild/2` | instructions/op | +5.79% |
| `UnionConverterEncoderBuild/32` | instructions/op | +4.88% |
| `ArrayDecode_Int32_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=1000` | B/op | +15.90% |
| `ArrayDecode_Int32_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=1000` | B/op | +15.58% |
| `ArrayDecode_Int32_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=1000` | B/op | +14.91% |
| `ArrayDecode_Int64_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=1000` | B/op | +15.73% |
| `ArrayDecode_Int64_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=1000` | B/op | +16.43% |
| `ArrayDecode_Int64_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_Wide/n=100` | B/op | +16.07% |
| `ArrayDecode_Float32/n=10` | B/op | +16.09% |
| `ArrayDecode_Float32/n=100` | B/op | +16.09% |
| `ArrayDecode_Float32/n=1000` | B/op | +16.29% |
| `ArrayDecode_Float64/n=10` | B/op | +16.09% |
| `ArrayDecode_Float64/n=100` | B/op | +16.09% |
| `ArrayDecode_Float64/n=1000` | B/op | +16.24% |
| `ArrayDecode_Bool/n=10` | B/op | +16.09% |
| `ArrayDecode_Bool/n=100` | B/op | +16.09% |
| `ArrayDecode_Bool/n=1000` | B/op | +16.01% |
| `ArrayDecode_String/n=10` | B/op | +6.51% |
| `ArrayDecode_String/n=100` | B/op | +6.53% |
| `EnumEncode/symbols=100/index=0` | B/op | -22.73% |
| `EnumEncode/symbols=100/index=99` | B/op | -55.81% |
| `SuperheroWriteFlush` | B/op | -100.00% |
| `EncodeWriteBufSize/128` | B/op | -14.22% |
| `DecodeReadBufSize/512` | B/op | +3.03% |

`d448ba2` (base) vs `baf1754` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                  │    base.txt     │                head.txt                │
                                  │ instructions/op │ instructions/op  vs base               │
ArrayEncode_Int32_1B/n=10               1.692k ± 4%      1.676k ±  2%        ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100              3.274k ± 0%      3.270k ±  1%        ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=1000             21.90k ± 0%      21.91k ±  0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10               1.731k ± 2%      1.750k ±  1%        ~ (p=0.180 n=6)
ArrayEncode_Int32_2B/n=100              3.922k ± 0%      3.930k ±  1%        ~ (p=0.095 n=6)
ArrayEncode_Int32_2B/n=1000             28.41k ± 1%      28.38k ±  0%        ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=10             2.053k ± 1%      2.051k ±  1%        ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100            7.040k ± 0%      7.046k ±  0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=1000           59.48k ± 0%      59.60k ±  0%        ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=10               1.703k ± 2%      1.704k ±  2%        ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=100              3.269k ± 1%      3.266k ±  0%        ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=1000             21.88k ± 0%      21.88k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=10               1.747k ± 1%      1.737k ±  1%        ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=100              3.928k ± 0%      3.930k ±  0%        ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000             28.40k ± 0%      28.38k ±  0%        ~ (p=0.132 n=6)
ArrayEncode_Int64_Wide/n=10             2.505k ± 1%      2.499k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100            11.23k ± 0%      11.25k ±  0%        ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%      101.2k ±  0%        ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=10               2.725k ± 1%      3.113k ±  5%  +14.25% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=100              5.122k ± 1%      5.504k ±  1%   +7.46% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=1000             32.51k ± 0%      35.25k ±  1%   +8.42% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10               2.849k ± 1%      3.163k ±  1%  +11.01% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100              8.135k ± 0%      8.548k ±  1%   +5.08% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000             68.40k ± 1%      71.14k ±  1%   +4.01% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10             3.135k ± 0%      3.453k ±  1%  +10.14% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100            11.69k ± 0%      12.11k ±  0%   +3.59% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000           108.8k ± 1%      111.6k ±  1%   +2.56% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10               2.968k ± 6%      2.931k ±  1%        ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=100              5.432k ± 3%      5.516k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000             33.26k ± 0%      34.55k ±  1%   +3.91% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10               2.989k ± 2%      3.344k ±  4%  +11.88% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100              8.283k ± 1%      8.720k ±  1%   +5.28% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000             68.64k ± 0%      73.10k ±  1%   +6.49% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10             3.932k ± 1%      4.329k ±  1%  +10.09% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100            19.84k ± 0%      20.56k ±  0%   +3.65% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000           187.2k ± 1%      196.7k ±  1%   +5.05% (p=0.002 n=6)
ArrayDecode_Float32/n=10                2.410k ± 5%      2.659k ±  2%  +10.33% (p=0.002 n=6)
ArrayDecode_Float32/n=100               4.083k ± 2%      4.468k ±  1%   +9.42% (p=0.002 n=6)
ArrayDecode_Float32/n=1000              23.64k ± 0%      26.44k ±  1%  +11.84% (p=0.002 n=6)
ArrayDecode_Float64/n=10                2.451k ± 2%      2.756k ±  0%  +12.42% (p=0.002 n=6)
ArrayDecode_Float64/n=100               4.450k ± 2%      4.796k ±  1%   +7.78% (p=0.002 n=6)
ArrayDecode_Float64/n=1000              26.31k ± 1%      29.07k ±  1%  +10.49% (p=0.002 n=6)
ArrayDecode_Bool/n=10                   2.709k ± 3%      2.919k ±  1%   +7.74% (p=0.002 n=6)
ArrayDecode_Bool/n=100                  6.516k ± 2%      6.831k ±  1%   +4.84% (p=0.002 n=6)
ArrayDecode_Bool/n=1000                 46.37k ± 0%      49.00k ±  1%   +5.68% (p=0.002 n=6)
ArrayDecode_String/n=10                 4.599k ± 1%      4.631k ±  2%        ~ (p=0.699 n=6)
ArrayDecode_String/n=100                21.57k ± 0%      20.12k ±  1%   -6.76% (p=0.002 n=6)
ArrayDecode_String/n=1000               197.1k ± 1%      183.5k ±  1%   -6.90% (p=0.002 n=6)
EmbeddedValDecode                       1.381k ± 2%      1.350k ±  2%        ~ (p=0.045 n=6)
EmbeddedPtrDecode                       1.359k ± 2%      1.364k ±  1%        ~ (p=0.394 n=6)
EmbeddedValEncode                       1.280k ± 4%      1.322k ±  3%        ~ (p=0.132 n=6)
EmbeddedPtrEncode                       1.252k ± 5%      1.250k ±  7%        ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/10         5.053k ± 2%      5.156k ±  6%        ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/100        36.97k ± 0%      36.93k ±  0%        ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000       358.9k ± 0%      358.3k ±  0%        ~ (p=0.026 n=6)
EnumEncode/symbols=3/index=0            1.158k ± 6%      1.196k ±  8%        ~ (p=0.515 n=6)
EnumEncode/symbols=3/index=2            1.216k ± 6%      1.211k ±  3%        ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=0          1.171k ± 6%      1.143k ±  2%   -2.39% (p=0.004 n=6)
EnumEncode/symbols=100/index=99         5.465k ± 1%      5.411k ±  1%   -1.00% (p=0.002 n=6)
MapTextUnmarshalerDecode/10             18.19k ± 5%      20.04k ±  4%  +10.18% (p=0.002 n=6)
MapTextUnmarshalerDecode/100            151.3k ± 2%      173.9k ±  3%  +14.97% (p=0.002 n=6)
MapTextUnmarshalerDecode/1000           1.925M ± 2%      2.091M ±  2%   +8.61% (p=0.002 n=6)
MapTextMarshalerEncode/10               8.817k ± 3%      9.443k ±  2%   +7.10% (p=0.002 n=6)
MapTextMarshalerEncode/100              64.58k ± 1%      69.04k ±  0%   +6.91% (p=0.002 n=6)
MapTextMarshalerEncode/1000             711.0k ± 0%      758.4k ±  1%   +6.67% (p=0.002 n=6)
MapTimeKeyEncode/10                     11.50k ± 2%      12.05k ±  2%   +4.74% (p=0.002 n=6)
MapTimeKeyEncode/100                    89.04k ± 0%      94.71k ±  0%   +6.37% (p=0.002 n=6)
MapTimeKeyEncode/1000                   888.4k ± 1%      949.1k ±  1%   +6.84% (p=0.002 n=6)
SuperheroDecode                         3.658k ± 1%      3.976k ±  2%   +8.69% (p=0.002 n=6)
SuperheroEncode                         3.240k ± 1%      3.275k ±  3%   +1.10% (p=0.002 n=6)
PartialSuperheroDecode                  1.681k ± 1%      1.706k ±  1%        ~ (p=0.015 n=6)
SuperheroGenericDecode                  41.56k ± 3%      42.01k ±  2%        ~ (p=0.394 n=6)
SuperheroGenericEncode                  5.108k ± 1%      5.174k ±  3%        ~ (p=0.310 n=6)
SuperheroWriteFlush                     2.809k ± 1%      2.854k ±  3%   +1.61% (p=0.002 n=6)
MapDecode/n=10                          40.90k ± 1%      42.11k ±  1%   +2.95% (p=0.002 n=6)
MapDecode/n=50                          177.7k ± 1%      182.0k ±  1%   +2.40% (p=0.002 n=6)
MapDecode/n=200                         791.6k ± 1%      809.7k ±  1%   +2.28% (p=0.002 n=6)
MapGenericDecode/n=10                   125.1k ± 2%      124.9k ±  2%        ~ (p=0.589 n=6)
MapGenericDecode/n=50                   562.9k ± 2%      568.9k ±  2%   +1.05% (p=0.002 n=6)
MapGenericDecode/n=200                  2.320M ± 1%      2.364M ±  1%   +1.90% (p=0.009 n=6)
DecodeSlabSize/128                      70.19k ± 1%      70.49k ±  1%        ~ (p=0.589 n=6)
DecodeSlabSize/512                      65.51k ± 0%      65.81k ±  1%        ~ (p=0.041 n=6)
DecodeSlabSize/1024                     65.14k ± 0%      65.48k ±  1%        ~ (p=0.132 n=6)
DecodeSlabSize/4096                     64.50k ± 0%      65.00k ±  1%        ~ (p=0.065 n=6)
EncodeWriteBufSize/128                  49.03k ± 0%      50.06k ±  1%   +2.10% (p=0.002 n=6)
EncodeWriteBufSize/512                  48.50k ± 0%      49.61k ±  1%   +2.30% (p=0.002 n=6)
EncodeWriteBufSize/1024                 48.54k ± 0%      49.59k ±  0%   +2.17% (p=0.002 n=6)
EncodeWriteBufSize/4096                 48.45k ± 0%      49.58k ±  1%   +2.33% (p=0.002 n=6)
DecodeReadBufSize/128                   76.74k ± 1%      78.05k ±  1%   +1.71% (p=0.009 n=6)
DecodeReadBufSize/512                   69.21k ± 1%      69.77k ±  1%   +0.80% (p=0.009 n=6)
DecodeReadBufSize/1024                  68.33k ± 1%      68.34k ±  3%        ~ (p=1.000 n=6)
DecodeReadBufSize/4096                  67.94k ± 4%      68.39k ±  2%        ~ (p=0.310 n=6)
NullableUnionPtrDecode                  1018.7 ± 5%       969.5 ±  5%        ~ (p=0.093 n=6)
NullableUnionSliceDecode                1.102k ± 5%      1.130k ±  2%        ~ (p=0.394 n=6)
SkipUnionRecordDecode                   1.602k ± 1%      1.629k ±  1%   +1.66% (p=0.002 n=6)
SkipRecursiveUnionDecode                3.947k ± 1%      5.221k ±  1%  +32.27% (p=0.002 n=6)
UnionConverterEncoderBuild/2            80.72k ± 1%      85.39k ±  3%   +5.79% (p=0.002 n=6)
UnionConverterEncoderBuild/32           84.14k ± 2%      88.24k ±  2%   +4.88% (p=0.002 n=6)
SuperheroReadNext                                        15.47k ± 10%
RecursiveRecordDecode                                    75.88k ±  1%
RecursiveReadNext                                        2.540M ±  9%
LargeBlockDecode/long_array                              2.603M ±  0%
LargeBlockDecode/record_array                            28.22M ±  0%
LargeBlockDecode/generic_array                           83.28M ±  0%
LargeBlockDecode/map                                     85.74M ±  0%
geomean                                 15.43k           22.53k         +3.32%

                                  │     base.txt     │                 head.txt                  │
                                  │       B/op       │     B/op       vs base                    │
ArrayEncode_Int32_1B/n=10             40.00 ±   0%       40.00 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ±   0%       136.0 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ±   0%     1.148Ki ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ±   0%       48.00 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ±   0%       232.0 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ±   0%     2.023Ki ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ±   0%       72.00 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ±   0%       440.0 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ±   0%     4.023Ki ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ±   0%       40.00 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ±   0%       136.0 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ±   0%     1.148Ki ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ±   0%       48.00 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ±   0%       232.0 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ±   0%     2.023Ki ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ±   0%       120.0 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ±   0%       920.0 ±  0%         ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ±   0%     8.023Ki ±  0%         ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=100            696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=1000           732.5 ±   0%       849.0 ±  0%   +15.90% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100            696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000           764.0 ±   1%       883.0 ±  0%   +15.58% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100          696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000         791.5 ±  10%       909.5 ±  0%   +14.91% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100            696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=1000           769.0 ±   0%       890.0 ±  0%   +15.73% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100            696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000           834.0 ±   1%       971.0 ± 10%   +16.43% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100          697.0 ±   0%       809.0 ±  0%   +16.07% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000         995.0 ± 101%      1140.5 ±  4%         ~ (p=0.063 n=6)
ArrayDecode_Float32/n=10              696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=100             696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=1000            727.5 ±   0%       846.0 ±  0%   +16.29% (p=0.002 n=6)
ArrayDecode_Float64/n=10              696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=100             696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=1000            766.5 ±   1%       891.0 ±  1%   +16.24% (p=0.002 n=6)
ArrayDecode_Bool/n=10                 696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=100                696.0 ±   0%       808.0 ±  0%   +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=1000               712.0 ±   0%       826.0 ±  0%   +16.01% (p=0.002 n=6)
ArrayDecode_String/n=10             1.680Ki ±   0%     1.789Ki ±  0%    +6.51% (p=0.002 n=6)
ArrayDecode_String/n=100            1.690Ki ±   0%     1.801Ki ±  0%    +6.53% (p=0.002 n=6)
ArrayDecode_String/n=1000           9.751Ki ±   1%     9.917Ki ±  2%    +1.70% (p=0.002 n=6)
EmbeddedValDecode                     6.000 ±   0%       7.000 ± 14%         ~ (p=0.015 n=6)
EmbeddedPtrDecode                     6.000 ±   0%       6.000 ±  0%         ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±   0%       16.00 ±  0%         ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±   0%       16.00 ±  0%         ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       74.00 ±   1%       74.00 ±  1%         ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±   0%       456.0 ±  0%         ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.393Ki ±   0%     4.390Ki ±  1%         ~ (p=0.563 n=6)
EnumEncode/symbols=3/index=0          17.00 ±   0%       17.00 ±  0%         ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±   0%       17.00 ±  0%         ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        22.00 ±   5%       17.00 ±  0%   -22.73% (p=0.002 n=6)
EnumEncode/symbols=100/index=99       43.00 ±   7%       19.00 ±  5%   -55.81% (p=0.002 n=6)
MapTextUnmarshalerDecode/10           646.0 ±   0%       649.5 ±  1%         ~ (p=0.032 n=6)
MapTextUnmarshalerDecode/100        4.879Ki ±   0%     4.885Ki ±  0%         ~ (p=0.329 n=6)
MapTextUnmarshalerDecode/1000       96.74Ki ±   0%     96.78Ki ±  0%         ~ (p=0.649 n=6)
MapTextMarshalerEncode/10             344.5 ±   0%       345.0 ±  0%         ~ (p=0.545 n=6)
MapTextMarshalerEncode/100          1.431Ki ±   0%     1.431Ki ±  0%         ~ (p=1.000 n=6)
MapTextMarshalerEncode/1000         15.97Ki ±   0%     16.17Ki ±  7%         ~ (p=0.182 n=6)
MapTimeKeyEncode/10                   442.0 ±   0%       442.0 ±  0%         ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.523Ki ±   2%     2.529Ki ±  1%         ~ (p=0.305 n=6)
MapTimeKeyEncode/1000               33.62Ki ±  48%     34.47Ki ± 16%         ~ (p=0.935 n=6)
SuperheroDecode                       52.00 ±   6%       53.00 ±  8%         ~ (p=0.502 n=6)
SuperheroEncode                       115.0 ±   0%       114.0 ±  0%    -0.87% (p=0.002 n=6)
PartialSuperheroDecode                10.00 ±  10%       10.00 ±  0%         ~ (p=1.000 n=6)
SuperheroGenericDecode              2.062Ki ±   0%     2.029Ki ±  0%    -1.63% (p=0.002 n=6)
SuperheroGenericEncode                84.00 ±   1%       84.00 ±  4%         ~ (p=0.273 n=6)
SuperheroWriteFlush                   1.000 ±   0%       0.000 ±  0%  -100.00% (p=0.002 n=6)
MapDecode/n=10                      2.742Ki ±   0%     2.747Ki ±  0%         ~ (p=0.071 n=6)
MapDecode/n=50                      11.24Ki ±   0%     11.24Ki ±  0%         ~ (p=1.000 n=6)
MapDecode/n=200                     54.62Ki ±   0%     54.63Ki ±  0%         ~ (p=0.136 n=6)
MapGenericDecode/n=10               7.782Ki ±   0%     7.782Ki ±  0%         ~ (p=1.000 n=6)
MapGenericDecode/n=50               34.16Ki ±   0%     34.15Ki ±  0%         ~ (p=0.206 n=6)
MapGenericDecode/n=200              149.5Ki ±   0%     149.6Ki ±  0%         ~ (p=0.805 n=6)
DecodeSlabSize/128                  3.205Ki ±   1%     3.205Ki ±  1%         ~ (p=0.491 n=6)
DecodeSlabSize/512                  2.696Ki ±   0%     2.702Ki ±  1%         ~ (p=0.063 n=6)
DecodeSlabSize/1024                 2.627Ki ±   0%     2.634Ki ±  1%         ~ (p=0.058 n=6)
DecodeSlabSize/4096                 2.635Ki ±   0%     2.644Ki ±  2%         ~ (p=0.093 n=6)
EncodeWriteBufSize/128               109.00 ±   4%       93.50 ± 56%   -14.22% (p=0.002 n=6)
EncodeWriteBufSize/512                76.00 ±   5%       75.00 ± 56%         ~ (p=0.939 n=6)
EncodeWriteBufSize/1024               73.00 ±  10%       73.00 ± 29%         ~ (p=0.569 n=6)
EncodeWriteBufSize/4096               19.00 ±   5%       19.50 ± 54%         ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.047Ki ±   0%     4.161Ki ±  1%    +2.82% (p=0.002 n=6)
DecodeReadBufSize/512               3.870Ki ±   0%     3.987Ki ±  1%    +3.03% (p=0.002 n=6)
DecodeReadBufSize/1024              4.275Ki ±   2%     4.390Ki ±  2%    +2.67% (p=0.002 n=6)
DecodeReadBufSize/4096              7.247Ki ±   2%     7.361Ki ±  1%         ~ (p=0.035 n=6)
NullableUnionPtrDecode                0.000 ±   0%       0.000 ±  0%         ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±   0%       5.000 ±  0%         ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±   0%       2.000 ±  0%         ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  50%       3.000 ± 33%         ~ (p=0.242 n=6)
UnionConverterEncoderBuild/2        7.812Ki ±   0%     8.045Ki ±  0%    +2.98% (p=0.002 n=6)
UnionConverterEncoderBuild/32       8.127Ki ±   0%     8.156Ki ±  1%         ~ (p=0.180 n=6)
SuperheroReadNext                                      1.625Ki ±  0%
RecursiveRecordDecode                                  1.562Ki ±  0%
RecursiveReadNext                                      721.6Ki ±  0%
LargeBlockDecode/long_array                            784.1Ki ±  0%
LargeBlockDecode/record_array                          2.292Mi ±  0%
LargeBlockDecode/generic_array                         2.295Mi ±  0%
LargeBlockDecode/map                                   4.565Mi ±  0%
geomean                                            ²                  ?                      ² ³
¹ all samples are equal
² summaries must be >0 to compute geomean
³ ratios must be >0 to compute geomean

                                  │    base.txt    │               head.txt               │
                                  │   allocs/op    │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100         4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000        4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100         4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10              5.000 ±  0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100             6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000            27.00 ±  0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10      12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100     102.0 ±  0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   1.002k ±  0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0       2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99      2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10          36.00 ±  0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100         306.0 ±  0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000       3.020k ±  0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10            14.00 ±  0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ±  0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ±  0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.500 ± 33%      5.000 ± 20%       ~ (p=1.000 n=6)
SuperheroDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ±  0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ±  0%      57.00 ±  2%       ~ (p=0.015 n=6)
MapDecode/n=50                       218.0 ±  0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ±  0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                177.0 ±  0%      177.0 ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ±  0%     3.041k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                   26.00 ±  0%      26.00 ±  4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ±  0%      6.000 ± 17%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                  3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ±  0%      29.00 ±  3%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                12.00 ±  0%      12.00 ±  8%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024               9.000 ± 11%      9.000 ± 11%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096               8.000 ± 25%      8.000 ± 12%       ~ (p=0.727 n=6)
NullableUnionPtrDecode               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2         199.5 ±  0%      202.0 ±  0%  +1.25% (p=0.002 n=6)
UnionConverterEncoderBuild/32        200.0 ±  0%      202.0 ±  0%  +1.00% (p=0.002 n=6)
SuperheroReadNext                                     28.00 ±  0%
RecursiveRecordDecode                                 100.0 ±  0%
RecursiveReadNext                                    4.398k ±  0%
LargeBlockDecode/long_array                           2.000 ±  0%
LargeBlockDecode/record_array                         52.00 ±  4%
LargeBlockDecode/generic_array                       100.0k ±  0%
LargeBlockDecode/map                                 100.8k ±  0%
geomean                                          ²                 +0.15%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        101.2k ± 1%       100.7k ± 2%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong       66.05k ± 3%       66.16k ± 3%       ~ (p=0.937 n=6)
geomean                               81.76k            81.64k       -0.14%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
ZstdEncodeDecodeLowEntropyLong    39.41Ki ± 7%   37.19Ki ± 31%       ~ (p=0.119 n=6)
ZstdEncodeDecodeHighEntropyLong   37.05Ki ± 1%   36.88Ki ±  9%       ~ (p=0.240 n=6)
geomean                           38.21Ki        37.04Ki        -3.08%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.2k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=1.000 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.225 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
Sum/LittleEndian       53.37k ± 0%       53.36k ± 0%       ~ (p=0.121 n=6)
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
EncodeSmall              1.029k ± 2%       1.027k ± 2%       ~ (p=0.327 n=6)
EncodeRecord             1.303k ± 2%       1.296k ± 1%       ~ (p=0.699 n=6)
AppendEncodeSmall         873.1 ± 1%        861.1 ± 0%  -1.38% (p=0.009 n=6)
AppendEncodeRecord       1.113k ± 1%       1.107k ± 0%       ~ (p=1.000 n=6)
geomean                  1.068k            1.061k       -0.66%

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
