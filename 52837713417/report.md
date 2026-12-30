## Benchmark report

**Changes over 4%: 62 worse, 5 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `ArrayDecode_Int32_1B/n=10` | instructions/op | +12.45% |
| `ArrayDecode_Int32_1B/n=100` | instructions/op | +7.20% |
| `ArrayDecode_Int32_1B/n=1000` | instructions/op | +8.79% |
| `ArrayDecode_Int32_2B/n=10` | instructions/op | +11.35% |
| `ArrayDecode_Int32_2B/n=100` | instructions/op | +5.05% |
| `ArrayDecode_Int32_Wide/n=10` | instructions/op | +10.57% |
| `ArrayDecode_Int64_1B/n=1000` | instructions/op | +4.19% |
| `ArrayDecode_Int64_2B/n=10` | instructions/op | +12.57% |
| `ArrayDecode_Int64_2B/n=100` | instructions/op | +5.44% |
| `ArrayDecode_Int64_2B/n=1000` | instructions/op | +6.96% |
| `ArrayDecode_Int64_Wide/n=10` | instructions/op | +9.40% |
| `ArrayDecode_Int64_Wide/n=1000` | instructions/op | +4.68% |
| `ArrayDecode_Float32/n=10` | instructions/op | +12.02% |
| `ArrayDecode_Float32/n=100` | instructions/op | +10.05% |
| `ArrayDecode_Float32/n=1000` | instructions/op | +11.61% |
| `ArrayDecode_Float64/n=10` | instructions/op | +12.44% |
| `ArrayDecode_Float64/n=100` | instructions/op | +8.49% |
| `ArrayDecode_Float64/n=1000` | instructions/op | +10.60% |
| `ArrayDecode_Bool/n=10` | instructions/op | +9.05% |
| `ArrayDecode_Bool/n=100` | instructions/op | +5.58% |
| `ArrayDecode_Bool/n=1000` | instructions/op | +6.33% |
| `ArrayDecode_String/n=100` | instructions/op | -6.54% |
| `ArrayDecode_String/n=1000` | instructions/op | -7.10% |
| `EmbeddedValDecode` | instructions/op | -6.98% |
| `MapTextUnmarshalerDecode/10` | instructions/op | +10.71% |
| `MapTextUnmarshalerDecode/100` | instructions/op | +14.40% |
| `MapTextUnmarshalerDecode/1000` | instructions/op | +10.86% |
| `MapTextMarshalerEncode/10` | instructions/op | +5.88% |
| `MapTextMarshalerEncode/100` | instructions/op | +7.24% |
| `MapTextMarshalerEncode/1000` | instructions/op | +6.63% |
| `MapTimeKeyEncode/10` | instructions/op | +5.17% |
| `MapTimeKeyEncode/100` | instructions/op | +6.62% |
| `MapTimeKeyEncode/1000` | instructions/op | +6.64% |
| `SuperheroDecode` | instructions/op | +8.67% |
| `SkipRecursiveUnionDecode` | instructions/op | +31.73% |
| `UnionConverterEncoderBuild/2` | instructions/op | +6.15% |
| `ArrayDecode_Int32_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=1000` | B/op | +16.42% |
| `ArrayDecode_Int32_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=1000` | B/op | +15.50% |
| `ArrayDecode_Int32_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=1000` | B/op | +15.10% |
| `ArrayDecode_Int64_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=1000` | B/op | +15.65% |
| `ArrayDecode_Int64_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=1000` | B/op | +15.15% |
| `ArrayDecode_Int64_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_Wide/n=100` | B/op | +16.16% |
| `ArrayDecode_Int64_Wide/n=1000` | B/op | +14.13% |
| `ArrayDecode_Float32/n=10` | B/op | +16.09% |
| `ArrayDecode_Float32/n=100` | B/op | +16.09% |
| `ArrayDecode_Float32/n=1000` | B/op | +16.05% |
| `ArrayDecode_Float64/n=10` | B/op | +16.09% |
| `ArrayDecode_Float64/n=100` | B/op | +16.09% |
| `ArrayDecode_Float64/n=1000` | B/op | +16.00% |
| `ArrayDecode_Bool/n=10` | B/op | +16.09% |
| `ArrayDecode_Bool/n=100` | B/op | +16.09% |
| `ArrayDecode_Bool/n=1000` | B/op | +15.98% |
| `ArrayDecode_String/n=10` | B/op | +6.51% |
| `ArrayDecode_String/n=100` | B/op | +6.47% |
| `EnumEncode/symbols=100/index=0` | B/op | -19.05% |
| `EnumEncode/symbols=100/index=99` | B/op | -45.71% |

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
ArrayEncode_Int32_1B/n=10               1.665k ± 3%       1.670k ± 2%        ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100              3.273k ± 1%       3.270k ± 0%        ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=1000             21.89k ± 0%       21.87k ± 0%        ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=10               1.744k ± 1%       1.730k ± 1%        ~ (p=0.093 n=6)
ArrayEncode_Int32_2B/n=100              3.926k ± 0%       3.922k ± 1%        ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000             28.39k ± 0%       28.35k ± 0%        ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=10             2.061k ± 0%       2.066k ± 1%        ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100            7.049k ± 0%       7.045k ± 0%        ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=1000           59.46k ± 0%       59.37k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10               1.699k ± 3%       1.687k ± 3%        ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100              3.270k ± 1%       3.265k ± 0%        ~ (p=0.197 n=6)
ArrayEncode_Int64_1B/n=1000             21.94k ± 0%       21.88k ± 0%        ~ (p=0.026 n=6)
ArrayEncode_Int64_2B/n=10               1.738k ± 2%       1.727k ± 0%        ~ (p=0.009 n=6)
ArrayEncode_Int64_2B/n=100              3.923k ± 1%       3.921k ± 0%        ~ (p=0.461 n=6)
ArrayEncode_Int64_2B/n=1000             28.38k ± 0%       28.33k ± 0%        ~ (p=0.065 n=6)
ArrayEncode_Int64_Wide/n=10             2.495k ± 2%       2.499k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100            11.26k ± 0%       11.23k ± 0%        ~ (p=0.065 n=6)
ArrayEncode_Int64_Wide/n=1000           101.0k ± 0%       101.1k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10               2.736k ± 2%       3.077k ± 2%  +12.45% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=100              5.132k ± 1%       5.501k ± 0%   +7.20% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=1000             32.41k ± 0%       35.25k ± 1%   +8.79% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10               2.863k ± 2%       3.188k ± 1%  +11.35% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100              8.124k ± 1%       8.535k ± 0%   +5.05% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000             68.27k ± 0%       70.93k ± 0%   +3.91% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10             3.148k ± 4%       3.481k ± 0%  +10.57% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100            11.71k ± 1%       12.09k ± 0%   +3.23% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000           108.5k ± 0%       111.4k ± 0%   +2.68% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10               2.939k ± 1%       2.928k ± 2%        ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100              5.444k ± 0%       5.519k ± 0%   +1.37% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=1000             33.20k ± 0%       34.59k ± 1%   +4.19% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10               2.976k ± 1%       3.350k ± 1%  +12.57% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100              8.260k ± 0%       8.710k ± 0%   +5.44% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000             68.62k ± 0%       73.40k ± 1%   +6.96% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10             3.935k ± 1%       4.305k ± 1%   +9.40% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100            19.90k ± 0%       20.61k ± 0%   +3.58% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000           187.4k ± 0%       196.2k ± 0%   +4.68% (p=0.002 n=6)
ArrayDecode_Float32/n=10                2.363k ± 3%       2.647k ± 1%  +12.02% (p=0.002 n=6)
ArrayDecode_Float32/n=100               4.077k ± 3%       4.487k ± 1%  +10.05% (p=0.002 n=6)
ArrayDecode_Float32/n=1000              23.63k ± 1%       26.37k ± 1%  +11.61% (p=0.002 n=6)
ArrayDecode_Float64/n=10                2.430k ± 2%       2.732k ± 1%  +12.44% (p=0.002 n=6)
ArrayDecode_Float64/n=100               4.428k ± 1%       4.803k ± 0%   +8.49% (p=0.002 n=6)
ArrayDecode_Float64/n=1000              26.21k ± 1%       28.99k ± 0%  +10.60% (p=0.002 n=6)
ArrayDecode_Bool/n=10                   2.687k ± 2%       2.930k ± 2%   +9.05% (p=0.002 n=6)
ArrayDecode_Bool/n=100                  6.456k ± 1%       6.816k ± 0%   +5.58% (p=0.002 n=6)
ArrayDecode_Bool/n=1000                 45.97k ± 0%       48.89k ± 0%   +6.33% (p=0.002 n=6)
ArrayDecode_String/n=10                 4.597k ± 2%       4.666k ± 2%        ~ (p=0.394 n=6)
ArrayDecode_String/n=100                21.56k ± 0%       20.15k ± 0%   -6.54% (p=0.002 n=6)
ArrayDecode_String/n=1000               197.1k ± 1%       183.1k ± 1%   -7.10% (p=0.002 n=6)
EmbeddedValDecode                       1.441k ± 3%       1.341k ± 2%   -6.98% (p=0.002 n=6)
EmbeddedPtrDecode                       1.345k ± 6%       1.370k ± 2%        ~ (p=0.310 n=6)
EmbeddedValEncode                       1.238k ± 4%       1.270k ± 4%        ~ (p=0.065 n=6)
EmbeddedPtrEncode                       1.238k ± 1%       1.246k ± 1%        ~ (p=0.167 n=6)
EnumArrayTextMarshalerEncode/10         5.063k ± 4%       5.054k ± 1%        ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100        36.89k ± 0%       36.88k ± 0%        ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000       358.2k ± 0%       358.6k ± 0%        ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0            1.139k ± 9%       1.200k ± 6%        ~ (p=0.180 n=6)
EnumEncode/symbols=3/index=2            1.218k ± 6%       1.216k ± 8%        ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0          1.137k ± 1%       1.139k ± 7%        ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=99         5.393k ± 1%       5.395k ± 1%        ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10             17.86k ± 3%       19.78k ± 2%  +10.71% (p=0.002 n=6)
MapTextUnmarshalerDecode/100            151.6k ± 2%       173.5k ± 4%  +14.40% (p=0.002 n=6)
MapTextUnmarshalerDecode/1000           1.934M ± 2%       2.144M ± 3%  +10.86% (p=0.002 n=6)
MapTextMarshalerEncode/10               8.805k ± 1%       9.323k ± 1%   +5.88% (p=0.002 n=6)
MapTextMarshalerEncode/100              64.46k ± 0%       69.12k ± 0%   +7.24% (p=0.002 n=6)
MapTextMarshalerEncode/1000             710.8k ± 1%       757.9k ± 1%   +6.63% (p=0.002 n=6)
MapTimeKeyEncode/10                     11.43k ± 2%       12.02k ± 1%   +5.17% (p=0.002 n=6)
MapTimeKeyEncode/100                    88.78k ± 0%       94.66k ± 0%   +6.62% (p=0.002 n=6)
MapTimeKeyEncode/1000                   887.1k ± 0%       945.9k ± 0%   +6.64% (p=0.002 n=6)
SuperheroDecode                         3.624k ± 4%       3.939k ± 1%   +8.67% (p=0.002 n=6)
SuperheroEncode                         3.203k ± 1%       3.268k ± 1%   +2.03% (p=0.002 n=6)
PartialSuperheroDecode                  1.664k ± 5%       1.696k ± 2%        ~ (p=0.065 n=6)
SuperheroGenericDecode                  41.56k ± 2%       41.32k ± 1%        ~ (p=0.310 n=6)
SuperheroGenericEncode                  5.075k ± 3%       5.091k ± 1%        ~ (p=0.937 n=6)
SuperheroWriteFlush                     2.797k ± 1%       2.846k ± 1%   +1.74% (p=0.002 n=6)
MapDecode/n=10                          40.49k ± 0%       41.70k ± 1%   +2.99% (p=0.002 n=6)
MapDecode/n=50                          177.7k ± 1%       182.2k ± 1%   +2.52% (p=0.002 n=6)
MapDecode/n=200                         794.3k ± 1%       811.0k ± 1%   +2.10% (p=0.002 n=6)
MapGenericDecode/n=10                   123.2k ± 1%       124.8k ± 1%        ~ (p=0.093 n=6)
MapGenericDecode/n=50                   560.9k ± 1%       572.4k ± 1%   +2.05% (p=0.004 n=6)
MapGenericDecode/n=200                  2.325M ± 1%       2.339M ± 1%        ~ (p=0.026 n=6)
DecodeSlabSize/128                      69.97k ± 1%       69.90k ± 1%        ~ (p=1.000 n=6)
DecodeSlabSize/512                      65.45k ± 1%       65.48k ± 1%        ~ (p=0.699 n=6)
DecodeSlabSize/1024                     64.75k ± 0%       65.01k ± 1%        ~ (p=0.485 n=6)
DecodeSlabSize/4096                     64.39k ± 0%       64.69k ± 1%        ~ (p=0.394 n=6)
EncodeWriteBufSize/128                  48.71k ± 0%       49.77k ± 1%   +2.17% (p=0.002 n=6)
EncodeWriteBufSize/512                  48.31k ± 0%       49.43k ± 0%   +2.32% (p=0.002 n=6)
EncodeWriteBufSize/1024                 48.31k ± 0%       49.38k ± 0%   +2.20% (p=0.002 n=6)
EncodeWriteBufSize/4096                 48.29k ± 0%       49.39k ± 0%   +2.29% (p=0.002 n=6)
DecodeReadBufSize/128                   76.41k ± 0%       77.44k ± 1%   +1.36% (p=0.002 n=6)
DecodeReadBufSize/512                   69.00k ± 1%       69.44k ± 0%        ~ (p=0.041 n=6)
DecodeReadBufSize/1024                  67.71k ± 0%       67.84k ± 1%        ~ (p=0.240 n=6)
DecodeReadBufSize/4096                  67.45k ± 0%       67.77k ± 1%        ~ (p=0.132 n=6)
NullableUnionPtrDecode                  1012.5 ± 5%        990.8 ± 2%        ~ (p=0.310 n=6)
NullableUnionSliceDecode                1.086k ± 3%       1.130k ± 3%        ~ (p=0.026 n=6)
SkipUnionRecordDecode                   1.601k ± 5%       1.623k ± 2%        ~ (p=0.065 n=6)
SkipRecursiveUnionDecode                3.953k ± 2%       5.207k ± 1%  +31.73% (p=0.002 n=6)
UnionConverterEncoderBuild/2            80.63k ± 1%       85.59k ± 2%   +6.15% (p=0.002 n=6)
UnionConverterEncoderBuild/32           83.57k ± 1%       86.22k ± 2%   +3.16% (p=0.002 n=6)
SuperheroReadNext                                         15.25k ± 1%
RecursiveRecordDecode                                     75.27k ± 1%
RecursiveReadNext                                         2.454M ± 5%
LargeBlockDecode/long_array                               2.591M ± 0%
LargeBlockDecode/record_array                             28.20M ± 0%
LargeBlockDecode/generic_array                            83.31M ± 0%
LargeBlockDecode/map                                      85.69M ± 0%
geomean                                 15.37k            22.46k        +3.39%

                                  │    base.txt     │                head.txt                │
                                  │      B/op       │     B/op       vs base                 │
ArrayEncode_Int32_1B/n=10             40.00 ±  0%       40.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ±  0%       136.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ±  0%     1.148Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ±  0%       48.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ±  0%       232.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ±  0%     2.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ±  0%       72.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ±  0%       440.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ±  0%     4.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ±  0%       40.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ±  0%       136.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ±  0%     1.148Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ±  0%       48.00 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ±  0%       232.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ±  0%     2.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ±  0%       120.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ±  0%       920.0 ±  0%        ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ±  0%     8.023Ki ±  0%        ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=1000           721.5 ±  1%       840.0 ±  6%  +16.42% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000           745.0 ±  5%       860.5 ±  6%  +15.50% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100          696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000         761.5 ±  1%       876.5 ±  1%  +15.10% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=1000           747.5 ±  0%       864.5 ±  1%  +15.65% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000           795.5 ±  2%       916.0 ±  1%  +15.15% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100          696.0 ±  0%       808.5 ±  0%  +16.16% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000         906.0 ±  2%      1034.0 ±  2%  +14.13% (p=0.002 n=6)
ArrayDecode_Float32/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=1000            719.5 ±  0%       835.0 ±  0%  +16.05% (p=0.002 n=6)
ArrayDecode_Float64/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=1000            747.0 ±  0%       866.5 ±  2%  +16.00% (p=0.002 n=6)
ArrayDecode_Bool/n=10                 696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=100                696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=1000               707.0 ±  0%       820.0 ±  0%  +15.98% (p=0.002 n=6)
ArrayDecode_String/n=10             1.680Ki ±  0%     1.789Ki ±  0%   +6.51% (p=0.002 n=6)
ArrayDecode_String/n=100            1.689Ki ±  0%     1.799Ki ±  0%   +6.47% (p=0.002 n=6)
ArrayDecode_String/n=1000           9.462Ki ±  0%     9.589Ki ±  0%   +1.34% (p=0.002 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       74.00 ±  1%       73.00 ±  1%        ~ (p=0.242 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.360Ki ±  0%     4.355Ki ±  0%        ~ (p=0.545 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        21.00 ±  5%       17.00 ±  0%  -19.05% (p=0.002 n=6)
EnumEncode/symbols=100/index=99       35.00 ±  6%       19.00 ±  0%  -45.71% (p=0.002 n=6)
MapTextUnmarshalerDecode/10           644.5 ±  0%       646.0 ±  0%        ~ (p=0.022 n=6)
MapTextUnmarshalerDecode/100        4.884Ki ±  0%     4.884Ki ±  0%        ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/1000       96.80Ki ±  0%     96.82Ki ±  0%        ~ (p=0.948 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.48Ki ±  1%     15.58Ki ±  2%        ~ (p=0.102 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.506Ki ±  0%     2.510Ki ±  0%        ~ (p=0.130 n=6)
MapTimeKeyEncode/1000               31.05Ki ±  2%     31.82Ki ±  3%        ~ (p=0.065 n=6)
SuperheroDecode                       51.00 ±  2%       50.50 ±  1%        ~ (p=0.545 n=6)
SuperheroEncode                       114.0 ±  0%       113.5 ±  0%        ~ (p=0.182 n=6)
PartialSuperheroDecode               10.000 ±  0%       9.500 ±  5%        ~ (p=0.182 n=6)
SuperheroGenericDecode              2.041Ki ±  2%     2.017Ki ±  1%   -1.20% (p=0.002 n=6)
SuperheroGenericEncode                83.00 ±  0%       82.00 ±  0%   -1.20% (p=0.002 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.736Ki ±  0%     2.739Ki ±  0%        ~ (p=0.245 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%        ~ (p=0.413 n=6)
MapDecode/n=200                     54.64Ki ±  0%     54.63Ki ±  0%        ~ (p=1.000 n=6)
MapGenericDecode/n=10               7.766Ki ±  0%     7.765Ki ±  0%        ~ (p=0.522 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.13Ki ±  0%        ~ (p=1.000 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%        ~ (p=0.190 n=6)
DecodeSlabSize/128                  3.184Ki ±  0%     3.181Ki ±  1%        ~ (p=0.327 n=6)
DecodeSlabSize/512                  2.678Ki ±  0%     2.679Ki ±  1%        ~ (p=0.965 n=6)
DecodeSlabSize/1024                 2.614Ki ±  0%     2.613Ki ±  1%        ~ (p=0.786 n=6)
DecodeSlabSize/4096                 2.612Ki ±  1%     2.612Ki ±  1%        ~ (p=0.937 n=6)
EncodeWriteBufSize/128                73.50 ± 12%       61.00 ± 52%        ~ (p=0.030 n=6)
EncodeWriteBufSize/512                52.50 ± 12%       50.50 ± 52%        ~ (p=0.619 n=6)
EncodeWriteBufSize/1024               49.50 ±  9%       46.50 ± 51%        ~ (p=0.145 n=6)
EncodeWriteBufSize/4096               13.00 ±  8%       13.00 ± 54%        ~ (p=0.831 n=6)
DecodeReadBufSize/128               4.022Ki ±  0%     4.130Ki ±  1%   +2.68% (p=0.002 n=6)
DecodeReadBufSize/512               3.852Ki ±  1%     3.963Ki ±  1%   +2.89% (p=0.002 n=6)
DecodeReadBufSize/1024              4.256Ki ±  0%     4.368Ki ±  1%   +2.64% (p=0.002 n=6)
DecodeReadBufSize/4096              7.226Ki ±  0%     7.336Ki ±  0%   +1.53% (p=0.002 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2        7.823Ki ±  1%     8.050Ki ±  0%   +2.90% (p=0.002 n=6)
UnionConverterEncoderBuild/32       8.035Ki ±  1%     8.124Ki ±  1%        ~ (p=0.009 n=6)
SuperheroReadNext                                     1.625Ki ±  0%
RecursiveRecordDecode                                 1.562Ki ±  0%
RecursiveReadNext                                     721.6Ki ±  0%
LargeBlockDecode/long_array                           784.1Ki ±  0%
LargeBlockDecode/record_array                         2.292Mi ±  0%
LargeBlockDecode/generic_array                        2.295Mi ±  0%
LargeBlockDecode/map                                  4.565Mi ±  0%
geomean                                           ²                   +3.20%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                  │   base.txt    │               head.txt               │
                                  │   allocs/op   │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100         4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000        4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100         4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10              5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100             6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000            27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10      12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100     102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0       2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99      2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10          36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100         306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000       3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10            14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ± 2%      60.00 ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode               3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ± 0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ± 0%      176.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.50 ± 2%      25.50 ±  2%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ± 0%      6.000 ± 17%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ± 33%       ~ (p=0.455 n=6)
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ± 3%      29.00 ±  3%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                11.00 ± 9%      11.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024               8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ± 0%      7.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2         199.5 ± 0%      202.0 ±  0%  +1.25% (p=0.002 n=6)
UnionConverterEncoderBuild/32        200.0 ± 0%      202.0 ±  0%  +1.00% (p=0.002 n=6)
SuperheroReadNext                                    28.00 ±  0%
RecursiveRecordDecode                                100.0 ±  0%
RecursiveReadNext                                   4.398k ±  0%
LargeBlockDecode/long_array                          2.000 ±  0%
LargeBlockDecode/record_array                        53.50 ±  3%
LargeBlockDecode/generic_array                      100.0k ±  0%
LargeBlockDecode/map                                100.8k ±  0%
geomean                                         ²                 +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        101.0k ± 0%       101.1k ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       67.45k ± 1%       67.41k ± 1%       ~ (p=0.818 n=6)
geomean                               82.55k            82.56k       +0.01%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
ZstdEncodeDecodeLowEntropyLong    32.52Ki ± 7%   31.93Ki ± 23%       ~ (p=0.370 n=6)
ZstdEncodeDecodeHighEntropyLong   35.12Ki ± 1%   35.12Ki ±  6%       ~ (p=0.853 n=6)
geomean                           33.80Ki        33.49Ki        -0.91%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.554 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.065 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.310 n=6)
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
