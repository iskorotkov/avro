## Benchmark report

**Changes over 3%: 66 up, 5 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `ArrayDecode_Int32_1B/n=10` | instructions/op | +13.00% |
| `ArrayDecode_Int32_1B/n=100` | instructions/op | +7.34% |
| `ArrayDecode_Int32_1B/n=1000` | instructions/op | +8.58% |
| `ArrayDecode_Int32_2B/n=10` | instructions/op | +12.24% |
| `ArrayDecode_Int32_2B/n=100` | instructions/op | +5.04% |
| `ArrayDecode_Int32_2B/n=1000` | instructions/op | +3.91% |
| `ArrayDecode_Int32_Wide/n=10` | instructions/op | +10.39% |
| `ArrayDecode_Int32_Wide/n=100` | instructions/op | +3.42% |
| `ArrayDecode_Int64_1B/n=1000` | instructions/op | +4.07% |
| `ArrayDecode_Int64_2B/n=10` | instructions/op | +12.01% |
| `ArrayDecode_Int64_2B/n=100` | instructions/op | +5.72% |
| `ArrayDecode_Int64_2B/n=1000` | instructions/op | +7.01% |
| `ArrayDecode_Int64_Wide/n=10` | instructions/op | +9.23% |
| `ArrayDecode_Int64_Wide/n=100` | instructions/op | +4.08% |
| `ArrayDecode_Int64_Wide/n=1000` | instructions/op | +5.25% |
| `ArrayDecode_Float32/n=10` | instructions/op | +9.05% |
| `ArrayDecode_Float32/n=100` | instructions/op | +8.72% |
| `ArrayDecode_Float32/n=1000` | instructions/op | +11.86% |
| `ArrayDecode_Float64/n=10` | instructions/op | +12.03% |
| `ArrayDecode_Float64/n=100` | instructions/op | +6.45% |
| `ArrayDecode_Float64/n=1000` | instructions/op | +10.72% |
| `ArrayDecode_Bool/n=10` | instructions/op | +8.63% |
| `ArrayDecode_Bool/n=100` | instructions/op | +4.86% |
| `ArrayDecode_Bool/n=1000` | instructions/op | +6.16% |
| `ArrayDecode_String/n=100` | instructions/op | -6.51% |
| `ArrayDecode_String/n=1000` | instructions/op | -7.00% |
| `EmbeddedValDecode` | instructions/op | -6.51% |
| `MapTextUnmarshalerDecode/10` | instructions/op | +10.13% |
| `MapTextUnmarshalerDecode/100` | instructions/op | +15.35% |
| `MapTextUnmarshalerDecode/1000` | instructions/op | +10.56% |
| `MapTextMarshalerEncode/10` | instructions/op | +6.04% |
| `MapTextMarshalerEncode/100` | instructions/op | +7.10% |
| `MapTextMarshalerEncode/1000` | instructions/op | +6.34% |
| `MapTimeKeyEncode/10` | instructions/op | +5.79% |
| `MapTimeKeyEncode/100` | instructions/op | +6.67% |
| `MapTimeKeyEncode/1000` | instructions/op | +6.90% |
| `SuperheroDecode` | instructions/op | +8.79% |
| `MapDecode/n=10` | instructions/op | +3.30% |
| `SkipRecursiveUnionDecode` | instructions/op | +31.41% |
| `UnionConverterEncoderBuild/2` | instructions/op | +5.30% |
| `UnionConverterEncoderBuild/32` | instructions/op | +7.19% |
| `ArrayDecode_Int32_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=1000` | B/op | +15.98% |
| `ArrayDecode_Int32_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=1000` | B/op | +15.22% |
| `ArrayDecode_Int32_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=1000` | B/op | +14.64% |
| `ArrayDecode_Int64_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=100` | B/op | +16.01% |
| `ArrayDecode_Int64_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=1000` | B/op | +15.76% |
| `ArrayDecode_Int64_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_Wide/n=100` | B/op | +16.07% |
| `ArrayDecode_Int64_Wide/n=1000` | B/op | +15.36% |
| `ArrayDecode_Float32/n=10` | B/op | +16.09% |
| `ArrayDecode_Float32/n=100` | B/op | +16.09% |
| `ArrayDecode_Float32/n=1000` | B/op | +16.21% |
| `ArrayDecode_Float64/n=10` | B/op | +16.09% |
| `ArrayDecode_Float64/n=100` | B/op | +16.09% |
| `ArrayDecode_Float64/n=1000` | B/op | +16.18% |
| `ArrayDecode_Bool/n=10` | B/op | +16.09% |
| `ArrayDecode_Bool/n=100` | B/op | +16.09% |
| `ArrayDecode_Bool/n=1000` | B/op | +16.06% |
| `ArrayDecode_String/n=10` | B/op | +6.51% |
| `ArrayDecode_String/n=100` | B/op | +6.47% |
| `EnumEncode/symbols=100/index=0` | B/op | -22.73% |
| `EnumEncode/symbols=100/index=99` | B/op | -51.28% |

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
ArrayEncode_Int32_1B/n=10               1.671k ± 1%       1.672k ± 2%        ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=100              3.277k ± 1%       3.262k ± 1%        ~ (p=0.102 n=6)
ArrayEncode_Int32_1B/n=1000             21.95k ± 1%       21.91k ± 0%        ~ (p=0.093 n=6)
ArrayEncode_Int32_2B/n=10               1.756k ± 2%       1.730k ± 2%        ~ (p=0.258 n=6)
ArrayEncode_Int32_2B/n=100              3.934k ± 1%       3.921k ± 1%        ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000             28.40k ± 0%       28.38k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10             2.054k ± 0%       2.060k ± 1%        ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100            7.053k ± 0%       7.051k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=1000           59.42k ± 0%       59.50k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=10               1.681k ± 3%       1.706k ± 1%        ~ (p=0.169 n=6)
ArrayEncode_Int64_1B/n=100              3.269k ± 0%       3.261k ± 0%   -0.27% (p=0.009 n=6)
ArrayEncode_Int64_1B/n=1000             21.93k ± 0%       21.90k ± 0%        ~ (p=0.093 n=6)
ArrayEncode_Int64_2B/n=10               1.737k ± 1%       1.728k ± 0%        ~ (p=0.026 n=6)
ArrayEncode_Int64_2B/n=100              3.937k ± 1%       3.917k ± 0%        ~ (p=0.132 n=6)
ArrayEncode_Int64_2B/n=1000             28.40k ± 0%       28.39k ± 0%        ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=10             2.498k ± 0%       2.498k ± 1%        ~ (p=0.853 n=6)
ArrayEncode_Int64_Wide/n=100            11.26k ± 0%       11.24k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.2k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10               2.765k ± 2%       3.124k ± 2%  +13.00% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=100              5.129k ± 0%       5.505k ± 1%   +7.34% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=1000             32.44k ± 0%       35.23k ± 1%   +8.58% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10               2.860k ± 1%       3.210k ± 1%  +12.24% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100              8.138k ± 1%       8.548k ± 1%   +5.04% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000             68.33k ± 0%       71.00k ± 0%   +3.91% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10             3.147k ± 1%       3.475k ± 1%  +10.39% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100            11.69k ± 1%       12.09k ± 1%   +3.42% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000           108.3k ± 1%       111.5k ± 1%   +2.97% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10               3.011k ± 2%       2.961k ± 3%        ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=100              5.446k ± 0%       5.539k ± 2%   +1.71% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=1000             33.33k ± 0%       34.69k ± 1%   +4.07% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10               2.982k ± 5%       3.340k ± 1%  +12.01% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100              8.283k ± 0%       8.757k ± 1%   +5.72% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000             68.60k ± 0%       73.41k ± 0%   +7.01% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10             3.949k ± 1%       4.314k ± 1%   +9.23% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100            19.84k ± 1%       20.64k ± 0%   +4.08% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000           186.9k ± 0%       196.7k ± 1%   +5.25% (p=0.002 n=6)
ArrayDecode_Float32/n=10                2.425k ± 4%       2.644k ± 1%   +9.05% (p=0.002 n=6)
ArrayDecode_Float32/n=100               4.096k ± 2%       4.453k ± 1%   +8.72% (p=0.002 n=6)
ArrayDecode_Float32/n=1000              23.59k ± 0%       26.39k ± 1%  +11.86% (p=0.002 n=6)
ArrayDecode_Float64/n=10                2.467k ± 2%       2.763k ± 2%  +12.03% (p=0.002 n=6)
ArrayDecode_Float64/n=100               4.512k ± 3%       4.803k ± 1%   +6.45% (p=0.002 n=6)
ArrayDecode_Float64/n=1000              26.23k ± 1%       29.05k ± 1%  +10.72% (p=0.002 n=6)
ArrayDecode_Bool/n=10                   2.678k ± 3%       2.909k ± 0%   +8.63% (p=0.002 n=6)
ArrayDecode_Bool/n=100                  6.498k ± 1%       6.814k ± 0%   +4.86% (p=0.002 n=6)
ArrayDecode_Bool/n=1000                 46.00k ± 1%       48.83k ± 1%   +6.16% (p=0.002 n=6)
ArrayDecode_String/n=10                 4.594k ± 1%       4.666k ± 1%   +1.57% (p=0.006 n=6)
ArrayDecode_String/n=100                21.50k ± 0%       20.10k ± 1%   -6.51% (p=0.002 n=6)
ArrayDecode_String/n=1000               196.5k ± 1%       182.7k ± 1%   -7.00% (p=0.002 n=6)
EmbeddedValDecode                       1.439k ± 6%       1.346k ± 2%   -6.51% (p=0.004 n=6)
EmbeddedPtrDecode                       1.433k ± 6%       1.354k ± 0%        ~ (p=0.093 n=6)
EmbeddedValEncode                       1.258k ± 7%       1.293k ± 5%        ~ (p=0.394 n=6)
EmbeddedPtrEncode                       1.251k ± 2%       1.237k ± 7%        ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/10         5.090k ± 2%       5.087k ± 4%        ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100        36.87k ± 1%       36.92k ± 0%        ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000       358.5k ± 0%       358.9k ± 0%        ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0            1.178k ± 2%       1.197k ± 5%        ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=2            1.220k ± 2%       1.266k ± 4%        ~ (p=0.065 n=6)
EnumEncode/symbols=100/index=0          1.167k ± 2%       1.179k ± 4%        ~ (p=0.667 n=6)
EnumEncode/symbols=100/index=99         5.443k ± 0%       5.416k ± 1%   -0.49% (p=0.004 n=6)
MapTextUnmarshalerDecode/10             17.88k ± 2%       19.70k ± 2%  +10.13% (p=0.002 n=6)
MapTextUnmarshalerDecode/100            150.7k ± 1%       173.8k ± 2%  +15.35% (p=0.002 n=6)
MapTextUnmarshalerDecode/1000           1.918M ± 1%       2.121M ± 3%  +10.56% (p=0.002 n=6)
MapTextMarshalerEncode/10               8.809k ± 2%       9.341k ± 1%   +6.04% (p=0.002 n=6)
MapTextMarshalerEncode/100              64.55k ± 0%       69.13k ± 0%   +7.10% (p=0.002 n=6)
MapTextMarshalerEncode/1000             711.4k ± 1%       756.6k ± 1%   +6.34% (p=0.002 n=6)
MapTimeKeyEncode/10                     11.42k ± 3%       12.08k ± 1%   +5.79% (p=0.002 n=6)
MapTimeKeyEncode/100                    88.88k ± 0%       94.80k ± 0%   +6.67% (p=0.002 n=6)
MapTimeKeyEncode/1000                   886.6k ± 1%       947.8k ± 0%   +6.90% (p=0.002 n=6)
SuperheroDecode                         3.651k ± 3%       3.971k ± 1%   +8.79% (p=0.002 n=6)
SuperheroEncode                         3.213k ± 0%       3.263k ± 1%   +1.55% (p=0.002 n=6)
PartialSuperheroDecode                  1.687k ± 5%       1.705k ± 1%        ~ (p=0.180 n=6)
SuperheroGenericDecode                  41.44k ± 2%       41.78k ± 1%        ~ (p=0.180 n=6)
SuperheroGenericEncode                  5.061k ± 3%       5.057k ± 3%        ~ (p=0.937 n=6)
SuperheroWriteFlush                     2.792k ± 1%       2.848k ± 1%   +1.99% (p=0.002 n=6)
MapDecode/n=10                          40.81k ± 1%       42.16k ± 1%   +3.30% (p=0.002 n=6)
MapDecode/n=50                          177.7k ± 1%       181.6k ± 0%   +2.24% (p=0.002 n=6)
MapDecode/n=200                         791.7k ± 1%       811.1k ± 1%   +2.46% (p=0.002 n=6)
MapGenericDecode/n=10                   125.1k ± 1%       126.5k ± 1%   +1.16% (p=0.002 n=6)
MapGenericDecode/n=50                   562.3k ± 1%       570.2k ± 2%        ~ (p=0.093 n=6)
MapGenericDecode/n=200                  2.325M ± 1%       2.345M ± 1%        ~ (p=0.041 n=6)
DecodeSlabSize/128                      70.05k ± 1%       70.35k ± 1%        ~ (p=0.310 n=6)
DecodeSlabSize/512                      65.66k ± 1%       65.81k ± 1%        ~ (p=0.180 n=6)
DecodeSlabSize/1024                     64.86k ± 1%       65.40k ± 1%   +0.83% (p=0.009 n=6)
DecodeSlabSize/4096                     64.75k ± 1%       64.91k ± 1%        ~ (p=0.132 n=6)
EncodeWriteBufSize/128                  48.97k ± 0%       50.03k ± 0%   +2.17% (p=0.002 n=6)
EncodeWriteBufSize/512                  48.46k ± 0%       49.56k ± 0%   +2.27% (p=0.002 n=6)
EncodeWriteBufSize/1024                 48.46k ± 0%       49.55k ± 0%   +2.25% (p=0.002 n=6)
EncodeWriteBufSize/4096                 48.41k ± 0%       49.53k ± 0%   +2.32% (p=0.002 n=6)
DecodeReadBufSize/128                   76.81k ± 0%       78.01k ± 0%   +1.57% (p=0.002 n=6)
DecodeReadBufSize/512                   69.53k ± 1%       69.67k ± 0%        ~ (p=0.310 n=6)
DecodeReadBufSize/1024                  68.11k ± 1%       68.61k ± 1%   +0.74% (p=0.009 n=6)
DecodeReadBufSize/4096                  67.81k ± 1%       68.15k ± 1%        ~ (p=0.093 n=6)
NullableUnionPtrDecode                  1001.0 ± 6%        981.2 ± 1%        ~ (p=0.394 n=6)
NullableUnionSliceDecode                1.094k ± 5%       1.111k ± 2%        ~ (p=0.310 n=6)
SkipUnionRecordDecode                   1.614k ± 3%       1.628k ± 1%        ~ (p=0.394 n=6)
SkipRecursiveUnionDecode                3.972k ± 2%       5.220k ± 1%  +31.41% (p=0.002 n=6)
UnionConverterEncoderBuild/2            80.99k ± 1%       85.29k ± 2%   +5.30% (p=0.002 n=6)
UnionConverterEncoderBuild/32           84.74k ± 2%       90.84k ± 5%   +7.19% (p=0.002 n=6)
SuperheroReadNext                                         15.64k ± 4%
RecursiveRecordDecode                                     75.50k ± 2%
RecursiveReadNext                                         2.407M ± 4%
LargeBlockDecode/long_array                               2.597M ± 1%
LargeBlockDecode/record_array                             28.20M ± 0%
LargeBlockDecode/generic_array                            83.35M ± 0%
LargeBlockDecode/map                                      85.77M ± 0%
geomean                                 15.43k            22.52k        +3.27%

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
ArrayDecode_Int32_1B/n=1000           729.0 ±  0%       845.5 ±  0%  +15.98% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000           759.0 ±  1%       874.5 ±  1%  +15.22% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100          696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000         785.5 ±  5%       900.5 ±  4%  +14.64% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100            696.5 ±  0%       808.0 ±  0%  +16.01% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=1000           790.0 ± 13%       882.5 ± 22%        ~ (p=0.117 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000           821.5 ±  2%       951.0 ±  1%  +15.76% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100          697.0 ±  0%       809.0 ±  0%  +16.07% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000         960.5 ±  1%      1108.0 ±  8%  +15.36% (p=0.002 n=6)
ArrayDecode_Float32/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=1000            725.0 ±  2%       842.5 ±  0%  +16.21% (p=0.002 n=6)
ArrayDecode_Float64/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=1000            760.0 ±  0%       883.0 ±  2%  +16.18% (p=0.002 n=6)
ArrayDecode_Bool/n=10                 696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=100                696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=1000               710.0 ±  0%       824.0 ±  0%  +16.06% (p=0.002 n=6)
ArrayDecode_String/n=10             1.680Ki ±  0%     1.789Ki ±  0%   +6.51% (p=0.002 n=6)
ArrayDecode_String/n=100            1.690Ki ±  0%     1.800Ki ±  0%   +6.47% (p=0.002 n=6)
ArrayDecode_String/n=1000           9.670Ki ±  3%     9.795Ki ±  3%        ~ (p=0.048 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ± 17%        ~ (p=0.455 n=6)
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       74.00 ±  0%       74.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000   4.376Ki ±  0%     4.387Ki ±  0%        ~ (p=0.372 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        22.00 ±  0%       17.00 ±  0%  -22.73% (p=0.002 n=6)
EnumEncode/symbols=100/index=99       39.00 ±  8%       19.00 ±  0%  -51.28% (p=0.002 n=6)
MapTextUnmarshalerDecode/10           645.0 ±  0%       646.5 ±  0%        ~ (p=0.080 n=6)
MapTextUnmarshalerDecode/100        4.887Ki ±  0%     4.888Ki ±  0%        ~ (p=0.286 n=6)
MapTextUnmarshalerDecode/1000       96.74Ki ±  0%     96.80Ki ±  0%        ~ (p=0.152 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%        ~ (p=1.000 n=6)
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.431Ki ±  0%        ~ (p=0.242 n=6)
MapTextMarshalerEncode/1000         15.90Ki ±  1%     15.97Ki ±  0%        ~ (p=0.182 n=6)
MapTimeKeyEncode/10                   442.0 ±  0%       442.0 ±  0%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.519Ki ±  0%     2.525Ki ±  1%        ~ (p=0.288 n=6)
MapTimeKeyEncode/1000               32.76Ki ±  2%     34.47Ki ± 11%        ~ (p=0.015 n=6)
SuperheroDecode                       52.00 ±  0%       52.00 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroEncode                       115.0 ±  0%       114.0 ±  0%   -0.87% (p=0.002 n=6)
PartialSuperheroDecode                10.00 ±  0%       10.00 ±  0%        ~ (p=1.000 n=6) ¹
SuperheroGenericDecode              2.056Ki ±  0%     2.027Ki ±  1%   -1.38% (p=0.002 n=6)
SuperheroGenericEncode                84.00 ±  0%       83.00 ±  2%   -1.19% (p=0.002 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.742Ki ±  0%     2.746Ki ±  0%        ~ (p=0.078 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%        ~ (p=0.201 n=6)
MapDecode/n=200                     54.61Ki ±  0%     54.63Ki ±  0%        ~ (p=0.773 n=6)
MapGenericDecode/n=10               7.776Ki ±  0%     7.779Ki ±  0%        ~ (p=0.418 n=6)
MapGenericDecode/n=50               34.15Ki ±  0%     34.15Ki ±  0%        ~ (p=0.396 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%        ~ (p=1.000 n=6)
DecodeSlabSize/128                  3.200Ki ±  0%     3.200Ki ±  1%        ~ (p=0.870 n=6)
DecodeSlabSize/512                  2.693Ki ±  0%     2.699Ki ±  1%        ~ (p=0.208 n=6)
DecodeSlabSize/1024                 2.625Ki ±  0%     2.632Ki ±  1%   +0.28% (p=0.006 n=6)
DecodeSlabSize/4096                 2.636Ki ±  1%     2.628Ki ±  0%        ~ (p=0.881 n=6)
EncodeWriteBufSize/128               100.50 ±  2%       89.50 ± 22%        ~ (p=0.054 n=6)
EncodeWriteBufSize/512                70.00 ±  1%       71.00 ±  1%        ~ (p=0.113 n=6)
EncodeWriteBufSize/1024               66.50 ±  1%       66.50 ±  4%        ~ (p=1.000 n=6)
EncodeWriteBufSize/4096               18.00 ±  6%       18.00 ±  0%        ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.043Ki ±  0%     4.153Ki ±  0%   +2.73% (p=0.002 n=6)
DecodeReadBufSize/512               3.868Ki ±  0%     3.981Ki ±  0%   +2.94% (p=0.002 n=6)
DecodeReadBufSize/1024              4.271Ki ±  0%     4.386Ki ±  0%   +2.69% (p=0.002 n=6)
DecodeReadBufSize/4096              7.241Ki ±  0%     7.355Ki ±  0%   +1.58% (p=0.002 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ± 50%       2.000 ±  0%        ~ (p=1.000 n=6)
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ± 50%        ~ (p=0.455 n=6)
UnionConverterEncoderBuild/2        7.835Ki ±  1%     8.054Ki ±  1%   +2.79% (p=0.002 n=6)
UnionConverterEncoderBuild/32       8.121Ki ±  1%     8.263Ki ±  2%        ~ (p=0.121 n=6)
SuperheroReadNext                                     1.626Ki ±  0%
RecursiveRecordDecode                                 1.562Ki ±  0%
RecursiveReadNext                                     721.6Ki ±  0%
LargeBlockDecode/long_array                           784.1Ki ±  0%
LargeBlockDecode/record_array                         2.292Mi ±  0%
LargeBlockDecode/generic_array                        2.295Mi ±  0%
LargeBlockDecode/map                                  4.565Mi ±  0%
geomean                                           ²                   +3.32%               ²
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
MapTextUnmarshalerDecode/1000       3.020k ± 0%     3.020k ±  0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/10            14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.000 ± 0%      5.000 ± 20%       ~ (p=0.015 n=6)
SuperheroDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ± 0%      56.00 ±  2%       ~ (p=1.000 n=6)
MapDecode/n=50                       218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ± 1%      177.0 ±  1%       ~ (p=0.080 n=6)
MapGenericDecode/n=50                778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                   26.00 ± 0%      26.00 ±  4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ± 0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024               9.000 ± 0%      9.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               8.000 ± 0%      8.000 ± 12%       ~ (p=1.000 n=6)
NullableUnionPtrDecode               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2         200.0 ± 1%      202.0 ±  0%  +1.00% (p=0.002 n=6)
UnionConverterEncoderBuild/32        200.0 ± 0%      202.5 ±  0%  +1.25% (p=0.002 n=6)
SuperheroReadNext                                    28.00 ±  0%
RecursiveRecordDecode                                100.0 ±  0%
RecursiveReadNext                                   4.398k ±  0%
LargeBlockDecode/long_array                          2.000 ±  0%
LargeBlockDecode/record_array                        52.50 ±  5%
LargeBlockDecode/generic_array                      100.0k ±  0%
LargeBlockDecode/map                                100.8k ±  0%
geomean                                         ²                 +0.26%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        101.3k ± 1%       101.0k ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       67.79k ± 4%       67.38k ± 1%       ~ (p=0.818 n=6)
geomean                               82.85k            82.50k       -0.42%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
ZstdEncodeDecodeLowEntropyLong    36.98Ki ± 5%   35.51Ki ± 23%       ~ (p=0.043 n=6)
ZstdEncodeDecodeHighEntropyLong   36.30Ki ± 2%   36.41Ki ±  6%       ~ (p=0.985 n=6)
geomean                           36.64Ki        35.95Ki        -1.87%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.3k ± 0%       853.1k ± 0%       ~ (p=0.589 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.777 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.589 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.777 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.699 n=6)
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
EncodeSmall              1.027k ± 0%       1.027k ± 0%       ~ (p=0.788 n=6)
EncodeRecord             1.294k ± 1%       1.292k ± 2%       ~ (p=0.589 n=6)
AppendEncodeSmall         861.0 ± 0%        860.8 ± 0%       ~ (p=1.000 n=6)
AppendEncodeRecord       1.101k ± 0%       1.107k ± 0%  +0.51% (p=0.002 n=6)
geomean                  1.059k            1.060k       +0.08%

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
