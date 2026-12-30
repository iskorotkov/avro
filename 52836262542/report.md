## Benchmark report

**Changes over 4%: 63 worse, 4 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `ArrayDecode_Int32_1B/n=10` | instructions/op | +12.73% |
| `ArrayDecode_Int32_1B/n=100` | instructions/op | +7.73% |
| `ArrayDecode_Int32_1B/n=1000` | instructions/op | +8.33% |
| `ArrayDecode_Int32_2B/n=10` | instructions/op | +11.13% |
| `ArrayDecode_Int32_2B/n=100` | instructions/op | +4.59% |
| `ArrayDecode_Int32_2B/n=1000` | instructions/op | +4.23% |
| `ArrayDecode_Int32_Wide/n=10` | instructions/op | +10.43% |
| `ArrayDecode_Int64_1B/n=1000` | instructions/op | +4.35% |
| `ArrayDecode_Int64_2B/n=10` | instructions/op | +11.42% |
| `ArrayDecode_Int64_2B/n=100` | instructions/op | +5.27% |
| `ArrayDecode_Int64_2B/n=1000` | instructions/op | +6.90% |
| `ArrayDecode_Int64_Wide/n=10` | instructions/op | +9.38% |
| `ArrayDecode_Int64_Wide/n=1000` | instructions/op | +4.71% |
| `ArrayDecode_Float32/n=10` | instructions/op | +11.69% |
| `ArrayDecode_Float32/n=100` | instructions/op | +9.38% |
| `ArrayDecode_Float32/n=1000` | instructions/op | +11.83% |
| `ArrayDecode_Float64/n=10` | instructions/op | +11.29% |
| `ArrayDecode_Float64/n=100` | instructions/op | +7.05% |
| `ArrayDecode_Float64/n=1000` | instructions/op | +10.33% |
| `ArrayDecode_Bool/n=10` | instructions/op | +10.24% |
| `ArrayDecode_Bool/n=100` | instructions/op | +5.71% |
| `ArrayDecode_Bool/n=1000` | instructions/op | +6.35% |
| `ArrayDecode_String/n=100` | instructions/op | -6.45% |
| `ArrayDecode_String/n=1000` | instructions/op | -7.27% |
| `MapTextUnmarshalerDecode/10` | instructions/op | +13.22% |
| `MapTextUnmarshalerDecode/100` | instructions/op | +15.25% |
| `MapTextUnmarshalerDecode/1000` | instructions/op | +9.63% |
| `MapTextMarshalerEncode/10` | instructions/op | +6.03% |
| `MapTextMarshalerEncode/100` | instructions/op | +7.21% |
| `MapTextMarshalerEncode/1000` | instructions/op | +6.42% |
| `MapTimeKeyEncode/10` | instructions/op | +5.38% |
| `MapTimeKeyEncode/100` | instructions/op | +6.68% |
| `MapTimeKeyEncode/1000` | instructions/op | +6.63% |
| `SuperheroDecode` | instructions/op | +8.28% |
| `SkipRecursiveUnionDecode` | instructions/op | +31.87% |
| `UnionConverterEncoderBuild/2` | instructions/op | +6.48% |
| `ArrayDecode_Int32_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=1000` | B/op | +15.95% |
| `ArrayDecode_Int32_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=1000` | B/op | +15.74% |
| `ArrayDecode_Int32_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=1000` | B/op | +15.22% |
| `ArrayDecode_Int64_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=1000` | B/op | +15.73% |
| `ArrayDecode_Int64_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=1000` | B/op | +15.74% |
| `ArrayDecode_Int64_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_Wide/n=100` | B/op | +16.24% |
| `ArrayDecode_Int64_Wide/n=1000` | B/op | +15.09% |
| `ArrayDecode_Float32/n=10` | B/op | +16.09% |
| `ArrayDecode_Float32/n=100` | B/op | +16.09% |
| `ArrayDecode_Float32/n=1000` | B/op | +16.16% |
| `ArrayDecode_Float64/n=10` | B/op | +16.09% |
| `ArrayDecode_Float64/n=100` | B/op | +16.09% |
| `ArrayDecode_Float64/n=1000` | B/op | +16.23% |
| `ArrayDecode_Bool/n=10` | B/op | +16.09% |
| `ArrayDecode_Bool/n=100` | B/op | +16.09% |
| `ArrayDecode_Bool/n=1000` | B/op | +15.98% |
| `ArrayDecode_String/n=10` | B/op | +6.51% |
| `ArrayDecode_String/n=100` | B/op | +6.47% |
| `EnumEncode/symbols=100/index=0` | B/op | -15.00% |
| `EnumEncode/symbols=100/index=99` | B/op | -44.12% |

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
ArrayEncode_Int32_1B/n=10               1.675k ± 1%       1.666k ± 1%        ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=100              3.278k ± 0%       3.277k ± 1%        ~ (p=0.732 n=6)
ArrayEncode_Int32_1B/n=1000             21.91k ± 0%       21.89k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10               1.744k ± 1%       1.732k ± 1%        ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=100              3.926k ± 1%       3.925k ± 0%        ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000             28.39k ± 0%       28.36k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=10             2.058k ± 1%       2.049k ± 1%        ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=100            7.049k ± 0%       7.039k ± 0%        ~ (p=0.065 n=6)
ArrayEncode_Int32_Wide/n=1000           59.35k ± 0%       59.38k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10               1.691k ± 3%       1.696k ± 2%        ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=100              3.270k ± 2%       3.272k ± 1%        ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=1000             21.90k ± 0%       21.90k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=10               1.742k ± 3%       1.731k ± 1%        ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=100              3.926k ± 1%       3.924k ± 1%        ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000             28.37k ± 0%       28.36k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10             2.506k ± 2%       2.498k ± 1%        ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=100            11.25k ± 0%       11.24k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.1k ± 1%        ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=10               2.725k ± 2%       3.072k ± 2%  +12.73% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=100              5.115k ± 1%       5.511k ± 1%   +7.73% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=1000             32.39k ± 0%       35.09k ± 1%   +8.33% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10               2.862k ± 4%       3.181k ± 1%  +11.13% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100              8.164k ± 0%       8.539k ± 1%   +4.59% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000             68.13k ± 0%       71.02k ± 0%   +4.23% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10             3.125k ± 1%       3.451k ± 1%  +10.43% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100            11.73k ± 0%       12.12k ± 0%   +3.27% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000           108.7k ± 0%       111.4k ± 0%   +2.52% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10               2.934k ± 3%       2.917k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=100              5.451k ± 1%       5.523k ± 0%        ~ (p=0.015 n=6)
ArrayDecode_Int64_1B/n=1000             33.21k ± 1%       34.65k ± 1%   +4.35% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10               2.982k ± 1%       3.322k ± 1%  +11.42% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100              8.268k ± 1%       8.704k ± 0%   +5.27% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000             68.64k ± 0%       73.37k ± 0%   +6.90% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10             3.927k ± 0%       4.295k ± 1%   +9.38% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100            19.88k ± 0%       20.62k ± 0%   +3.74% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000           187.5k ± 0%       196.4k ± 0%   +4.71% (p=0.002 n=6)
ArrayDecode_Float32/n=10                2.369k ± 2%       2.646k ± 0%  +11.69% (p=0.002 n=6)
ArrayDecode_Float32/n=100               4.088k ± 1%       4.472k ± 1%   +9.38% (p=0.002 n=6)
ArrayDecode_Float32/n=1000              23.58k ± 1%       26.37k ± 1%  +11.83% (p=0.002 n=6)
ArrayDecode_Float64/n=10                2.470k ± 1%       2.749k ± 1%  +11.29% (p=0.002 n=6)
ArrayDecode_Float64/n=100               4.492k ± 2%       4.809k ± 1%   +7.05% (p=0.002 n=6)
ArrayDecode_Float64/n=1000              26.35k ± 1%       29.07k ± 0%  +10.33% (p=0.002 n=6)
ArrayDecode_Bool/n=10                   2.654k ± 2%       2.926k ± 2%  +10.24% (p=0.002 n=6)
ArrayDecode_Bool/n=100                  6.451k ± 1%       6.819k ± 0%   +5.71% (p=0.002 n=6)
ArrayDecode_Bool/n=1000                 46.00k ± 1%       48.92k ± 1%   +6.35% (p=0.002 n=6)
ArrayDecode_String/n=10                 4.582k ± 1%       4.608k ± 1%        ~ (p=0.180 n=6)
ArrayDecode_String/n=100                21.55k ± 1%       20.16k ± 1%   -6.45% (p=0.002 n=6)
ArrayDecode_String/n=1000               197.1k ± 1%       182.8k ± 1%   -7.27% (p=0.002 n=6)
EmbeddedValDecode                       1.397k ± 5%       1.358k ± 1%        ~ (p=0.132 n=6)
EmbeddedPtrDecode                       1.393k ± 6%       1.358k ± 1%        ~ (p=0.699 n=6)
EmbeddedValEncode                       1.287k ± 3%       1.259k ± 5%        ~ (p=0.485 n=6)
EmbeddedPtrEncode                       1.238k ± 3%       1.233k ± 2%        ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/10         5.091k ± 2%       5.070k ± 1%        ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100        36.90k ± 0%       36.90k ± 0%        ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/1000       358.0k ± 0%       358.2k ± 0%        ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=0            1.179k ± 3%       1.214k ± 7%        ~ (p=0.132 n=6)
EnumEncode/symbols=3/index=2            1.215k ± 5%       1.229k ± 6%        ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0          1.152k ± 4%       1.138k ± 4%        ~ (p=0.190 n=6)
EnumEncode/symbols=100/index=99         5.415k ± 1%       5.382k ± 1%        ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/10             17.60k ± 2%       19.93k ± 3%  +13.22% (p=0.002 n=6)
MapTextUnmarshalerDecode/100            151.3k ± 1%       174.4k ± 5%  +15.25% (p=0.002 n=6)
MapTextUnmarshalerDecode/1000           1.925M ± 1%       2.110M ± 3%   +9.63% (p=0.002 n=6)
MapTextMarshalerEncode/10               8.810k ± 1%       9.342k ± 0%   +6.03% (p=0.002 n=6)
MapTextMarshalerEncode/100              64.51k ± 0%       69.16k ± 0%   +7.21% (p=0.002 n=6)
MapTextMarshalerEncode/1000             710.0k ± 0%       755.6k ± 0%   +6.42% (p=0.002 n=6)
MapTimeKeyEncode/10                     11.35k ± 1%       11.96k ± 1%   +5.38% (p=0.002 n=6)
MapTimeKeyEncode/100                    88.82k ± 0%       94.75k ± 0%   +6.68% (p=0.002 n=6)
MapTimeKeyEncode/1000                   886.5k ± 1%       945.3k ± 0%   +6.63% (p=0.002 n=6)
SuperheroDecode                         3.627k ± 3%       3.928k ± 1%   +8.28% (p=0.002 n=6)
SuperheroEncode                         3.202k ± 1%       3.246k ± 1%   +1.36% (p=0.004 n=6)
PartialSuperheroDecode                  1.673k ± 3%       1.705k ± 1%        ~ (p=0.065 n=6)
SuperheroGenericDecode                  40.97k ± 1%       41.56k ± 2%   +1.46% (p=0.009 n=6)
SuperheroGenericEncode                  5.043k ± 2%       5.093k ± 2%        ~ (p=0.132 n=6)
SuperheroWriteFlush                     2.792k ± 1%       2.839k ± 1%   +1.67% (p=0.002 n=6)
MapDecode/n=10                          40.40k ± 1%       41.74k ± 0%   +3.32% (p=0.002 n=6)
MapDecode/n=50                          178.6k ± 1%       182.0k ± 1%   +1.91% (p=0.002 n=6)
MapDecode/n=200                         789.5k ± 1%       810.4k ± 1%   +2.66% (p=0.002 n=6)
MapGenericDecode/n=10                   123.1k ± 1%       124.4k ± 3%        ~ (p=0.041 n=6)
MapGenericDecode/n=50                   562.5k ± 1%       567.8k ± 1%        ~ (p=0.093 n=6)
MapGenericDecode/n=200                  2.314M ± 1%       2.340M ± 1%   +1.12% (p=0.009 n=6)
DecodeSlabSize/128                      69.89k ± 1%       69.78k ± 1%        ~ (p=1.000 n=6)
DecodeSlabSize/512                      65.34k ± 0%       65.60k ± 0%        ~ (p=0.026 n=6)
DecodeSlabSize/1024                     64.79k ± 1%       65.14k ± 1%        ~ (p=0.180 n=6)
DecodeSlabSize/4096                     64.46k ± 1%       64.70k ± 0%        ~ (p=0.065 n=6)
EncodeWriteBufSize/128                  48.74k ± 0%       49.79k ± 0%   +2.15% (p=0.002 n=6)
EncodeWriteBufSize/512                  48.33k ± 0%       49.42k ± 0%   +2.25% (p=0.002 n=6)
EncodeWriteBufSize/1024                 48.33k ± 0%       49.43k ± 0%   +2.28% (p=0.002 n=6)
EncodeWriteBufSize/4096                 48.28k ± 0%       49.38k ± 1%   +2.27% (p=0.002 n=6)
DecodeReadBufSize/128                   76.73k ± 1%       77.20k ± 1%        ~ (p=0.093 n=6)
DecodeReadBufSize/512                   69.25k ± 1%       69.35k ± 1%        ~ (p=0.240 n=6)
DecodeReadBufSize/1024                  67.79k ± 0%       67.98k ± 1%        ~ (p=0.180 n=6)
DecodeReadBufSize/4096                  67.65k ± 0%       67.69k ± 1%        ~ (p=0.589 n=6)
NullableUnionPtrDecode                  1008.8 ± 7%        991.7 ± 3%        ~ (p=0.058 n=6)
NullableUnionSliceDecode                1.063k ± 9%       1.125k ± 2%        ~ (p=0.065 n=6)
SkipUnionRecordDecode                   1.600k ± 2%       1.624k ± 1%        ~ (p=0.015 n=6)
SkipRecursiveUnionDecode                3.954k ± 1%       5.214k ± 1%  +31.87% (p=0.002 n=6)
UnionConverterEncoderBuild/2            79.99k ± 2%       85.17k ± 1%   +6.48% (p=0.002 n=6)
UnionConverterEncoderBuild/32           83.22k ± 1%       85.65k ± 2%   +2.92% (p=0.002 n=6)
SuperheroReadNext                                         15.49k ± 2%
RecursiveRecordDecode                                     75.14k ± 1%
RecursiveReadNext                                         2.447M ± 2%
LargeBlockDecode/long_array                               2.601M ± 0%
LargeBlockDecode/record_array                             28.22M ± 0%
LargeBlockDecode/generic_array                            83.28M ± 0%
LargeBlockDecode/map                                      85.65M ± 0%
geomean                                 15.38k            22.45k        +3.29%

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
ArrayDecode_Int32_1B/n=1000           721.0 ±  6%       836.0 ±  0%  +15.95% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000           743.5 ±  1%       860.5 ±  1%  +15.74% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100          696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000         762.0 ±  8%       878.0 ±  1%  +15.22% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=1000           747.0 ±  1%       864.5 ±  0%  +15.73% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000           794.0 ±  1%       919.0 ±  0%  +15.74% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100          696.0 ±  0%       809.0 ±  0%  +16.24% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000         901.0 ±  1%      1037.0 ±  4%  +15.09% (p=0.002 n=6)
ArrayDecode_Float32/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=1000            718.0 ±  0%       834.0 ±  0%  +16.16% (p=0.002 n=6)
ArrayDecode_Float64/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=1000            745.5 ±  0%       866.5 ±  0%  +16.23% (p=0.002 n=6)
ArrayDecode_Bool/n=10                 696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=100                696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=1000               707.0 ±  0%       820.0 ±  0%  +15.98% (p=0.002 n=6)
ArrayDecode_String/n=10             1.680Ki ±  0%     1.789Ki ±  0%   +6.51% (p=0.002 n=6)
ArrayDecode_String/n=100            1.689Ki ±  0%     1.799Ki ±  0%   +6.47% (p=0.002 n=6)
ArrayDecode_String/n=1000           9.483Ki ±  1%     9.589Ki ±  0%   +1.11% (p=0.002 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       74.00 ±  1%       73.50 ±  1%        ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.360Ki ±  0%     4.358Ki ±  0%        ~ (p=0.587 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        20.00 ±  0%       17.00 ±  0%  -15.00% (p=0.002 n=6)
EnumEncode/symbols=100/index=99       34.00 ±  9%       19.00 ±  0%  -44.12% (p=0.002 n=6)
MapTextUnmarshalerDecode/10           645.0 ±  0%       645.0 ±  0%        ~ (p=0.864 n=6)
MapTextUnmarshalerDecode/100        4.883Ki ±  0%     4.884Ki ±  0%        ~ (p=0.385 n=6)
MapTextUnmarshalerDecode/1000       96.79Ki ±  0%     96.82Ki ±  0%        ~ (p=0.199 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.48Ki ±  1%     15.58Ki ±  1%        ~ (p=0.011 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.505Ki ±  0%     2.511Ki ±  0%   +0.23% (p=0.002 n=6)
MapTimeKeyEncode/1000               31.05Ki ±  2%     31.82Ki ±  1%        ~ (p=0.022 n=6)
SuperheroDecode                       51.00 ±  2%       51.00 ±  2%        ~ (p=1.000 n=6)
SuperheroEncode                       114.0 ±  1%       113.0 ±  1%        ~ (p=0.013 n=6)
PartialSuperheroDecode               10.000 ±  0%       9.500 ±  5%        ~ (p=0.182 n=6)
SuperheroGenericDecode              2.039Ki ±  0%     2.021Ki ±  0%   -0.84% (p=0.002 n=6)
SuperheroGenericEncode                83.00 ±  0%       82.00 ±  0%   -1.20% (p=0.002 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.735Ki ±  0%     2.738Ki ±  0%   +0.09% (p=0.002 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%        ~ (p=0.846 n=6)
MapDecode/n=200                     54.63Ki ±  0%     54.64Ki ±  0%        ~ (p=0.758 n=6)
MapGenericDecode/n=10               7.769Ki ±  0%     7.767Ki ±  0%        ~ (p=0.732 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.16Ki ±  0%        ~ (p=0.260 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%        ~ (p=1.000 n=6)
DecodeSlabSize/128                  3.182Ki ±  0%     3.183Ki ±  1%        ~ (p=1.000 n=6)
DecodeSlabSize/512                  2.679Ki ±  0%     2.682Ki ±  0%   +0.13% (p=0.002 n=6)
DecodeSlabSize/1024                 2.611Ki ±  1%     2.616Ki ±  0%        ~ (p=0.069 n=6)
DecodeSlabSize/4096                 2.612Ki ±  0%     2.618Ki ±  0%        ~ (p=0.084 n=6)
EncodeWriteBufSize/128                78.00 ±  5%       68.00 ± 32%        ~ (p=0.061 n=6)
EncodeWriteBufSize/512                53.50 ±  3%       53.50 ±  5%        ~ (p=0.844 n=6)
EncodeWriteBufSize/1024               52.00 ± 17%       52.00 ± 10%        ~ (p=1.000 n=6)
EncodeWriteBufSize/4096               13.50 ±  4%       13.00 ± 69%        ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.023Ki ±  2%     4.129Ki ±  1%   +2.65% (p=0.002 n=6)
DecodeReadBufSize/512               3.853Ki ±  0%     3.965Ki ±  1%   +2.92% (p=0.002 n=6)
DecodeReadBufSize/1024              4.257Ki ±  0%     4.368Ki ±  0%   +2.59% (p=0.002 n=6)
DecodeReadBufSize/4096              7.226Ki ±  0%     7.339Ki ±  0%   +1.56% (p=0.002 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ± 50%        ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2        7.816Ki ±  1%     8.053Ki ±  1%   +3.03% (p=0.002 n=6)
UnionConverterEncoderBuild/32       8.017Ki ±  1%     8.125Ki ±  0%   +1.35% (p=0.002 n=6)
SuperheroReadNext                                     1.625Ki ±  0%
RecursiveRecordDecode                                 1.562Ki ±  0%
RecursiveReadNext                                     721.6Ki ±  0%
LargeBlockDecode/long_array                           784.1Ki ±  0%
LargeBlockDecode/record_array                         2.292Mi ±  0%
LargeBlockDecode/generic_array                        2.295Mi ±  0%
LargeBlockDecode/map                                  4.565Mi ±  0%
geomean                                           ²                   +3.44%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                  │   base.txt    │              head.txt               │
                                  │   allocs/op   │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100         4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000        4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100         4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10              5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100             6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000            27.00 ± 0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10      12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100     102.0 ± 0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   1.002k ± 0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0       2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99      2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10          36.00 ± 0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100         306.0 ± 0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000       3.020k ± 0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10            14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ± 0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ± 0%      176.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.50 ± 2%      26.00 ± 4%       ~ (p=0.545 n=6)
DecodeSlabSize/512                   6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ± 3%      29.00 ± 3%       ~ (p=0.273 n=6)
DecodeReadBufSize/512                11.00 ± 9%      11.00 ± 9%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024               8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2         199.5 ± 0%      201.5 ± 0%  +1.00% (p=0.002 n=6)
UnionConverterEncoderBuild/32        200.0 ± 0%      202.0 ± 0%  +1.00% (p=0.002 n=6)
SuperheroReadNext                                    28.00 ± 0%
RecursiveRecordDecode                                100.0 ± 0%
RecursiveReadNext                                   4.398k ± 0%
LargeBlockDecode/long_array                          2.000 ± 0%
LargeBlockDecode/record_array                        52.00 ± 6%
LargeBlockDecode/generic_array                      100.0k ± 0%
LargeBlockDecode/map                                100.8k ± 0%
geomean                                         ²                +0.04%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        101.0k ± 1%       100.7k ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       67.79k ± 2%       67.07k ± 2%       ~ (p=0.180 n=6)
geomean                               82.75k            82.17k       -0.71%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
ZstdEncodeDecodeLowEntropyLong    31.34Ki ± 2%   31.34Ki ± 20%       ~ (p=1.000 n=6)
ZstdEncodeDecodeHighEntropyLong   35.52Ki ± 1%   34.81Ki ±  5%  -2.01% (p=0.009 n=6)
geomean                           33.37Ki        33.03Ki        -1.01%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       852.9k ± 0%       ~ (p=0.240 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.554 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.515 n=6)
Sum/BigEndian          53.36k ± 0%       53.34k ± 0%       ~ (p=0.784 n=6)
Sum/LittleEndian       53.35k ± 0%       53.33k ± 0%       ~ (p=0.180 n=6)
geomean                70.45k            70.44k       -0.02%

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
