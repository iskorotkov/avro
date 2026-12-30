## Benchmark report

**Changes over 3%: 68 up, 6 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `ArrayEncode_Int64_1B/n=10` | instructions/op | -3.76% |
| `ArrayDecode_Int32_1B/n=10` | instructions/op | +14.72% |
| `ArrayDecode_Int32_1B/n=100` | instructions/op | +7.45% |
| `ArrayDecode_Int32_1B/n=1000` | instructions/op | +8.16% |
| `ArrayDecode_Int32_2B/n=10` | instructions/op | +11.28% |
| `ArrayDecode_Int32_2B/n=100` | instructions/op | +4.47% |
| `ArrayDecode_Int32_2B/n=1000` | instructions/op | +3.98% |
| `ArrayDecode_Int32_Wide/n=10` | instructions/op | +10.78% |
| `ArrayDecode_Int32_Wide/n=100` | instructions/op | +3.20% |
| `ArrayDecode_Int64_1B/n=1000` | instructions/op | +4.11% |
| `ArrayDecode_Int64_2B/n=10` | instructions/op | +12.31% |
| `ArrayDecode_Int64_2B/n=100` | instructions/op | +5.08% |
| `ArrayDecode_Int64_2B/n=1000` | instructions/op | +6.56% |
| `ArrayDecode_Int64_Wide/n=10` | instructions/op | +9.56% |
| `ArrayDecode_Int64_Wide/n=100` | instructions/op | +3.73% |
| `ArrayDecode_Int64_Wide/n=1000` | instructions/op | +4.44% |
| `ArrayDecode_Float32/n=10` | instructions/op | +13.25% |
| `ArrayDecode_Float32/n=100` | instructions/op | +9.66% |
| `ArrayDecode_Float32/n=1000` | instructions/op | +11.86% |
| `ArrayDecode_Float64/n=10` | instructions/op | +13.05% |
| `ArrayDecode_Float64/n=100` | instructions/op | +8.84% |
| `ArrayDecode_Float64/n=1000` | instructions/op | +10.46% |
| `ArrayDecode_Bool/n=10` | instructions/op | +9.58% |
| `ArrayDecode_Bool/n=100` | instructions/op | +4.56% |
| `ArrayDecode_Bool/n=1000` | instructions/op | +5.88% |
| `ArrayDecode_String/n=100` | instructions/op | -6.57% |
| `ArrayDecode_String/n=1000` | instructions/op | -7.02% |
| `MapTextUnmarshalerDecode/10` | instructions/op | +7.87% |
| `MapTextUnmarshalerDecode/100` | instructions/op | +14.71% |
| `MapTextUnmarshalerDecode/1000` | instructions/op | +12.63% |
| `MapTextMarshalerEncode/10` | instructions/op | +5.88% |
| `MapTextMarshalerEncode/100` | instructions/op | +6.52% |
| `MapTextMarshalerEncode/1000` | instructions/op | +6.41% |
| `MapTimeKeyEncode/10` | instructions/op | +5.92% |
| `MapTimeKeyEncode/100` | instructions/op | +6.40% |
| `MapTimeKeyEncode/1000` | instructions/op | +6.60% |
| `SuperheroDecode` | instructions/op | +7.90% |
| `MapDecode/n=10` | instructions/op | +3.27% |
| `MapDecode/n=50` | instructions/op | +3.26% |
| `SkipRecursiveUnionDecode` | instructions/op | +31.85% |
| `UnionConverterEncoderBuild/2` | instructions/op | +5.84% |
| `UnionConverterEncoderBuild/32` | instructions/op | +4.06% |
| `ArrayDecode_Int32_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_1B/n=1000` | B/op | +16.10% |
| `ArrayDecode_Int32_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_2B/n=1000` | B/op | +15.50% |
| `ArrayDecode_Int32_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=100` | B/op | +16.09% |
| `ArrayDecode_Int32_Wide/n=1000` | B/op | +15.36% |
| `ArrayDecode_Int64_1B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_1B/n=1000` | B/op | +15.60% |
| `ArrayDecode_Int64_2B/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=100` | B/op | +16.09% |
| `ArrayDecode_Int64_2B/n=1000` | B/op | +15.49% |
| `ArrayDecode_Int64_Wide/n=10` | B/op | +16.09% |
| `ArrayDecode_Int64_Wide/n=100` | B/op | +16.16% |
| `ArrayDecode_Int64_Wide/n=1000` | B/op | +15.41% |
| `ArrayDecode_Float32/n=10` | B/op | +16.09% |
| `ArrayDecode_Float32/n=100` | B/op | +16.09% |
| `ArrayDecode_Float32/n=1000` | B/op | +16.14% |
| `ArrayDecode_Float64/n=10` | B/op | +16.09% |
| `ArrayDecode_Float64/n=100` | B/op | +16.09% |
| `ArrayDecode_Float64/n=1000` | B/op | +15.67% |
| `ArrayDecode_Bool/n=10` | B/op | +16.09% |
| `ArrayDecode_Bool/n=100` | B/op | +16.09% |
| `ArrayDecode_Bool/n=1000` | B/op | +15.98% |
| `ArrayDecode_String/n=10` | B/op | +6.51% |
| `ArrayDecode_String/n=100` | B/op | +6.47% |
| `EnumEncode/symbols=100/index=0` | B/op | -17.07% |
| `EnumEncode/symbols=100/index=99` | B/op | -44.12% |
| `EncodeWriteBufSize/128` | B/op | -10.97% |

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
ArrayEncode_Int32_1B/n=10               1.663k ± 1%       1.668k ± 2%        ~ (p=0.457 n=6)
ArrayEncode_Int32_1B/n=100              3.278k ± 0%       3.271k ± 1%        ~ (p=0.167 n=6)
ArrayEncode_Int32_1B/n=1000             21.93k ± 0%       21.87k ± 0%        ~ (p=0.041 n=6)
ArrayEncode_Int32_2B/n=10               1.727k ± 1%       1.745k ± 1%        ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=100              3.920k ± 0%       3.930k ± 0%        ~ (p=0.065 n=6)
ArrayEncode_Int32_2B/n=1000             28.41k ± 0%       28.39k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10             2.060k ± 1%       2.057k ± 1%        ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100            7.041k ± 1%       7.043k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000           59.42k ± 0%       59.43k ± 0%        ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=10               1.732k ± 1%       1.666k ± 3%   -3.76% (p=0.004 n=6)
ArrayEncode_Int64_1B/n=100              3.278k ± 1%       3.269k ± 0%        ~ (p=0.093 n=6)
ArrayEncode_Int64_1B/n=1000             21.87k ± 0%       21.89k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=10               1.732k ± 1%       1.729k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=100              3.927k ± 1%       3.923k ± 0%        ~ (p=0.190 n=6)
ArrayEncode_Int64_2B/n=1000             28.37k ± 0%       28.33k ± 0%        ~ (p=0.132 n=6)
ArrayEncode_Int64_Wide/n=10             2.502k ± 1%       2.498k ± 0%        ~ (p=0.784 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.25k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=1000           101.0k ± 1%       101.0k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10               2.709k ± 3%       3.108k ± 3%  +14.72% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=100              5.129k ± 1%       5.511k ± 1%   +7.45% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=1000             32.48k ± 0%       35.13k ± 0%   +8.16% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10               2.843k ± 3%       3.164k ± 1%  +11.28% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100              8.174k ± 0%       8.540k ± 0%   +4.47% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000             68.31k ± 0%       71.02k ± 0%   +3.98% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=10             3.119k ± 1%       3.455k ± 1%  +10.78% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100            11.72k ± 0%       12.10k ± 0%   +3.20% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000           108.5k ± 0%       111.4k ± 0%   +2.67% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10               2.943k ± 7%       2.923k ± 0%        ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100              5.446k ± 2%       5.535k ± 1%   +1.64% (p=0.009 n=6)
ArrayDecode_Int64_1B/n=1000             33.16k ± 1%       34.52k ± 0%   +4.11% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10               2.966k ± 1%       3.331k ± 1%  +12.31% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100              8.283k ± 0%       8.704k ± 0%   +5.08% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000             68.71k ± 1%       73.22k ± 0%   +6.56% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10             3.915k ± 0%       4.289k ± 1%   +9.56% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100            19.88k ± 0%       20.62k ± 0%   +3.73% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000           187.6k ± 0%       195.9k ± 0%   +4.44% (p=0.002 n=6)
ArrayDecode_Float32/n=10                2.330k ± 4%       2.639k ± 2%  +13.25% (p=0.002 n=6)
ArrayDecode_Float32/n=100               4.086k ± 1%       4.481k ± 1%   +9.66% (p=0.002 n=6)
ArrayDecode_Float32/n=1000              23.57k ± 0%       26.36k ± 1%  +11.86% (p=0.002 n=6)
ArrayDecode_Float64/n=10                2.427k ± 2%       2.743k ± 1%  +13.05% (p=0.002 n=6)
ArrayDecode_Float64/n=100               4.421k ± 3%       4.811k ± 1%   +8.84% (p=0.002 n=6)
ArrayDecode_Float64/n=1000              26.28k ± 1%       29.03k ± 1%  +10.46% (p=0.002 n=6)
ArrayDecode_Bool/n=10                   2.671k ± 3%       2.926k ± 2%   +9.58% (p=0.002 n=6)
ArrayDecode_Bool/n=100                  6.515k ± 2%       6.812k ± 1%   +4.56% (p=0.002 n=6)
ArrayDecode_Bool/n=1000                 46.04k ± 1%       48.74k ± 0%   +5.88% (p=0.002 n=6)
ArrayDecode_String/n=10                 4.574k ± 2%       4.659k ± 1%   +1.85% (p=0.009 n=6)
ArrayDecode_String/n=100                21.54k ± 1%       20.13k ± 0%   -6.57% (p=0.002 n=6)
ArrayDecode_String/n=1000               196.1k ± 1%       182.3k ± 0%   -7.02% (p=0.002 n=6)
EmbeddedValDecode                       1.389k ± 4%       1.344k ± 1%        ~ (p=0.180 n=6)
EmbeddedPtrDecode                       1.348k ± 5%       1.350k ± 1%        ~ (p=0.937 n=6)
EmbeddedValEncode                       1.258k ± 2%       1.289k ± 5%        ~ (p=0.180 n=6)
EmbeddedPtrEncode                       1.238k ± 3%       1.238k ± 2%        ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/10         5.050k ± 2%       5.039k ± 1%        ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/100        36.88k ± 0%       36.82k ± 0%        ~ (p=0.132 n=6)
EnumArrayTextMarshalerEncode/1000       358.1k ± 0%       358.1k ± 0%        ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=0            1.164k ± 2%       1.211k ± 5%        ~ (p=0.041 n=6)
EnumEncode/symbols=3/index=2            1.217k ± 1%       1.230k ± 7%        ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0          1.139k ± 1%       1.138k ± 6%        ~ (p=0.784 n=6)
EnumEncode/symbols=100/index=99         5.391k ± 0%       5.400k ± 1%        ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10             18.25k ± 4%       19.68k ± 1%   +7.87% (p=0.002 n=6)
MapTextUnmarshalerDecode/100            151.9k ± 2%       174.3k ± 4%  +14.71% (p=0.002 n=6)
MapTextUnmarshalerDecode/1000           1.926M ± 1%       2.169M ± 4%  +12.63% (p=0.002 n=6)
MapTextMarshalerEncode/10               8.804k ± 1%       9.321k ± 1%   +5.88% (p=0.002 n=6)
MapTextMarshalerEncode/100              64.77k ± 0%       68.99k ± 0%   +6.52% (p=0.002 n=6)
MapTextMarshalerEncode/1000             709.7k ± 0%       755.2k ± 0%   +6.41% (p=0.002 n=6)
MapTimeKeyEncode/10                     11.31k ± 1%       11.97k ± 2%   +5.92% (p=0.002 n=6)
MapTimeKeyEncode/100                    88.90k ± 0%       94.59k ± 0%   +6.40% (p=0.002 n=6)
MapTimeKeyEncode/1000                   886.5k ± 0%       945.0k ± 1%   +6.60% (p=0.002 n=6)
SuperheroDecode                         3.636k ± 1%       3.923k ± 0%   +7.90% (p=0.002 n=6)
SuperheroEncode                         3.206k ± 1%       3.239k ± 1%   +1.01% (p=0.002 n=6)
PartialSuperheroDecode                  1.678k ± 1%       1.699k ± 1%   +1.23% (p=0.002 n=6)
SuperheroGenericDecode                  40.74k ± 1%       41.74k ± 5%   +2.47% (p=0.009 n=6)
SuperheroGenericEncode                  5.139k ± 1%       5.065k ± 2%        ~ (p=0.026 n=6)
SuperheroWriteFlush                     2.801k ± 1%       2.834k ± 1%   +1.18% (p=0.002 n=6)
MapDecode/n=10                          40.60k ± 1%       41.92k ± 1%   +3.27% (p=0.002 n=6)
MapDecode/n=50                          177.1k ± 1%       182.9k ± 1%   +3.26% (p=0.002 n=6)
MapDecode/n=200                         789.8k ± 1%       810.9k ± 1%   +2.67% (p=0.002 n=6)
MapGenericDecode/n=10                   124.4k ± 1%       125.8k ± 2%        ~ (p=0.041 n=6)
MapGenericDecode/n=50                   565.7k ± 2%       568.4k ± 2%        ~ (p=0.132 n=6)
MapGenericDecode/n=200                  2.323M ± 1%       2.342M ± 1%        ~ (p=0.041 n=6)
DecodeSlabSize/128                      69.78k ± 0%       69.83k ± 0%        ~ (p=0.485 n=6)
DecodeSlabSize/512                      65.37k ± 0%       65.40k ± 2%        ~ (p=0.699 n=6)
DecodeSlabSize/1024                     64.55k ± 0%       65.11k ± 1%   +0.87% (p=0.004 n=6)
DecodeSlabSize/4096                     64.56k ± 0%       64.60k ± 1%        ~ (p=0.818 n=6)
EncodeWriteBufSize/128                  48.77k ± 0%       49.84k ± 1%   +2.19% (p=0.002 n=6)
EncodeWriteBufSize/512                  48.35k ± 0%       49.45k ± 0%   +2.27% (p=0.002 n=6)
EncodeWriteBufSize/1024                 48.34k ± 0%       49.46k ± 0%   +2.31% (p=0.002 n=6)
EncodeWriteBufSize/4096                 48.32k ± 0%       49.40k ± 0%   +2.22% (p=0.002 n=6)
DecodeReadBufSize/128                   76.35k ± 0%       77.71k ± 1%   +1.79% (p=0.002 n=6)
DecodeReadBufSize/512                   68.87k ± 0%       69.50k ± 0%   +0.91% (p=0.002 n=6)
DecodeReadBufSize/1024                  67.77k ± 0%       68.06k ± 1%        ~ (p=0.093 n=6)
DecodeReadBufSize/4096                  67.62k ± 0%       67.88k ± 1%        ~ (p=0.240 n=6)
NullableUnionPtrDecode                   979.6 ± 6%        979.2 ± 4%        ~ (p=0.818 n=6)
NullableUnionSliceDecode                1.068k ± 6%       1.117k ± 1%        ~ (p=0.041 n=6)
SkipUnionRecordDecode                   1.601k ± 1%       1.637k ± 1%   +2.28% (p=0.002 n=6)
SkipRecursiveUnionDecode                3.953k ± 0%       5.212k ± 1%  +31.85% (p=0.002 n=6)
UnionConverterEncoderBuild/2            80.42k ± 1%       85.11k ± 1%   +5.84% (p=0.002 n=6)
UnionConverterEncoderBuild/32           83.13k ± 2%       86.50k ± 3%   +4.06% (p=0.004 n=6)
SuperheroReadNext                                         15.45k ± 2%
RecursiveRecordDecode                                     75.27k ± 1%
RecursiveReadNext                                         2.510M ± 7%
LargeBlockDecode/long_array                               2.594M ± 0%
LargeBlockDecode/record_array                             28.22M ± 0%
LargeBlockDecode/generic_array                            83.29M ± 1%
LargeBlockDecode/map                                      85.70M ± 0%
geomean                                 15.36k            22.46k        +3.43%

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
ArrayDecode_Int32_1B/n=1000           720.5 ±  0%       836.5 ±  0%  +16.10% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000           745.0 ± 15%       860.5 ±  0%  +15.50% (p=0.004 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=100          696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int32_Wide/n=1000         761.5 ±  1%       878.5 ±  7%  +15.36% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=1000           747.0 ±  1%       863.5 ±  0%  +15.60% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=100            696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_2B/n=1000           794.0 ±  0%       917.0 ±  0%  +15.49% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=100          696.0 ±  0%       808.5 ±  0%  +16.16% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=1000         902.0 ±  9%      1041.0 ±  3%  +15.41% (p=0.002 n=6)
ArrayDecode_Float32/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float32/n=1000            718.5 ±  0%       834.5 ±  0%  +16.14% (p=0.002 n=6)
ArrayDecode_Float64/n=10              696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=100             696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Float64/n=1000            746.5 ±  0%       863.5 ±  1%  +15.67% (p=0.002 n=6)
ArrayDecode_Bool/n=10                 696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=100                696.0 ±  0%       808.0 ±  0%  +16.09% (p=0.002 n=6)
ArrayDecode_Bool/n=1000               707.0 ±  0%       820.0 ±  0%  +15.98% (p=0.002 n=6)
ArrayDecode_String/n=10             1.680Ki ±  0%     1.789Ki ±  0%   +6.51% (p=0.002 n=6)
ArrayDecode_String/n=100            1.689Ki ±  0%     1.799Ki ±  0%   +6.47% (p=0.002 n=6)
ArrayDecode_String/n=1000           9.483Ki ±  0%     9.576Ki ±  1%   +0.97% (p=0.002 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       74.00 ±  1%       73.50 ±  1%        ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%        ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.361Ki ±  0%     4.355Ki ±  1%        ~ (p=0.184 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%        ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        20.50 ±  2%       17.00 ±  0%  -17.07% (p=0.002 n=6)
EnumEncode/symbols=100/index=99       34.00 ±  3%       19.00 ±  5%  -44.12% (p=0.002 n=6)
MapTextUnmarshalerDecode/10           644.0 ±  0%       644.5 ±  0%        ~ (p=0.121 n=6)
MapTextUnmarshalerDecode/100        4.884Ki ±  0%     4.892Ki ±  0%        ~ (p=0.084 n=6)
MapTextUnmarshalerDecode/1000       96.79Ki ±  0%     96.79Ki ±  0%        ~ (p=0.530 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%        ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.53Ki ±  1%     15.58Ki ±  4%        ~ (p=0.232 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.505Ki ±  0%     2.510Ki ±  1%        ~ (p=0.056 n=6)
MapTimeKeyEncode/1000               31.08Ki ± 25%     31.82Ki ±  9%        ~ (p=0.909 n=6)
SuperheroDecode                       51.00 ±  2%       50.50 ±  3%        ~ (p=0.424 n=6)
SuperheroEncode                       114.0 ±  0%       113.0 ±  0%   -0.88% (p=0.002 n=6)
PartialSuperheroDecode                10.00 ±  0%       10.00 ± 10%        ~ (p=0.455 n=6)
SuperheroGenericDecode              2.039Ki ±  0%     2.018Ki ±  1%   -1.03% (p=0.002 n=6)
SuperheroGenericEncode                83.00 ±  1%       82.00 ±  1%        ~ (p=0.067 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.736Ki ±  0%     2.739Ki ±  0%   +0.11% (p=0.002 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%        ~ (p=0.056 n=6)
MapDecode/n=200                     54.64Ki ±  0%     54.64Ki ±  0%        ~ (p=0.727 n=6)
MapGenericDecode/n=10               7.763Ki ±  0%     7.764Ki ±  0%        ~ (p=0.747 n=6)
MapGenericDecode/n=50               34.14Ki ±  0%     34.16Ki ±  0%        ~ (p=0.366 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%        ~ (p=1.000 n=6)
DecodeSlabSize/128                  3.183Ki ±  0%     3.182Ki ±  1%        ~ (p=0.184 n=6)
DecodeSlabSize/512                  2.680Ki ±  0%     2.683Ki ±  2%        ~ (p=0.061 n=6)
DecodeSlabSize/1024                 2.611Ki ±  0%     2.616Ki ±  1%        ~ (p=0.056 n=6)
DecodeSlabSize/4096                 2.605Ki ±  0%     2.618Ki ±  1%        ~ (p=0.104 n=6)
EncodeWriteBufSize/128                77.50 ±  5%       69.00 ± 46%  -10.97% (p=0.002 n=6)
EncodeWriteBufSize/512                53.50 ±  5%       54.50 ± 45%        ~ (p=0.468 n=6)
EncodeWriteBufSize/1024               52.50 ± 14%       52.00 ± 44%        ~ (p=0.987 n=6)
EncodeWriteBufSize/4096               14.00 ± 14%       13.50 ± 48%        ~ (p=0.288 n=6)
DecodeReadBufSize/128               4.022Ki ±  0%     4.135Ki ±  1%   +2.79% (p=0.002 n=6)
DecodeReadBufSize/512               3.853Ki ±  0%     3.966Ki ±  1%   +2.94% (p=0.002 n=6)
DecodeReadBufSize/1024              4.257Ki ±  0%     4.371Ki ±  1%   +2.67% (p=0.002 n=6)
DecodeReadBufSize/4096              7.226Ki ±  0%     7.340Ki ±  0%   +1.57% (p=0.002 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%        ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%        ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ± 50%        ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2        7.852Ki ±  0%     8.059Ki ±  0%   +2.64% (p=0.002 n=6)
UnionConverterEncoderBuild/32       8.036Ki ±  1%     8.127Ki ±  0%   +1.14% (p=0.002 n=6)
SuperheroReadNext                                     1.625Ki ±  0%
RecursiveRecordDecode                                 1.562Ki ±  0%
RecursiveReadNext                                     721.6Ki ±  0%
LargeBlockDecode/long_array                           784.1Ki ±  0%
LargeBlockDecode/record_array                         2.292Mi ±  0%
LargeBlockDecode/generic_array                        2.295Mi ±  0%
LargeBlockDecode/map                                  4.565Mi ±  0%
geomean                                           ²                   +3.48%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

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
MapTimeKeyEncode/1000                4.000 ± 25%      4.000 ±  0%       ~ (p=0.455 n=6)
SuperheroDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ±  0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ±  0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ±  0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ±  0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ±  0%      176.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ±  0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.50 ±  2%      26.00 ±  4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ±  0%      6.000 ± 17%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                  3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ±  0%      29.00 ±  3%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                11.00 ±  0%      11.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024               8.000 ±  0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ±  0%      7.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2         200.0 ±  0%      202.0 ±  0%  +1.00% (p=0.002 n=6)
UnionConverterEncoderBuild/32        200.0 ±  0%      202.0 ±  0%  +1.00% (p=0.002 n=6)
SuperheroReadNext                                     28.00 ±  0%
RecursiveRecordDecode                                 100.0 ±  0%
RecursiveReadNext                                    4.398k ±  0%
LargeBlockDecode/long_array                           2.000 ±  0%
LargeBlockDecode/record_array                         52.00 ±  2%
LargeBlockDecode/generic_array                       100.0k ±  0%
LargeBlockDecode/map                                 100.8k ±  0%
geomean                                          ²                 +0.04%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        101.1k ± 1%       100.8k ± 2%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       68.00k ± 1%       67.90k ± 1%       ~ (p=1.000 n=6)
geomean                               82.91k            82.74k       -0.20%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
ZstdEncodeDecodeLowEntropyLong    31.28Ki ± 1%   31.03Ki ± 18%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong   35.25Ki ± 5%   35.07Ki ±  5%       ~ (p=0.132 n=6)
geomean                           33.21Ki        32.99Ki        -0.66%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.485 n=6)
Sum/BigEndian          53.36k ± 0%       53.35k ± 0%       ~ (p=0.190 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.784 n=6)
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
