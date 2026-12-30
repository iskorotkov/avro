## Benchmark report

**Changes over 3%: 5 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +15.21% |
| `SkipUnionRecordDecode` | instructions/op | +7.23% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.75% |
| `RecursiveReadNext` | instructions/op | +8.43% |
| `SchemaParse` | instructions/op | +7.98% |

`ddf0165` (base) vs `cc14cb0` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │                head.txt                │
                                       │ instructions/op │ instructions/op  vs base               │
ArrayEncode_Int32_1B/n=10                    1.684k ± 2%      1.673k ±  2%        ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100                   3.272k ± 1%      3.263k ±  1%        ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=1000                  21.89k ± 0%      21.89k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                    1.741k ± 1%      1.731k ±  1%        ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=100                   3.931k ± 0%      3.926k ±  0%        ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=1000                  28.37k ± 0%      28.39k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                  2.060k ± 0%      2.056k ±  1%        ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100                 7.036k ± 0%      7.050k ±  0%        ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=1000                59.47k ± 0%      59.42k ±  0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10                    1.668k ± 5%      1.721k ±  2%        ~ (p=0.102 n=6)
ArrayEncode_Int64_1B/n=100                   3.263k ± 2%      3.267k ±  1%        ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%      21.87k ±  0%        ~ (p=0.065 n=6)
ArrayEncode_Int64_2B/n=10                    1.730k ± 1%      1.732k ±  1%        ~ (p=0.623 n=6)
ArrayEncode_Int64_2B/n=100                   3.924k ± 0%      3.922k ±  1%        ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                  28.36k ± 0%      28.34k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10                  2.495k ± 0%      2.495k ±  1%        ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%      11.25k ±  0%        ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=1000                101.1k ± 0%      101.1k ±  0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                    3.104k ± 3%      3.092k ±  2%        ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                   5.524k ± 2%      5.516k ±  0%        ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=1000                  35.13k ± 0%      35.21k ±  1%        ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=10                    3.172k ± 1%      3.174k ±  1%        ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=100                   8.533k ± 0%      8.546k ±  0%        ~ (p=0.132 n=6)
ArrayDecode_Int32_2B/n=1000                  71.10k ± 1%      70.96k ±  0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=10                  3.457k ± 1%      3.469k ±  0%        ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=100                 12.11k ± 0%      12.11k ±  0%        ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 1%      111.4k ±  0%        ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10                    2.924k ± 0%      2.919k ±  1%        ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=100                   5.497k ± 0%      5.533k ±  1%        ~ (p=0.093 n=6)
ArrayDecode_Int64_1B/n=1000                  34.54k ± 0%      34.62k ±  1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                    3.342k ± 1%      3.363k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=100                   8.734k ± 0%      8.712k ±  0%        ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=1000                  73.46k ± 1%      73.34k ±  1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=10                  4.303k ± 1%      4.304k ±  1%        ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                 20.63k ± 0%      20.58k ±  0%        ~ (p=0.026 n=6)
ArrayDecode_Int64_Wide/n=1000                196.3k ± 0%      196.4k ±  0%        ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                     2.637k ± 1%      2.643k ±  2%        ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100                    4.480k ± 0%      4.468k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_Float32/n=1000                   26.38k ± 1%      26.37k ±  1%        ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                     2.751k ± 1%      2.747k ±  2%        ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                    4.806k ± 0%      4.805k ±  1%        ~ (p=1.000 n=6)
ArrayDecode_Float64/n=1000                   29.07k ± 1%      29.02k ±  0%        ~ (p=0.240 n=6)
ArrayDecode_Bool/n=10                        2.912k ± 1%      2.918k ±  1%        ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                       6.815k ± 1%      6.832k ±  1%        ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                      48.96k ± 0%      48.88k ±  1%        ~ (p=0.132 n=6)
ArrayDecode_String/n=10                      4.637k ± 1%      4.654k ±  1%        ~ (p=0.589 n=6)
ArrayDecode_String/n=100                     20.15k ± 0%      20.18k ±  0%        ~ (p=0.937 n=6)
ArrayDecode_String/n=1000                    182.8k ± 1%      183.1k ±  1%        ~ (p=0.699 n=6)
UnionMapEncode/long                          2.944k ± 5%      3.012k ±  3%        ~ (p=0.699 n=6)
UnionMapEncode/string                        2.684k ± 4%      2.637k ±  5%        ~ (p=0.394 n=6)
TypeConvertersDecode/hit                      572.4 ± 1%       572.0 ±  0%        ~ (p=0.485 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%       428.9 ±  0%        ~ (p=1.000 n=6)
GenericDecodeWithConverter                   5.108k ± 1%      5.092k ±  1%        ~ (p=0.485 n=6)
NullableUnionConverterDecode/ptr             2.781k ± 3%      2.779k ±  1%        ~ (p=0.699 n=6)
NullableUnionConverterDecode/slice           2.705k ± 3%      2.704k ±  1%        ~ (p=0.900 n=6)
EmbeddedValDecode                            1.349k ± 1%      1.359k ±  2%        ~ (p=0.788 n=6)
EmbeddedPtrDecode                            1.346k ± 2%      1.347k ±  3%        ~ (p=1.000 n=6)
EmbeddedValEncode                            1.244k ± 1%      1.254k ±  6%        ~ (p=0.732 n=6)
EmbeddedPtrEncode                            1.257k ± 2%      1.257k ±  2%        ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/10              5.075k ± 1%      5.115k ±  2%        ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/100             36.85k ± 0%      36.85k ±  0%        ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/1000            358.2k ± 1%      358.1k ±  0%        ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0                 1.170k ± 4%      1.227k ± 10%        ~ (p=0.065 n=6)
EnumEncode/symbols=3/index=2                 1.221k ± 2%      1.248k ±  7%        ~ (p=0.058 n=6)
EnumEncode/symbols=100/index=0               1.127k ± 2%      1.160k ±  8%   +2.93% (p=0.009 n=6)
EnumEncode/symbols=100/index=99              5.387k ± 1%      5.415k ±  1%        ~ (p=0.024 n=6)
MapTextUnmarshalerDecode/10                  19.64k ± 1%      19.66k ±  1%        ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100                 173.5k ± 3%      172.6k ±  4%        ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/1000                2.108M ± 3%      2.089M ±  5%        ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                    9.333k ± 1%      9.312k ±  1%        ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                   69.06k ± 0%      69.02k ±  1%        ~ (p=0.699 n=6)
MapTextMarshalerEncode/1000                  754.8k ± 0%      755.6k ±  0%        ~ (p=0.240 n=6)
MapTimeKeyEncode/10                          12.06k ± 1%      11.98k ±  2%        ~ (p=0.240 n=6)
MapTimeKeyEncode/100                         94.82k ± 0%      94.93k ±  0%        ~ (p=0.132 n=6)
MapTimeKeyEncode/1000                        945.1k ± 0%      944.1k ±  0%        ~ (p=0.589 n=6)
SuperheroDecode                              3.942k ± 1%      3.924k ±  1%        ~ (p=0.416 n=6)
SuperheroEncode                              3.258k ± 1%      3.251k ±  1%        ~ (p=0.937 n=6)
PartialSuperheroDecode                       1.714k ± 1%      1.714k ±  1%        ~ (p=0.792 n=6)
SuperheroGenericDecode                       41.25k ± 2%      41.34k ±  1%        ~ (p=0.699 n=6)
SuperheroReadNext                            15.50k ± 1%      17.85k ±  2%  +15.21% (p=0.002 n=6)
SuperheroGenericEncode                       30.75k ± 2%      30.64k ±  2%        ~ (p=0.699 n=6)
SuperheroWriteFlush                          2.840k ± 1%      2.846k ±  1%        ~ (p=0.738 n=6)
MapDecode/n=10                               41.66k ± 1%      41.86k ±  1%        ~ (p=0.132 n=6)
MapDecode/n=50                               181.4k ± 1%      182.8k ±  0%   +0.78% (p=0.002 n=6)
MapDecode/n=200                              815.6k ± 1%      814.4k ±  1%        ~ (p=0.937 n=6)
MapGenericDecode/n=10                        126.2k ± 2%      125.4k ±  2%        ~ (p=0.818 n=6)
MapGenericDecode/n=50                        571.2k ± 2%      572.9k ±  1%        ~ (p=0.485 n=6)
MapGenericDecode/n=200                       2.361M ± 2%      2.352M ±  0%        ~ (p=0.180 n=6)
DecodeSlabSize/128                           69.99k ± 0%      69.85k ±  1%        ~ (p=0.485 n=6)
DecodeSlabSize/512                           65.56k ± 1%      65.55k ±  0%        ~ (p=0.937 n=6)
DecodeSlabSize/1024                          65.08k ± 0%      65.15k ±  0%        ~ (p=0.818 n=6)
DecodeSlabSize/4096                          64.76k ± 1%      64.81k ±  1%        ~ (p=0.818 n=6)
EncodeWriteBufSize/128                       49.81k ± 0%      49.77k ±  0%        ~ (p=0.240 n=6)
EncodeWriteBufSize/512                       49.47k ± 0%      49.46k ±  0%        ~ (p=0.394 n=6)
EncodeWriteBufSize/1024                      49.43k ± 0%      49.43k ±  0%        ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                      49.42k ± 0%      49.41k ±  0%        ~ (p=0.589 n=6)
DecodeReadBufSize/128                        77.66k ± 1%      77.62k ±  1%        ~ (p=0.937 n=6)
DecodeReadBufSize/512                        69.55k ± 0%      69.47k ±  0%        ~ (p=0.589 n=6)
DecodeReadBufSize/1024                       68.01k ± 0%      68.28k ±  1%        ~ (p=0.240 n=6)
DecodeReadBufSize/4096                       68.06k ± 1%      68.13k ±  1%        ~ (p=0.818 n=6)
NullableUnionPtrDecode                        991.4 ± 3%       967.2 ±  3%        ~ (p=0.143 n=6)
NullableUnionSliceDecode                     1.117k ± 1%      1.117k ±  1%        ~ (p=0.937 n=6)
SkipUnionRecordDecode                        1.625k ± 1%      1.743k ±  1%   +7.23% (p=0.002 n=6)
SkipRecursiveUnionDecode                     5.202k ± 1%      5.917k ±  0%  +13.75% (p=0.002 n=6)
RecursiveRecordDecode                        74.90k ± 2%      75.41k ±  1%        ~ (p=0.310 n=6)
RecursiveArrayDecode                         243.3k ± 1%      243.4k ±  1%        ~ (p=0.394 n=6)
ResolvedRecordDecode                         1.882k ± 2%      1.882k ±  1%        ~ (p=0.660 n=6)
RecursiveReadNext                            2.542M ± 6%      2.757M ±  5%   +8.43% (p=0.004 n=6)
LargeBlockDecode/long_array                  2.593M ± 0%      2.598M ±  0%        ~ (p=0.132 n=6)
LargeBlockDecode/record_array                28.22M ± 0%      28.23M ±  0%        ~ (p=0.310 n=6)
LargeBlockDecode/generic_array               83.29M ± 0%      83.31M ±  0%        ~ (p=0.818 n=6)
LargeBlockDecode/map                         85.62M ± 0%      85.78M ±  0%   +0.19% (p=0.009 n=6)
UnionConverterEncoderBuild/2                 84.76k ± 2%      85.17k ±  2%        ~ (p=0.485 n=6)
UnionConverterEncoderBuild/32                85.84k ± 2%      85.67k ±  2%        ~ (p=0.394 n=6)
UnionGenericDecode                           16.60k ± 1%      16.70k ±  1%        ~ (p=0.132 n=6)
UnionGenericEncode                           10.16k ± 2%      10.19k ±  3%        ~ (p=0.818 n=6)
UnionMapStructDecode                         13.52k ± 1%      13.52k ±  2%        ~ (p=0.699 n=6)
UnionResolvedStructDecode/registered         3.864k ± 1%      3.869k ±  1%        ~ (p=0.818 n=6)
UnionResolvedStructDecode/unregistered       12.70k ± 1%      12.62k ±  1%        ~ (p=0.180 n=6)
CodecBuildDisableCaching                     50.11k ± 3%      50.24k ±  2%        ~ (p=1.000 n=6)
SchemaParse                                  535.4k ± 1%      578.2k ±  2%   +7.98% (p=0.002 n=6)
geomean                                      19.72k           19.82k         +0.52%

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
ArrayDecode_Int32_1B/n=1000                836.0 ±  0%       836.5 ±  3%       ~ (p=0.182 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.0 ±  5%       861.0 ±  0%       ~ (p=0.556 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.0 ±  0%       877.5 ±  0%       ~ (p=0.719 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.0 ±  0%       865.5 ±  0%       ~ (p=0.193 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                919.0 ±  1%       917.5 ±  0%       ~ (p=0.442 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=0.455 n=6)
ArrayDecode_Int64_Wide/n=1000            1.028Ki ±  2%     1.010Ki ±  0%       ~ (p=0.119 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  0%       835.0 ±  0%       ~ (p=0.294 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 866.0 ±  0%       864.5 ±  1%       ~ (p=0.141 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.589Ki ±  0%     9.607Ki ±  1%       ~ (p=0.056 n=6)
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
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.360Ki ±  0%       ~ (p=0.545 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       646.0 ±  0%       ~ (p=0.197 n=6)
MapTextUnmarshalerDecode/100             4.895Ki ±  0%     4.886Ki ±  0%       ~ (p=0.515 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.79Ki ±  0%       ~ (p=0.727 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.58Ki ±  1%     15.64Ki ±  1%       ~ (p=0.076 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  2%     31.54Ki ±  2%       ~ (p=0.242 n=6)
SuperheroDecode                            51.00 ±  0%       51.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.013Ki ±  0%     2.012Ki ±  0%       ~ (p=0.433 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.739Ki ±  0%     2.738Ki ±  0%       ~ (p=0.394 n=6)
MapDecode/n=50                           11.23Ki ±  0%     11.24Ki ±  0%       ~ (p=0.498 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.767Ki ±  0%     7.765Ki ±  0%       ~ (p=0.552 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.14Ki ±  0%       ~ (p=0.175 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.485 n=6)
DecodeSlabSize/128                       3.183Ki ±  0%     3.185Ki ±  0%       ~ (p=0.307 n=6)
DecodeSlabSize/512                       2.682Ki ±  0%     2.684Ki ±  0%       ~ (p=0.381 n=6)
DecodeSlabSize/1024                      2.615Ki ±  0%     2.617Ki ±  0%       ~ (p=0.708 n=6)
DecodeSlabSize/4096                      2.618Ki ±  0%     2.615Ki ±  0%       ~ (p=0.524 n=6)
EncodeWriteBufSize/128                     68.00 ± 15%       67.00 ± 10%       ~ (p=0.699 n=6)
EncodeWriteBufSize/512                     55.00 ±  2%       54.50 ± 16%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    52.00 ±  2%       51.50 ±  3%       ~ (p=0.799 n=6)
EncodeWriteBufSize/4096                    13.50 ±  4%       14.00 ±  7%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.134Ki ±  0%     4.134Ki ±  0%       ~ (p=0.636 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.967Ki ±  0%       ~ (p=0.998 n=6)
DecodeReadBufSize/1024                   4.370Ki ±  0%     4.370Ki ±  0%       ~ (p=0.706 n=6)
DecodeReadBufSize/4096                   7.341Ki ±  0%     7.339Ki ±  0%       ~ (p=0.307 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.000 ± 50%       ~ (p=0.567 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.227 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.693 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.184 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.080 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.688 n=6)
UnionConverterEncoderBuild/2             8.042Ki ±  0%     8.045Ki ±  0%       ~ (p=0.418 n=6)
UnionConverterEncoderBuild/32            8.172Ki ±  0%     8.153Ki ±  1%       ~ (p=0.394 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  4%       ~ (p=0.455 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.0 ±  0%       ~ (p=0.545 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ±  0%       ~ (p=0.636 n=6)
CodecBuildDisableCaching                 3.778Ki ±  0%     3.779Ki ±  0%       ~ (p=0.716 n=6)
SchemaParse                              39.94Ki ±  0%     39.93Ki ±  0%       ~ (p=0.193 n=6)
geomean                                                ²                  -0.36%               ²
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
MapGenericDecode/n=10                     176.0 ± 1%      176.0 ± 1%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 9%      11.00 ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ± 1%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ± 2%      53.00 ± 4%       ~ (p=0.184 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.080 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.688 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=0.182 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.510M ± 1%       1.510M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        104.6k ± 1%       103.8k ± 1%       ~ (p=0.180 n=6)
ZstdEncodeDecodeHighEntropyLong       67.27k ± 2%       68.05k ± 2%       ~ (p=0.180 n=6)
geomean                               219.8k            220.1k       +0.13%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 12%   122.8Ki ± 12%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    30.55Ki ±  6%   30.80Ki ±  4%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong   35.30Ki ±  1%   35.14Ki ±  2%       ~ (p=0.937 n=6)
geomean                           50.98Ki         51.04Ki        +0.11%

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
Crc64/64KB             853.0k ± 0%       853.1k ± 0%  +0.01% (p=0.002 n=6)
Crc64/4KB              53.37k ± 0%       53.36k ± 0%  -0.01% (p=0.004 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.394 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.026 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.180 n=6)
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

pkg: github.com/iskorotkov/avro/v2/soe
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.030k ± 0%       1.030k ± 1%       ~ (p=0.667 n=6)
EncodeRecord             1.303k ± 2%       1.291k ± 1%       ~ (p=0.126 n=6)
AppendEncodeSmall         864.1 ± 3%        862.7 ± 0%       ~ (p=0.177 n=6)
AppendEncodeRecord       1.106k ± 2%       1.105k ± 0%       ~ (p=0.169 n=6)
geomean                  1.064k            1.061k       -0.30%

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
