## Benchmark report

**Changes over 4%: 5 worse, 0 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +15.55% |
| `SkipUnionRecordDecode` | instructions/op | +6.46% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.49% |
| `RecursiveReadNext` | instructions/op | +10.87% |
| `SchemaParse` | instructions/op | +7.15% |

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
ArrayEncode_Int32_1B/n=10                   1.665k ±  3%       1.669k ± 3%        ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=100                  3.268k ±  0%       3.268k ± 0%        ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=1000                 21.87k ±  1%       21.87k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10                   1.731k ±  1%       1.736k ± 1%        ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=100                  3.929k ±  0%       3.924k ± 0%        ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%       28.45k ± 0%        ~ (p=0.041 n=6)
ArrayEncode_Int32_Wide/n=10                 2.048k ±  0%       2.056k ± 0%        ~ (p=0.015 n=6)
ArrayEncode_Int32_Wide/n=100                7.043k ±  0%       7.043k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=1000               59.48k ±  0%       59.47k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10                   1.677k ±  4%       1.688k ± 3%        ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                  3.265k ±  0%       3.266k ± 0%        ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%       21.90k ± 0%        ~ (p=0.853 n=6)
ArrayEncode_Int64_2B/n=10                   1.729k ±  0%       1.730k ± 1%        ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                  3.922k ±  0%       3.919k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=1000                 28.34k ±  0%       28.35k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10                 2.490k ±  0%       2.497k ± 0%        ~ (p=0.223 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%       11.24k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%       101.1k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                   3.107k ±  3%       3.109k ± 2%        ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=100                  5.541k ±  1%       5.515k ± 0%   -0.48% (p=0.004 n=6)
ArrayDecode_Int32_1B/n=1000                 35.10k ±  0%       35.18k ± 0%        ~ (p=0.132 n=6)
ArrayDecode_Int32_2B/n=10                   3.167k ±  1%       3.180k ± 1%        ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=100                  8.550k ±  0%       8.542k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=1000                 70.85k ±  0%       70.94k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                 3.463k ±  1%       3.456k ± 1%        ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=100                12.11k ±  0%       12.11k ± 0%        ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%       111.4k ± 0%        ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=10                   2.925k ±  1%       2.915k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100                  5.527k ±  1%       5.516k ± 1%        ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000                 34.62k ±  1%       34.64k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                   3.333k ±  1%       3.343k ± 1%        ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=100                  8.719k ±  1%       8.724k ± 1%        ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=1000                 73.35k ±  0%       73.39k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=10                 4.297k ±  0%       4.293k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.63k ±  0%       20.59k ± 0%        ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=1000               196.1k ±  0%       195.7k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                    2.645k ±  1%       2.640k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Float32/n=100                   4.482k ±  0%       4.467k ± 1%        ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                  26.32k ±  1%       26.36k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                    2.742k ±  1%       2.742k ± 1%        ~ (p=0.937 n=6)
ArrayDecode_Float64/n=100                   4.816k ±  1%       4.815k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Float64/n=1000                  29.07k ±  1%       29.03k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                       2.917k ±  1%       2.929k ± 1%        ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                      6.814k ±  0%       6.828k ± 1%        ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                     48.90k ±  1%       48.87k ± 1%        ~ (p=0.937 n=6)
ArrayDecode_String/n=10                     4.710k ±  1%       4.622k ± 3%        ~ (p=0.065 n=6)
ArrayDecode_String/n=100                    20.13k ±  1%       20.19k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_String/n=1000                   183.0k ±  1%       183.2k ± 1%        ~ (p=0.394 n=6)
UnionMapEncode/long                         3.006k ±  3%       2.993k ± 4%        ~ (p=1.000 n=6)
UnionMapEncode/string                       2.643k ±  5%       2.639k ± 6%        ~ (p=1.000 n=6)
TypeConvertersDecode/hit                     571.6 ±  1%        574.5 ± 3%        ~ (p=0.329 n=6)
TypeConvertersDecode/miss                    428.9 ± 15%        428.8 ± 0%        ~ (p=0.571 n=6)
GenericDecodeWithConverter                  5.101k ±  1%       5.089k ± 1%        ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr            2.772k ±  1%       2.779k ± 3%        ~ (p=0.180 n=6)
NullableUnionConverterDecode/slice          2.705k ±  1%       2.712k ± 3%        ~ (p=0.485 n=6)
EmbeddedValDecode                           1.336k ±  0%       1.336k ± 0%        ~ (p=1.000 n=6)
EmbeddedPtrDecode                           1.346k ±  2%       1.370k ± 2%        ~ (p=0.102 n=6)
EmbeddedValEncode                           1.231k ± 10%       1.245k ± 3%        ~ (p=0.589 n=6)
EmbeddedPtrEncode                           1.258k ±  3%       1.246k ± 1%        ~ (p=0.660 n=6)
EnumArrayTextMarshalerEncode/10             5.078k ±  1%       5.059k ± 2%        ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100            36.89k ±  0%       36.87k ± 0%        ~ (p=0.065 n=6)
EnumArrayTextMarshalerEncode/1000           358.1k ±  0%       358.1k ± 0%        ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                1.214k ±  7%       1.182k ± 5%        ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2                1.235k ±  2%       1.213k ± 1%        ~ (p=0.065 n=6)
EnumEncode/symbols=100/index=0              1.142k ±  1%       1.142k ± 2%        ~ (p=0.974 n=6)
EnumEncode/symbols=100/index=99             5.407k ±  0%       5.405k ± 1%        ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10                 19.66k ±  1%       19.93k ± 3%        ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100                174.7k ±  1%       173.8k ± 2%        ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/1000               2.151M ±  3%       2.144M ± 3%        ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                   9.313k ±  2%       9.321k ± 1%        ~ (p=1.000 n=6)
MapTextMarshalerEncode/100                  69.09k ±  0%       69.12k ± 0%        ~ (p=0.485 n=6)
MapTextMarshalerEncode/1000                 755.8k ±  0%       755.9k ± 0%        ~ (p=0.699 n=6)
MapTimeKeyEncode/10                         12.06k ±  1%       11.98k ± 1%        ~ (p=0.589 n=6)
MapTimeKeyEncode/100                        94.81k ±  0%       94.82k ± 0%        ~ (p=0.818 n=6)
MapTimeKeyEncode/1000                       946.1k ±  1%       944.9k ± 1%        ~ (p=0.485 n=6)
SuperheroDecode                             3.933k ±  1%       3.923k ± 1%        ~ (p=0.132 n=6)
SuperheroEncode                             3.263k ±  1%       3.256k ± 1%        ~ (p=0.290 n=6)
PartialSuperheroDecode                      1.706k ±  2%       1.690k ± 1%        ~ (p=0.058 n=6)
SuperheroGenericDecode                      41.10k ±  2%       40.97k ± 2%        ~ (p=0.589 n=6)
SuperheroReadNext                           15.47k ±  2%       17.87k ± 2%  +15.55% (p=0.002 n=6)
SuperheroGenericEncode                      30.59k ±  2%       30.51k ± 2%        ~ (p=0.240 n=6)
SuperheroWriteFlush                         2.852k ±  1%       2.852k ± 1%        ~ (p=0.974 n=6)
MapDecode/n=10                              41.88k ±  1%       41.92k ± 0%        ~ (p=1.000 n=6)
MapDecode/n=50                              181.9k ±  1%       181.8k ± 1%        ~ (p=0.699 n=6)
MapDecode/n=200                             811.2k ±  1%       810.9k ± 0%        ~ (p=0.818 n=6)
MapGenericDecode/n=10                       125.2k ±  1%       125.8k ± 1%        ~ (p=0.818 n=6)
MapGenericDecode/n=50                       573.9k ±  1%       570.1k ± 1%        ~ (p=0.310 n=6)
MapGenericDecode/n=200                      2.345M ±  1%       2.349M ± 0%        ~ (p=0.589 n=6)
DecodeSlabSize/128                          70.30k ±  1%       70.29k ± 1%        ~ (p=0.937 n=6)
DecodeSlabSize/512                          65.57k ±  0%       65.65k ± 1%        ~ (p=0.394 n=6)
DecodeSlabSize/1024                         65.02k ±  1%       65.13k ± 1%        ~ (p=0.589 n=6)
DecodeSlabSize/4096                         64.69k ±  0%       64.73k ± 0%        ~ (p=0.937 n=6)
EncodeWriteBufSize/128                      49.76k ±  0%       49.79k ± 1%        ~ (p=0.132 n=6)
EncodeWriteBufSize/512                      49.47k ±  0%       49.46k ± 0%        ~ (p=0.065 n=6)
EncodeWriteBufSize/1024                     49.45k ±  0%       49.44k ± 0%        ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                     49.40k ±  0%       49.42k ± 0%        ~ (p=0.240 n=6)
DecodeReadBufSize/128                       77.59k ±  1%       77.44k ± 1%        ~ (p=0.818 n=6)
DecodeReadBufSize/512                       69.70k ±  1%       69.74k ± 1%        ~ (p=0.937 n=6)
DecodeReadBufSize/1024                      68.43k ±  1%       68.18k ± 0%        ~ (p=0.240 n=6)
DecodeReadBufSize/4096                      67.88k ±  1%       67.99k ± 1%        ~ (p=0.589 n=6)
NullableUnionPtrDecode                       990.9 ±  2%        991.3 ± 2%        ~ (p=0.513 n=6)
NullableUnionSliceDecode                    1.131k ±  2%       1.132k ± 2%        ~ (p=0.513 n=6)
SkipUnionRecordDecode                       1.638k ±  2%       1.744k ± 1%   +6.46% (p=0.002 n=6)
SkipRecursiveUnionDecode                    5.215k ±  0%       5.918k ± 0%  +13.49% (p=0.002 n=6)
RecursiveRecordDecode                       75.20k ±  1%       75.31k ± 3%        ~ (p=0.699 n=6)
RecursiveArrayDecode                        244.2k ±  1%       245.5k ± 0%        ~ (p=0.132 n=6)
ResolvedRecordDecode                        1.880k ±  1%       1.882k ± 1%        ~ (p=0.374 n=6)
RecursiveReadNext                           2.465M ±  6%       2.733M ± 6%  +10.87% (p=0.002 n=6)
LargeBlockDecode/long_array                 2.596M ±  0%       2.601M ± 1%        ~ (p=0.065 n=6)
LargeBlockDecode/record_array               28.22M ±  0%       28.23M ± 0%        ~ (p=0.180 n=6)
LargeBlockDecode/generic_array              83.34M ±  0%       83.35M ± 0%        ~ (p=1.000 n=6)
LargeBlockDecode/map                        85.76M ±  0%       85.64M ± 0%        ~ (p=0.041 n=6)
UnionConverterEncoderBuild/2                84.88k ±  1%       84.66k ± 2%        ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32               84.93k ±  2%       85.41k ± 4%        ~ (p=0.394 n=6)
UnionGenericDecode                          16.58k ±  1%       16.59k ± 2%        ~ (p=0.818 n=6)
UnionGenericEncode                          10.16k ±  2%       10.20k ± 3%        ~ (p=0.818 n=6)
UnionMapStructDecode                        13.50k ±  1%       13.54k ± 2%        ~ (p=0.485 n=6)
UnionResolvedStructDecode/registered        3.848k ±  1%       3.895k ± 1%        ~ (p=0.015 n=6)
UnionResolvedStructDecode/unregistered      12.54k ±  1%       12.66k ± 2%        ~ (p=0.310 n=6)
CodecBuildDisableCaching                    50.43k ±  2%       50.25k ± 1%        ~ (p=0.589 n=6)
SchemaParse                                 542.3k ±  2%       581.1k ± 1%   +7.15% (p=0.002 n=6)
geomean                                     19.73k             19.81k        +0.41%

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
ArrayDecode_Int32_1B/n=1000                836.0 ±  0%       836.5 ±  0%       ~ (p=0.288 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                859.5 ±  0%       860.0 ±  0%       ~ (p=0.316 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              877.0 ±  0%       878.0 ±  0%       ~ (p=0.141 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.0 ±  1%       865.0 ±  0%       ~ (p=0.535 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                918.5 ±  0%       918.5 ±  0%       ~ (p=0.654 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.009Ki ±  3%     1.011Ki ±  3%       ~ (p=0.470 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  0%       834.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 865.0 ±  0%       865.5 ±  1%       ~ (p=0.682 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.584Ki ±  0%     9.594Ki ±  1%       ~ (p=0.123 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.361Ki ±  0%     4.360Ki ±  0%       ~ (p=0.924 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.895Ki ±  0%     4.895Ki ±  0%       ~ (p=0.771 n=6)
MapTextUnmarshalerDecode/1000            96.79Ki ±  0%     96.79Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.69Ki ±  1%     15.58Ki ±  1%       ~ (p=0.242 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.512Ki ±  0%     2.511Ki ±  0%       ~ (p=0.242 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  0%       51.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.013Ki ±  0%     2.012Ki ±  0%       ~ (p=0.600 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.740Ki ±  0%     2.739Ki ±  0%       ~ (p=0.740 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.610 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.63Ki ±  0%       ~ (p=0.424 n=6)
MapGenericDecode/n=10                    7.769Ki ±  0%     7.766Ki ±  0%       ~ (p=0.050 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.879 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.424 n=6)
DecodeSlabSize/128                       3.185Ki ±  0%     3.183Ki ±  0%       ~ (p=0.130 n=6)
DecodeSlabSize/512                       2.683Ki ±  0%     2.682Ki ±  0%       ~ (p=0.582 n=6)
DecodeSlabSize/1024                      2.617Ki ±  0%     2.616Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                      2.619Ki ±  0%     2.618Ki ±  0%       ~ (p=0.736 n=6)
EncodeWriteBufSize/128                     68.00 ±  9%       68.00 ±  6%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     55.00 ±  4%       54.00 ±  4%       ~ (p=0.262 n=6)
EncodeWriteBufSize/1024                    52.50 ±  5%       52.00 ±  4%       ~ (p=0.238 n=6)
EncodeWriteBufSize/4096                    13.00 ±  0%       14.00 ±  7%       ~ (p=0.061 n=6)
DecodeReadBufSize/128                    4.133Ki ±  0%     4.134Ki ±  0%       ~ (p=0.374 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=0.675 n=6)
DecodeReadBufSize/1024                   4.371Ki ±  0%     4.370Ki ±  0%       ~ (p=0.364 n=6)
DecodeReadBufSize/4096                   7.339Ki ±  0%     7.340Ki ±  0%       ~ (p=0.013 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.000 ± 50%       ~ (p=0.567 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.457 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.688 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.366 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.032 n=6)
UnionConverterEncoderBuild/2             8.039Ki ±  1%     8.047Ki ±  0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32            8.172Ki ±  0%     8.161Ki ±  1%       ~ (p=0.667 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     899.5 ±  0%       899.0 ±  0%       ~ (p=0.448 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=0.989 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.485 n=6)
geomean                                                ²                  -0.30%               ²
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
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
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
LargeBlockDecode/record_array             53.00 ± 2%      52.00 ± 4%       ~ (p=0.366 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.032 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 2%       1.507M ± 1%       ~ (p=0.699 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 1%       103.8k ± 2%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       67.33k ± 1%       67.45k ± 1%       ~ (p=0.937 n=6)
geomean                               219.3k            219.3k       -0.02%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 43%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    31.20Ki ± 5%   31.34Ki ±  3%       ~ (p=0.331 n=6)
ZstdEncodeDecodeHighEntropyLong   35.25Ki ± 6%   35.33Ki ±  1%       ~ (p=0.554 n=6)
geomean                           51.31Ki        51.43Ki        +0.23%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     4.000 ± 0%   4.000 ± 25%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.884        2.884        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.589 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.292 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.699 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.699 n=6)
geomean                70.45k            70.45k       +0.00%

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
