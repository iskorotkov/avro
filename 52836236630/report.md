## Benchmark report

**Changes over 4%: 5 worse, 0 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +15.04% |
| `SkipUnionRecordDecode` | instructions/op | +6.40% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.87% |
| `RecursiveReadNext` | instructions/op | +8.72% |
| `SchemaParse` | instructions/op | +7.60% |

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
ArrayEncode_Int32_1B/n=10                   1.666k ±  1%       1.659k ± 1%        ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=100                  3.273k ±  0%       3.271k ± 0%        ~ (p=0.729 n=6)
ArrayEncode_Int32_1B/n=1000                 21.86k ±  0%       21.89k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                   1.739k ±  1%       1.739k ± 1%        ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=100                  3.924k ±  0%       3.924k ± 0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000                 28.31k ±  0%       28.34k ± 0%        ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10                 2.057k ±  1%       2.054k ± 1%        ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100                7.037k ±  0%       7.040k ± 0%        ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000               59.39k ±  0%       59.41k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10                   1.689k ±  1%       1.674k ± 2%        ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=100                  3.262k ±  0%       3.263k ± 0%        ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%       21.88k ± 0%        ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10                   1.725k ±  1%       1.727k ± 1%        ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                  3.928k ±  0%       3.924k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=1000                 28.32k ±  0%       28.32k ± 0%        ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10                 2.493k ±  0%       2.489k ± 0%        ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=100                11.23k ±  0%       11.24k ± 0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=1000               101.0k ±  0%       101.0k ± 0%        ~ (p=0.132 n=6)
ArrayDecode_Int32_1B/n=10                   3.057k ±  2%       3.045k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                  5.534k ±  1%       5.525k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                 35.16k ±  0%       35.14k ± 0%        ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10                   3.170k ±  1%       3.156k ± 1%        ~ (p=0.102 n=6)
ArrayDecode_Int32_2B/n=100                  8.530k ±  0%       8.541k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                 70.79k ±  0%       70.96k ± 0%        ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=10                 3.458k ±  1%       3.460k ± 0%        ~ (p=0.848 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  0%       12.12k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  0%       111.3k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=10                   2.930k ±  0%       2.925k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=100                  5.528k ±  1%       5.537k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000                 34.45k ±  1%       34.51k ± 0%        ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10                   3.317k ±  1%       3.316k ± 2%        ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                  8.723k ±  0%       8.715k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000                 73.13k ±  0%       73.16k ± 0%        ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10                 4.306k ±  1%       4.297k ± 1%        ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%       20.64k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=1000               196.2k ±  0%       196.2k ± 0%        ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                    2.653k ±  1%       2.633k ± 0%        ~ (p=0.065 n=6)
ArrayDecode_Float32/n=100                   4.464k ±  1%       4.466k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Float32/n=1000                  26.28k ±  1%       26.37k ± 0%        ~ (p=0.485 n=6)
ArrayDecode_Float64/n=10                    2.716k ±  1%       2.705k ± 2%        ~ (p=0.665 n=6)
ArrayDecode_Float64/n=100                   4.819k ±  0%       4.824k ± 1%        ~ (p=1.000 n=6)
ArrayDecode_Float64/n=1000                  28.96k ±  1%       28.94k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                       2.914k ±  2%       2.904k ± 1%        ~ (p=0.394 n=6)
ArrayDecode_Bool/n=100                      6.819k ±  1%       6.829k ± 0%        ~ (p=0.372 n=6)
ArrayDecode_Bool/n=1000                     48.67k ±  0%       48.75k ± 1%        ~ (p=0.699 n=6)
ArrayDecode_String/n=10                     4.644k ±  1%       4.634k ± 1%        ~ (p=0.818 n=6)
ArrayDecode_String/n=100                    20.20k ±  0%       20.15k ± 0%        ~ (p=0.394 n=6)
ArrayDecode_String/n=1000                   182.7k ±  1%       182.9k ± 0%        ~ (p=0.699 n=6)
UnionMapEncode/long                         2.916k ±  5%       2.877k ± 6%        ~ (p=0.589 n=6)
UnionMapEncode/string                       2.599k ±  2%       2.674k ± 5%        ~ (p=0.394 n=6)
TypeConvertersDecode/hit                     569.5 ±  1%        571.0 ± 0%        ~ (p=0.193 n=6)
TypeConvertersDecode/miss                    428.6 ± 15%        428.6 ± 0%        ~ (p=0.632 n=6)
GenericDecodeWithConverter                  5.056k ±  1%       5.053k ± 0%        ~ (p=0.937 n=6)
NullableUnionConverterDecode/ptr            2.771k ±  1%       2.766k ± 0%        ~ (p=0.126 n=6)
NullableUnionConverterDecode/slice          2.733k ±  1%       2.699k ± 1%        ~ (p=0.097 n=6)
EmbeddedValDecode                           1.334k ±  2%       1.345k ± 1%        ~ (p=0.485 n=6)
EmbeddedPtrDecode                           1.343k ±  2%       1.345k ± 2%        ~ (p=0.485 n=6)
EmbeddedValEncode                           1.240k ±  6%       1.242k ± 3%        ~ (p=0.699 n=6)
EmbeddedPtrEncode                           1.242k ±  1%       1.231k ± 2%        ~ (p=0.974 n=6)
EnumArrayTextMarshalerEncode/10             5.066k ±  1%       5.003k ± 2%        ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/100            36.82k ±  0%       36.85k ± 0%        ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/1000           358.1k ±  0%       357.9k ± 0%        ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0                1.197k ±  6%       1.218k ± 5%        ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2                1.245k ±  8%       1.245k ± 5%        ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=0              1.143k ±  6%       1.146k ± 1%        ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99             5.377k ±  0%       5.395k ± 1%        ~ (p=0.065 n=6)
MapTextUnmarshalerDecode/10                 19.73k ±  3%       19.65k ± 1%        ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/100                173.3k ±  5%       169.5k ± 3%        ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/1000               2.133M ±  2%       2.097M ± 4%        ~ (p=0.310 n=6)
MapTextMarshalerEncode/10                   9.299k ±  1%       9.287k ± 0%        ~ (p=0.818 n=6)
MapTextMarshalerEncode/100                  69.08k ±  0%       69.12k ± 0%        ~ (p=0.699 n=6)
MapTextMarshalerEncode/1000                 754.4k ±  0%       754.2k ± 0%        ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         11.88k ±  1%       11.90k ± 1%        ~ (p=0.394 n=6)
MapTimeKeyEncode/100                        94.68k ±  0%       94.69k ± 0%        ~ (p=0.818 n=6)
MapTimeKeyEncode/1000                       943.5k ±  0%       943.8k ± 0%        ~ (p=0.699 n=6)
SuperheroDecode                             3.910k ±  1%       3.917k ± 1%        ~ (p=0.485 n=6)
SuperheroEncode                             3.248k ±  2%       3.256k ± 1%        ~ (p=0.394 n=6)
PartialSuperheroDecode                      1.699k ±  1%       1.689k ± 1%        ~ (p=0.699 n=6)
SuperheroGenericDecode                      40.76k ±  2%       40.84k ± 1%        ~ (p=0.485 n=6)
SuperheroReadNext                           15.55k ±  1%       17.89k ± 2%  +15.04% (p=0.002 n=6)
SuperheroGenericEncode                      30.43k ±  1%       30.55k ± 2%        ~ (p=0.589 n=6)
SuperheroWriteFlush                         2.842k ±  2%       2.846k ± 1%        ~ (p=0.619 n=6)
MapDecode/n=10                              41.57k ±  1%       41.34k ± 0%        ~ (p=0.132 n=6)
MapDecode/n=50                              182.1k ±  1%       181.6k ± 1%        ~ (p=1.000 n=6)
MapDecode/n=200                             811.1k ±  1%       809.6k ± 0%        ~ (p=0.485 n=6)
MapGenericDecode/n=10                       124.6k ±  1%       124.6k ± 1%        ~ (p=0.937 n=6)
MapGenericDecode/n=50                       570.5k ±  1%       572.1k ± 2%        ~ (p=0.394 n=6)
MapGenericDecode/n=200                      2.340M ±  2%       2.359M ± 2%        ~ (p=0.394 n=6)
DecodeSlabSize/128                          69.56k ±  1%       69.51k ± 0%        ~ (p=0.485 n=6)
DecodeSlabSize/512                          65.32k ±  1%       65.48k ± 0%        ~ (p=0.485 n=6)
DecodeSlabSize/1024                         64.88k ±  0%       64.75k ± 1%        ~ (p=0.485 n=6)
DecodeSlabSize/4096                         64.38k ±  0%       64.34k ± 0%        ~ (p=0.589 n=6)
EncodeWriteBufSize/128                      49.57k ±  0%       49.55k ± 0%        ~ (p=0.065 n=6)
EncodeWriteBufSize/512                      49.33k ±  0%       49.33k ± 0%        ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                     49.32k ±  0%       49.32k ± 0%        ~ (p=0.394 n=6)
EncodeWriteBufSize/4096                     49.30k ±  0%       49.30k ± 0%        ~ (p=1.000 n=6)
DecodeReadBufSize/128                       77.33k ±  1%       77.20k ± 0%        ~ (p=0.699 n=6)
DecodeReadBufSize/512                       69.42k ±  0%       69.36k ± 0%        ~ (p=0.818 n=6)
DecodeReadBufSize/1024                      67.85k ±  0%       68.06k ± 0%   +0.31% (p=0.009 n=6)
DecodeReadBufSize/4096                      67.72k ±  1%       67.57k ± 0%        ~ (p=0.065 n=6)
NullableUnionPtrDecode                       990.2 ±  2%        990.7 ± 2%        ~ (p=0.424 n=6)
NullableUnionSliceDecode                    1.106k ±  0%       1.119k ± 2%        ~ (p=0.139 n=6)
SkipUnionRecordDecode                       1.636k ±  0%       1.741k ± 3%   +6.40% (p=0.002 n=6)
SkipRecursiveUnionDecode                    5.190k ±  1%       5.910k ± 0%  +13.87% (p=0.002 n=6)
RecursiveRecordDecode                       75.81k ±  2%       75.54k ± 1%        ~ (p=0.180 n=6)
RecursiveArrayDecode                        243.2k ±  1%       243.2k ± 1%        ~ (p=1.000 n=6)
ResolvedRecordDecode                        1.881k ±  1%       1.869k ± 1%        ~ (p=0.167 n=6)
RecursiveReadNext                           2.465M ±  3%       2.680M ± 3%   +8.72% (p=0.002 n=6)
LargeBlockDecode/long_array                 2.597M ±  1%       2.593M ± 1%        ~ (p=0.818 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       28.23M ± 0%        ~ (p=0.485 n=6)
LargeBlockDecode/generic_array              83.39M ±  0%       83.43M ± 0%        ~ (p=0.180 n=6)
LargeBlockDecode/map                        85.64M ±  0%       85.60M ± 0%        ~ (p=0.240 n=6)
UnionConverterEncoderBuild/2                85.87k ±  1%       85.62k ± 2%        ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32               84.37k ±  3%       84.29k ± 2%        ~ (p=0.818 n=6)
UnionGenericDecode                          16.56k ±  1%       16.51k ± 2%        ~ (p=0.818 n=6)
UnionGenericEncode                          10.12k ±  2%       10.13k ± 3%        ~ (p=0.394 n=6)
UnionMapStructDecode                        13.30k ±  1%       13.40k ± 1%        ~ (p=0.132 n=6)
UnionResolvedStructDecode/registered        3.836k ±  1%       3.838k ± 1%        ~ (p=0.818 n=6)
UnionResolvedStructDecode/unregistered      12.48k ±  1%       12.54k ± 1%        ~ (p=0.240 n=6)
CodecBuildDisableCaching                    50.10k ±  3%       49.92k ± 1%        ~ (p=0.394 n=6)
SchemaParse                                 537.4k ±  1%       578.2k ± 1%   +7.60% (p=0.002 n=6)
geomean                                     19.67k             19.74k        +0.37%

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
ArrayDecode_Int32_1B/n=1000                829.0 ±  0%       829.0 ±  0%       ~ (p=0.727 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                845.0 ±  0%       846.5 ±  1%       ~ (p=0.106 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              859.0 ±  0%       858.5 ±  0%       ~ (p=0.556 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                849.5 ±  0%       849.5 ±  0%       ~ (p=0.814 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                888.5 ±  0%       888.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              975.5 ±  2%       977.5 ±  4%       ~ (p=0.732 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 828.0 ±  0%       827.5 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 851.0 ±  0%       850.0 ±  0%       ~ (p=0.623 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    817.0 ±  0%       816.5 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.395Ki ±  0%     9.395Ki ±  0%       ~ (p=0.803 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.336Ki ±  0%     4.336Ki ±  0%       ~ (p=0.987 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            18.00 ±  6%       19.00 ±  5%       ~ (p=0.567 n=6)
MapTextUnmarshalerDecode/10                645.0 ±  0%       644.5 ±  0%       ~ (p=0.121 n=6)
MapTextUnmarshalerDecode/100             4.879Ki ±  0%     4.882Ki ±  0%       ~ (p=0.413 n=6)
MapTextUnmarshalerDecode/1000            96.83Ki ±  0%     96.82Ki ±  0%       ~ (p=0.396 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.19Ki ±  0%     15.19Ki ±  0%       ~ (p=0.636 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.497Ki ±  0%     2.496Ki ±  0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                    29.61Ki ±  0%     29.61Ki ±  5%       ~ (p=0.727 n=6)
SuperheroDecode                            49.50 ±  1%       50.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 10%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.006Ki ±  0%     2.007Ki ±  0%       ~ (p=0.920 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.455 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.731Ki ±  0%     2.733Ki ±  0%       ~ (p=0.210 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.485 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=0.864 n=6)
MapGenericDecode/n=10                    7.757Ki ±  0%     7.761Ki ±  0%       ~ (p=0.065 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.12Ki ±  0%       ~ (p=0.100 n=6)
MapGenericDecode/n=200                   149.4Ki ±  0%     149.4Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.167Ki ±  0%     3.167Ki ±  0%       ~ (p=0.794 n=6)
DecodeSlabSize/512                       2.668Ki ±  0%     2.669Ki ±  0%       ~ (p=0.387 n=6)
DecodeSlabSize/1024                      2.601Ki ±  1%     2.601Ki ±  0%       ~ (p=0.494 n=6)
DecodeSlabSize/4096                      2.604Ki ±  0%     2.597Ki ±  0%       ~ (p=0.305 n=6)
EncodeWriteBufSize/128                     47.50 ±  7%       47.00 ±  2%       ~ (p=0.455 n=6)
EncodeWriteBufSize/512                     37.50 ±  4%       37.00 ±  3%       ~ (p=0.697 n=6)
EncodeWriteBufSize/1024                    35.50 ±  1%       35.50 ±  4%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    9.000 ±  0%       9.000 ± 11%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.114Ki ±  0%     4.115Ki ±  0%       ~ (p=0.165 n=6)
DecodeReadBufSize/512                    3.950Ki ±  0%     3.950Ki ±  0%       ~ (p=0.870 n=6)
DecodeReadBufSize/1024                   4.354Ki ±  0%     4.355Ki ±  0%       ~ (p=0.318 n=6)
DecodeReadBufSize/4096                   7.325Ki ±  0%     7.324Ki ±  0%       ~ (p=0.545 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.41Ki ±  0%     11.41Ki ±  0%       ~ (p=0.859 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.297 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.242 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.424 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.706 n=6)
UnionConverterEncoderBuild/2             8.062Ki ±  0%     8.057Ki ±  0%       ~ (p=0.621 n=6)
UnionConverterEncoderBuild/32            8.149Ki ±  0%     8.170Ki ±  0%       ~ (p=0.093 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.252Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       914.5 ±  0%       915.0 ±  0%       ~ (p=0.448 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     897.5 ±  0%       898.0 ±  0%       ~ (p=0.545 n=6)
CodecBuildDisableCaching                 3.775Ki ±  0%     3.775Ki ±  0%       ~ (p=0.636 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.606 n=6)
geomean                                                ²                  +0.03%               ²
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
LargeBlockDecode/record_array             52.00 ± 6%      53.50 ± 3%       ~ (p=0.242 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.424 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.706 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.5 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.512M ± 0%       1.508M ± 1%       ~ (p=0.065 n=6)
ZstdEncodeDecodeLowEntropyLong        103.4k ± 1%       103.3k ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeHighEntropyLong       66.92k ± 1%       66.81k ± 3%       ~ (p=0.240 n=6)
geomean                               218.7k            218.3k       -0.18%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     88.77Ki ± 10%   93.19Ki ± 19%       ~ (p=0.545 n=6)
ZstdEncodeDecodeLowEntropyLong    26.92Ki ±  3%   27.43Ki ±  6%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong   33.94Ki ±  1%   33.84Ki ±  1%       ~ (p=0.818 n=6)
geomean                           43.29Ki         44.23Ki        +2.17%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     3.000 ± 33%   3.500 ± 14%       ~ (p=0.545 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.621         2.759        +5.27%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       852.9k ± 0%       ~ (p=0.180 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.855 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=1.000 n=6)
Sum/LittleEndian       53.35k ± 0%       53.33k ± 0%       ~ (p=0.784 n=6)
geomean                70.44k            70.44k       -0.01%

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
