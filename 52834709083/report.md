## Benchmark report

**Changes over 3%: 17 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `EmbeddedValDecode` | instructions/op | +3.75% |
| `SuperheroDecode` | instructions/op | +4.30% |
| `SuperheroEncode` | instructions/op | +5.49% |
| `SuperheroWriteFlush` | instructions/op | +5.98% |
| `DecodeSlabSize/128` | instructions/op | +5.74% |
| `DecodeSlabSize/512` | instructions/op | +6.35% |
| `DecodeSlabSize/1024` | instructions/op | +6.08% |
| `DecodeSlabSize/4096` | instructions/op | +6.00% |
| `EncodeWriteBufSize/128` | instructions/op | +9.19% |
| `EncodeWriteBufSize/512` | instructions/op | +9.19% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.18% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.24% |
| `DecodeReadBufSize/128` | instructions/op | +5.25% |
| `DecodeReadBufSize/512` | instructions/op | +6.12% |
| `DecodeReadBufSize/1024` | instructions/op | +5.95% |
| `DecodeReadBufSize/4096` | instructions/op | +6.06% |
| `LargeBlockDecode/record_array` | instructions/op | +5.71% |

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
ArrayEncode_Int32_1B/n=10                   1.665k ±  2%       1.662k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=100                  3.273k ±  1%       3.270k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=1000                 21.93k ±  0%       21.90k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                   1.728k ±  1%       1.752k ± 1%       ~ (p=0.039 n=6)
ArrayEncode_Int32_2B/n=100                  3.924k ±  0%       3.924k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%       28.36k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.054k ±  1%       2.050k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100                7.036k ±  0%       7.035k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000               59.40k ±  0%       59.44k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=10                   1.696k ±  2%       1.677k ± 2%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=100                  3.263k ±  0%       3.261k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                 21.91k ±  0%       21.87k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=10                   1.731k ±  1%       1.728k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=100                  3.924k ±  0%       3.928k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=1000                 28.37k ±  0%       28.35k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10                 2.501k ±  1%       2.494k ± 0%       ~ (p=0.223 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%       11.25k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%       101.2k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                   3.092k ±  2%       3.094k ± 4%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                  5.519k ±  0%       5.539k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=1000                 35.18k ±  0%       35.20k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10                   3.176k ±  1%       3.184k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Int32_2B/n=100                  8.553k ±  0%       8.554k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                 71.06k ±  1%       71.04k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=10                 3.456k ±  1%       3.459k ± 1%       ~ (p=0.734 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  1%       12.10k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  1%       111.3k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=10                   2.922k ±  1%       2.917k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=100                  5.550k ±  0%       5.529k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Int64_1B/n=1000                 34.63k ±  0%       34.61k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=10                   3.348k ±  1%       3.338k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_2B/n=100                  8.728k ±  0%       8.712k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=1000                 73.39k ±  1%       73.39k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10                 4.305k ±  1%       4.291k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Int64_Wide/n=100                20.58k ±  0%       20.63k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%       196.5k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=10                    2.643k ±  0%       2.649k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=100                   4.481k ±  1%       4.475k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=1000                  26.33k ±  1%       26.42k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=10                    2.752k ±  1%       2.761k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100                   4.812k ±  1%       4.799k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=1000                  28.91k ±  1%       29.00k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                       2.909k ±  2%       2.932k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                      6.828k ±  1%       6.818k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                     48.88k ±  1%       48.91k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=10                     4.677k ±  2%       4.637k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_String/n=100                    20.17k ±  1%       20.11k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_String/n=1000                   183.4k ±  0%       182.9k ± 1%       ~ (p=0.485 n=6)
UnionMapEncode/long                         3.059k ±  5%       3.001k ± 5%       ~ (p=0.589 n=6)
UnionMapEncode/string                       2.643k ±  5%       2.626k ± 7%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                     577.5 ±  4%        573.8 ± 3%       ~ (p=0.041 n=6)
TypeConvertersDecode/miss                    429.0 ±  0%        428.9 ± 0%       ~ (p=0.498 n=6)
GenericDecodeWithConverter                  5.098k ±  2%       5.115k ± 2%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/ptr            2.776k ±  3%       2.780k ± 3%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/slice          2.717k ±  1%       2.713k ± 1%       ~ (p=0.818 n=6)
EmbeddedValDecode                           1.338k ±  2%       1.389k ± 2%  +3.75% (p=0.002 n=6)
EmbeddedPtrDecode                           1.350k ±  3%       1.381k ± 1%       ~ (p=0.041 n=6)
EmbeddedValEncode                           1.244k ±  9%       1.287k ± 2%       ~ (p=0.065 n=6)
EmbeddedPtrEncode                           1.258k ±  2%       1.267k ± 2%       ~ (p=0.026 n=6)
EnumArrayTextMarshalerEncode/10             5.068k ±  1%       5.095k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100            36.95k ±  0%       36.85k ± 0%       ~ (p=0.026 n=6)
EnumArrayTextMarshalerEncode/1000           358.4k ±  0%       358.2k ± 0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0                1.196k ±  6%       1.190k ± 4%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2                1.234k ± 10%       1.239k ± 5%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0              1.154k ±  6%       1.161k ± 6%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99             5.422k ±  1%       5.420k ± 1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10                 19.78k ±  3%       19.66k ± 2%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/100                173.6k ±  4%       173.7k ± 3%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000               2.131M ±  3%       2.156M ± 4%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                   9.355k ±  1%       9.324k ± 1%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/100                  69.26k ±  1%       69.09k ± 1%       ~ (p=0.180 n=6)
MapTextMarshalerEncode/1000                 757.1k ±  0%       756.2k ± 0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/10                         12.02k ±  1%       12.10k ± 2%       ~ (p=0.015 n=6)
MapTimeKeyEncode/100                        94.80k ±  0%       94.84k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                       946.6k ±  1%       945.4k ± 0%       ~ (p=0.699 n=6)
SuperheroDecode                             3.941k ±  1%       4.110k ± 1%  +4.30% (p=0.002 n=6)
SuperheroEncode                             3.264k ±  1%       3.443k ± 1%  +5.49% (p=0.002 n=6)
PartialSuperheroDecode                      1.716k ±  2%       1.754k ± 1%  +2.21% (p=0.002 n=6)
SuperheroGenericDecode                      41.35k ±  1%       40.98k ± 4%       ~ (p=0.180 n=6)
SuperheroReadNext                           15.61k ±  2%       15.67k ± 5%       ~ (p=0.818 n=6)
SuperheroGenericEncode                      30.52k ±  3%       30.91k ± 2%       ~ (p=0.180 n=6)
SuperheroWriteFlush                         2.854k ±  1%       3.025k ± 1%  +5.98% (p=0.002 n=6)
MapDecode/n=10                              42.03k ±  1%       42.17k ± 0%       ~ (p=0.065 n=6)
MapDecode/n=50                              182.3k ±  1%       183.0k ± 1%       ~ (p=0.093 n=6)
MapDecode/n=200                             814.4k ±  1%       817.7k ± 1%       ~ (p=0.065 n=6)
MapGenericDecode/n=10                       126.2k ±  2%       126.3k ± 3%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                       572.8k ±  2%       574.1k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=200                      2.360M ±  1%       2.360M ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/128                          70.07k ±  0%       74.09k ± 1%  +5.74% (p=0.002 n=6)
DecodeSlabSize/512                          65.74k ±  1%       69.91k ± 1%  +6.35% (p=0.002 n=6)
DecodeSlabSize/1024                         65.13k ±  0%       69.09k ± 0%  +6.08% (p=0.002 n=6)
DecodeSlabSize/4096                         64.88k ±  1%       68.77k ± 1%  +6.00% (p=0.002 n=6)
EncodeWriteBufSize/128                      49.87k ±  0%       54.45k ± 0%  +9.19% (p=0.002 n=6)
EncodeWriteBufSize/512                      49.49k ±  0%       54.04k ± 0%  +9.19% (p=0.002 n=6)
EncodeWriteBufSize/1024                     49.48k ±  0%       54.03k ± 0%  +9.18% (p=0.002 n=6)
EncodeWriteBufSize/4096                     49.43k ±  0%       54.00k ± 0%  +9.24% (p=0.002 n=6)
DecodeReadBufSize/128                       77.55k ±  0%       81.62k ± 0%  +5.25% (p=0.002 n=6)
DecodeReadBufSize/512                       69.56k ±  0%       73.82k ± 1%  +6.12% (p=0.002 n=6)
DecodeReadBufSize/1024                      68.36k ±  0%       72.42k ± 0%  +5.95% (p=0.002 n=6)
DecodeReadBufSize/4096                      68.03k ±  1%       72.16k ± 0%  +6.06% (p=0.002 n=6)
NullableUnionPtrDecode                       979.1 ±  1%        979.5 ± 1%       ~ (p=0.898 n=6)
NullableUnionSliceDecode                    1.117k ±  4%       1.133k ± 2%       ~ (p=0.132 n=6)
SkipUnionRecordDecode                       1.626k ±  1%       1.645k ± 1%       ~ (p=0.180 n=6)
SkipRecursiveUnionDecode                    5.213k ±  1%       5.221k ± 1%       ~ (p=0.394 n=6)
RecursiveRecordDecode                       74.99k ±  4%       76.87k ± 1%       ~ (p=0.041 n=6)
RecursiveArrayDecode                        244.1k ±  1%       250.6k ± 1%  +2.63% (p=0.002 n=6)
ResolvedRecordDecode                        1.883k ±  1%       1.915k ± 1%  +1.73% (p=0.002 n=6)
RecursiveReadNext                           2.462M ±  7%       2.515M ± 4%       ~ (p=0.485 n=6)
LargeBlockDecode/long_array                 2.593M ±  0%       2.601M ± 1%       ~ (p=0.310 n=6)
LargeBlockDecode/record_array               28.22M ±  0%       29.83M ± 0%  +5.71% (p=0.002 n=6)
LargeBlockDecode/generic_array              83.35M ±  0%       83.35M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/map                        85.67M ±  0%       85.71M ± 0%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/2                86.03k ±  1%       84.91k ± 2%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32               86.43k ±  3%       87.20k ± 1%       ~ (p=0.699 n=6)
UnionGenericDecode                          16.81k ±  2%       16.66k ± 3%       ~ (p=0.310 n=6)
UnionGenericEncode                          10.26k ±  1%       10.25k ± 1%       ~ (p=1.000 n=6)
UnionMapStructDecode                        13.49k ±  2%       13.54k ± 1%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered        3.876k ±  1%       3.924k ± 1%  +1.24% (p=0.002 n=6)
UnionResolvedStructDecode/unregistered      12.68k ±  2%       12.64k ± 1%       ~ (p=0.699 n=6)
CodecBuildDisableCaching                    50.94k ±  3%       50.43k ± 2%       ~ (p=0.240 n=6)
SchemaParse                                 542.8k ±  2%       538.0k ± 1%       ~ (p=0.310 n=6)
geomean                                     19.75k             19.95k       +1.03%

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
ArrayDecode_Int32_1B/n=1000                839.5 ±  0%       839.5 ±  0%       ~ (p=0.708 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                865.0 ±  0%       864.0 ±  1%       ~ (p=0.351 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              884.0 ±  0%       883.0 ±  0%       ~ (p=0.145 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                870.0 ±  1%       870.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                927.0 ±  0%       926.0 ±  0%       ~ (p=0.909 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.030Ki ±  0%     1.031Ki ±  0%       ~ (p=0.288 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 837.0 ±  0%       837.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 870.5 ±  0%       870.0 ±  0%       ~ (p=0.632 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    821.0 ±  0%       821.0 ±  0%       ~ (p=0.545 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.676Ki ±  0%     9.659Ki ±  0%       ~ (p=0.080 n=6)
UnionMapEncode/long                        2.000 ± 50%       2.000 ±  0%       ~ (p=0.455 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000        4.370Ki ±  0%     4.368Ki ±  0%       ~ (p=0.364 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       647.0 ±  0%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/100             4.876Ki ±  0%     4.877Ki ±  0%       ~ (p=0.721 n=6)
MapTextUnmarshalerDecode/1000            96.89Ki ±  0%     96.89Ki ±  0%       ~ (p=0.961 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.76Ki ±  1%     15.69Ki ±  1%       ~ (p=0.545 n=6)
MapTimeKeyEncode/10                        441.5 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.515Ki ±  0%     2.514Ki ±  0%       ~ (p=0.567 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±  2%     32.76Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            52.00 ±  2%       51.50 ±  1%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.013Ki ±  0%     2.014Ki ±  0%       ~ (p=0.965 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.741Ki ±  0%     2.744Ki ±  0%       ~ (p=0.080 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.23Ki ±  0%       ~ (p=0.041 n=6)
MapDecode/n=200                          54.62Ki ±  0%     54.66Ki ±  0%       ~ (p=0.182 n=6)
MapGenericDecode/n=10                    7.777Ki ±  0%     7.775Ki ±  0%       ~ (p=0.249 n=6)
MapGenericDecode/n=50                    34.14Ki ±  0%     34.14Ki ±  0%       ~ (p=0.870 n=6)
MapGenericDecode/n=200                   149.4Ki ±  0%     149.5Ki ±  0%       ~ (p=0.121 n=6)
DecodeSlabSize/128                       3.189Ki ±  0%     3.188Ki ±  0%       ~ (p=0.621 n=6)
DecodeSlabSize/512                       2.688Ki ±  0%     2.688Ki ±  0%       ~ (p=0.792 n=6)
DecodeSlabSize/1024                      2.621Ki ±  0%     2.622Ki ±  0%       ~ (p=0.820 n=6)
DecodeSlabSize/4096                      2.625Ki ±  0%     2.625Ki ±  0%       ~ (p=0.500 n=6)
EncodeWriteBufSize/128                     75.50 ±  3%       73.50 ±  5%       ~ (p=0.407 n=6)
EncodeWriteBufSize/512                     59.00 ±  3%       59.00 ± 10%       ~ (p=0.900 n=6)
EncodeWriteBufSize/1024                    56.00 ±  5%       56.00 ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    14.50 ±  3%       15.00 ±  7%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.140Ki ±  0%     4.139Ki ±  0%       ~ (p=0.236 n=6)
DecodeReadBufSize/512                    3.971Ki ±  0%     3.971Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.375Ki ±  0%     4.375Ki ±  0%       ~ (p=0.346 n=6)
DecodeReadBufSize/4096                   7.344Ki ±  0%     7.345Ki ±  0%       ~ (p=0.634 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 50%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.859 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.870 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2             8.068Ki ±  1%     8.055Ki ±  0%       ~ (p=0.082 n=6)
UnionConverterEncoderBuild/32            8.183Ki ±  0%     8.181Ki ±  0%       ~ (p=0.851 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  4%       26.00 ±  4%       ~ (p=0.567 n=6)
UnionMapStructDecode                       916.5 ±  0%       916.5 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.781Ki ±  0%     3.781Ki ±  0%       ~ (p=0.758 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.216 n=6)
geomean                                                ²                  +0.21%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt    │               head.txt               │
                                       │   allocs/op    │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±  0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±  0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±  0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±  0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±  0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±  0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±  0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ±  0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±  0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ±  1%      177.0 ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ±  0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ±  8%      12.00 ±  8%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 12%      8.000 ± 12%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                    7.000 ± 14%      7.500 ±  7%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ±  2%      52.50 ±  5%       ~ (p=0.870 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ±  0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2              202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ±  0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                 +0.06%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.515M ± 1%       1.509M ± 1%       ~ (p=0.589 n=6)
ZstdEncodeDecodeLowEntropyLong        104.1k ± 1%       104.0k ± 2%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       67.23k ± 1%       67.51k ± 2%       ~ (p=0.589 n=6)
geomean                               219.7k            219.6k       -0.01%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     141.8Ki ± 19%   141.8Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    33.16Ki ±  8%   34.17Ki ± 6%       ~ (p=0.165 n=6)
ZstdEncodeDecodeHighEntropyLong   35.45Ki ±  0%   35.50Ki ± 1%       ~ (p=0.448 n=6)
geomean                           55.03Ki         55.60Ki       +1.05%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
DeflateEncode                     5.000 ± 0%   5.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           3.107        3.107       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.1k ± 0%       853.0k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.34k ± 0%       53.36k ± 0%  +0.04% (p=0.004 n=6)
Crc64/1KB              13.38k ± 0%       13.39k ± 0%       ~ (p=0.331 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.818 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.818 n=6)
geomean                70.44k            70.45k       +0.02%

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
