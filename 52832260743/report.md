## Benchmark report

**Changes over 3%: 18 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `EmbeddedValDecode` | instructions/op | +3.81% |
| `EmbeddedValEncode` | instructions/op | +3.90% |
| `SuperheroDecode` | instructions/op | +4.15% |
| `SuperheroEncode` | instructions/op | +6.69% |
| `SuperheroWriteFlush` | instructions/op | +7.33% |
| `DecodeSlabSize/128` | instructions/op | +5.32% |
| `DecodeSlabSize/512` | instructions/op | +5.99% |
| `DecodeSlabSize/1024` | instructions/op | +6.13% |
| `DecodeSlabSize/4096` | instructions/op | +6.54% |
| `EncodeWriteBufSize/128` | instructions/op | +9.19% |
| `EncodeWriteBufSize/512` | instructions/op | +9.20% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.32% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.14% |
| `DecodeReadBufSize/128` | instructions/op | +5.34% |
| `DecodeReadBufSize/512` | instructions/op | +5.77% |
| `DecodeReadBufSize/1024` | instructions/op | +5.83% |
| `DecodeReadBufSize/4096` | instructions/op | +6.03% |
| `LargeBlockDecode/record_array` | instructions/op | +5.68% |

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
ArrayEncode_Int32_1B/n=10                   1.667k ±  1%       1.667k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=100                  3.274k ±  0%       3.271k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                 21.87k ±  0%       21.90k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=10                   1.724k ±  1%       1.733k ± 1%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=100                  3.919k ±  0%       3.926k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%       28.37k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.064k ±  0%       2.055k ± 1%       ~ (p=0.058 n=6)
ArrayEncode_Int32_Wide/n=100                7.039k ±  0%       7.033k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=1000               59.44k ±  0%       59.50k ± 0%       ~ (p=0.026 n=6)
ArrayEncode_Int64_1B/n=10                   1.698k ±  3%       1.690k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                  3.268k ±  0%       3.262k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                 21.87k ±  0%       21.88k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=10                   1.727k ±  0%       1.732k ± 1%       ~ (p=0.071 n=6)
ArrayEncode_Int64_2B/n=100                  3.918k ±  0%       3.920k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.40k ±  0%       28.37k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10                 2.501k ±  0%       2.495k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%       11.25k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%       101.1k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10                   3.092k ±  2%       3.101k ± 3%       ~ (p=0.784 n=6)
ArrayDecode_Int32_1B/n=100                  5.524k ±  0%       5.521k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=1000                 35.14k ±  0%       35.13k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                   3.165k ±  1%       3.174k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=100                  8.548k ±  1%       8.550k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=1000                 71.05k ±  0%       71.04k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                 3.451k ±  1%       3.473k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=100                12.14k ±  0%       12.12k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%       111.5k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                   2.930k ±  1%       2.935k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100                  5.535k ±  0%       5.529k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000                 34.64k ±  0%       34.66k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10                   3.358k ±  1%       3.353k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100                  8.714k ±  0%       8.729k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=1000                 73.38k ±  0%       73.40k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                 4.311k ±  1%       4.306k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.63k ±  0%       20.60k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%       196.4k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                    2.648k ±  1%       2.651k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100                   4.481k ±  1%       4.469k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=1000                  26.41k ±  1%       26.42k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                    2.743k ±  2%       2.745k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=100                   4.806k ±  2%       4.819k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000                  28.96k ±  1%       29.07k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Bool/n=10                       2.909k ±  1%       2.925k ± 1%       ~ (p=0.026 n=6)
ArrayDecode_Bool/n=100                      6.830k ±  0%       6.845k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=1000                     48.92k ±  0%       48.86k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=10                     4.667k ±  1%       4.646k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=100                    20.10k ±  1%       20.16k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=1000                   183.0k ±  1%       182.8k ± 1%       ~ (p=0.699 n=6)
UnionMapEncode/long                         2.983k ±  2%       3.012k ± 6%       ~ (p=0.485 n=6)
UnionMapEncode/string                       2.655k ±  3%       2.678k ± 5%       ~ (p=0.699 n=6)
TypeConvertersDecode/hit                     576.1 ±  2%        570.3 ± 1%       ~ (p=0.065 n=6)
TypeConvertersDecode/miss                    428.9 ± 15%        428.9 ± 0%       ~ (p=0.450 n=6)
GenericDecodeWithConverter                  5.116k ±  1%       5.102k ± 1%       ~ (p=0.485 n=6)
NullableUnionConverterDecode/ptr            2.777k ±  1%       2.776k ± 3%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice          2.705k ±  0%       2.704k ± 3%       ~ (p=0.699 n=6)
EmbeddedValDecode                           1.336k ±  2%       1.387k ± 2%  +3.81% (p=0.002 n=6)
EmbeddedPtrDecode                           1.358k ±  1%       1.388k ± 1%  +2.19% (p=0.002 n=6)
EmbeddedValEncode                           1.255k ±  0%       1.304k ± 6%  +3.90% (p=0.002 n=6)
EmbeddedPtrEncode                           1.257k ±  2%       1.291k ± 2%  +2.68% (p=0.002 n=6)
EnumArrayTextMarshalerEncode/10             5.094k ±  1%       5.099k ± 1%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100            36.90k ±  0%       36.90k ± 0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000           358.1k ±  0%       358.3k ± 0%       ~ (p=0.240 n=6)
EnumEncode/symbols=3/index=0                1.178k ±  5%       1.193k ± 6%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2                1.210k ±  9%       1.256k ± 5%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=0              1.174k ±  6%       1.136k ± 7%       ~ (p=0.026 n=6)
EnumEncode/symbols=100/index=99             5.424k ±  1%       5.386k ± 2%       ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/10                 19.83k ±  4%       19.63k ± 2%       ~ (p=0.026 n=6)
MapTextUnmarshalerDecode/100                174.5k ±  1%       173.4k ± 5%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000               2.176M ±  4%       2.155M ± 4%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                   9.347k ±  1%       9.291k ± 2%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/100                  69.16k ±  0%       69.16k ± 0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/1000                 756.5k ±  1%       756.4k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         11.98k ±  1%       11.96k ± 1%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                        94.52k ±  0%       94.71k ± 0%  +0.20% (p=0.009 n=6)
MapTimeKeyEncode/1000                       945.2k ±  0%       945.1k ± 0%       ~ (p=0.589 n=6)
SuperheroDecode                             3.946k ±  1%       4.110k ± 0%  +4.15% (p=0.002 n=6)
SuperheroEncode                             3.235k ±  1%       3.452k ± 1%  +6.69% (p=0.002 n=6)
PartialSuperheroDecode                      1.702k ±  1%       1.751k ± 1%  +2.89% (p=0.002 n=6)
SuperheroGenericDecode                      40.88k ±  1%       41.18k ± 2%       ~ (p=0.093 n=6)
SuperheroReadNext                           15.54k ±  7%       15.51k ± 3%       ~ (p=0.589 n=6)
SuperheroGenericEncode                      30.73k ±  2%       30.81k ± 1%       ~ (p=0.699 n=6)
SuperheroWriteFlush                         2.830k ±  1%       3.038k ± 1%  +7.33% (p=0.002 n=6)
MapDecode/n=10                              41.86k ±  1%       42.00k ± 1%       ~ (p=0.180 n=6)
MapDecode/n=50                              182.4k ±  1%       183.5k ± 1%       ~ (p=0.132 n=6)
MapDecode/n=200                             811.1k ±  0%       819.9k ± 1%  +1.09% (p=0.009 n=6)
MapGenericDecode/n=10                       125.3k ±  2%       124.9k ± 1%       ~ (p=0.310 n=6)
MapGenericDecode/n=50                       571.4k ±  2%       572.0k ± 1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                      2.367M ±  2%       2.358M ± 1%       ~ (p=0.394 n=6)
DecodeSlabSize/128                          70.14k ±  1%       73.87k ± 1%  +5.32% (p=0.002 n=6)
DecodeSlabSize/512                          65.72k ±  1%       69.66k ± 0%  +5.99% (p=0.002 n=6)
DecodeSlabSize/1024                         65.13k ±  0%       69.12k ± 1%  +6.13% (p=0.002 n=6)
DecodeSlabSize/4096                         64.61k ±  1%       68.83k ± 1%  +6.54% (p=0.002 n=6)
EncodeWriteBufSize/128                      49.79k ±  0%       54.37k ± 0%  +9.19% (p=0.002 n=6)
EncodeWriteBufSize/512                      49.45k ±  1%       54.00k ± 0%  +9.20% (p=0.002 n=6)
EncodeWriteBufSize/1024                     49.43k ±  0%       54.03k ± 0%  +9.32% (p=0.002 n=6)
EncodeWriteBufSize/4096                     49.44k ±  0%       53.96k ± 0%  +9.14% (p=0.002 n=6)
DecodeReadBufSize/128                       77.60k ±  1%       81.75k ± 0%  +5.34% (p=0.002 n=6)
DecodeReadBufSize/512                       69.68k ±  0%       73.69k ± 0%  +5.77% (p=0.002 n=6)
DecodeReadBufSize/1024                      68.09k ±  1%       72.05k ± 1%  +5.83% (p=0.002 n=6)
DecodeReadBufSize/4096                      68.07k ±  0%       72.17k ± 0%  +6.03% (p=0.002 n=6)
NullableUnionPtrDecode                       978.9 ±  1%        991.4 ± 2%       ~ (p=0.338 n=6)
NullableUnionSliceDecode                    1.127k ±  2%       1.121k ± 2%       ~ (p=1.000 n=6)
SkipUnionRecordDecode                       1.616k ±  3%       1.655k ± 1%       ~ (p=0.087 n=6)
SkipRecursiveUnionDecode                    5.191k ±  0%       5.211k ± 0%       ~ (p=0.223 n=6)
RecursiveRecordDecode                       75.27k ±  1%       76.82k ± 0%  +2.06% (p=0.002 n=6)
RecursiveArrayDecode                        243.0k ±  2%       250.1k ± 1%  +2.96% (p=0.002 n=6)
ResolvedRecordDecode                        1.881k ±  1%       1.913k ± 0%  +1.69% (p=0.002 n=6)
RecursiveReadNext                           2.454M ±  5%       2.452M ± 4%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array                 2.597M ±  0%       2.591M ± 0%       ~ (p=0.065 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       29.83M ± 0%  +5.68% (p=0.002 n=6)
LargeBlockDecode/generic_array              83.37M ±  0%       83.33M ± 0%       ~ (p=0.394 n=6)
LargeBlockDecode/map                        85.77M ±  0%       85.72M ± 0%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/2                84.70k ±  2%       85.04k ± 1%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32               85.49k ±  4%       85.64k ± 2%       ~ (p=0.937 n=6)
UnionGenericDecode                          16.62k ±  2%       16.62k ± 1%       ~ (p=0.818 n=6)
UnionGenericEncode                          10.18k ±  2%       10.26k ± 2%       ~ (p=0.699 n=6)
UnionMapStructDecode                        13.63k ±  1%       13.61k ± 2%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/registered        3.850k ±  1%       3.930k ± 1%  +2.10% (p=0.004 n=6)
UnionResolvedStructDecode/unregistered      12.59k ±  1%       12.65k ± 1%       ~ (p=0.132 n=6)
CodecBuildDisableCaching                    50.09k ±  1%       50.66k ± 3%       ~ (p=0.394 n=6)
SchemaParse                                 536.0k ±  1%       538.3k ± 2%       ~ (p=0.394 n=6)
geomean                                     19.73k             19.95k       +1.14%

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
ArrayDecode_Int32_1B/n=1000                836.0 ±  0%       836.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.0 ±  0%       860.5 ±  0%       ~ (p=0.892 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.5 ±  0%       878.0 ±  0%       ~ (p=0.602 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                865.0 ±  0%       864.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                916.5 ±  0%       920.0 ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.010Ki ±  0%     1.011Ki ±  1%       ~ (p=0.848 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 835.0 ±  0%       835.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 865.0 ±  0%       866.5 ±  0%       ~ (p=0.110 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.607Ki ±  1%     9.612Ki ±  0%       ~ (p=1.000 n=6)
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
EnumArrayTextMarshalerEncode/1000        4.358Ki ±  0%     4.361Ki ±  0%       ~ (p=0.045 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.5 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.890Ki ±  0%     4.889Ki ±  0%       ~ (p=0.665 n=6)
MapTextUnmarshalerDecode/1000            96.81Ki ±  0%     96.80Ki ±  0%       ~ (p=0.805 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.64Ki ±  0%     15.64Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.758 n=6)
MapTimeKeyEncode/1000                    31.82Ki ±  1%     32.11Ki ±  0%       ~ (p=0.182 n=6)
SuperheroDecode                            51.00 ±  0%       51.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.013Ki ±  0%     2.013Ki ±  0%       ~ (p=0.760 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.738Ki ±  0%     2.740Ki ±  0%       ~ (p=0.219 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.23Ki ±  0%       ~ (p=0.039 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.767Ki ±  0%     7.768Ki ±  0%       ~ (p=0.903 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.184Ki ±  0%     3.184Ki ±  0%       ~ (p=0.361 n=6)
DecodeSlabSize/512                       2.684Ki ±  0%     2.684Ki ±  0%       ~ (p=0.675 n=6)
DecodeSlabSize/1024                      2.617Ki ±  0%     2.617Ki ±  0%       ~ (p=0.805 n=6)
DecodeSlabSize/4096                      2.615Ki ±  0%     2.616Ki ±  1%       ~ (p=0.639 n=6)
EncodeWriteBufSize/128                     69.50 ±  6%       67.00 ±  7%       ~ (p=0.104 n=6)
EncodeWriteBufSize/512                     55.00 ± 16%       54.50 ±  3%       ~ (p=0.848 n=6)
EncodeWriteBufSize/1024                    51.00 ±  4%       52.50 ± 12%       ~ (p=0.030 n=6)
EncodeWriteBufSize/4096                    14.00 ±  7%       14.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.134Ki ±  0%     4.134Ki ±  0%       ~ (p=0.340 n=6)
DecodeReadBufSize/512                    3.965Ki ±  0%     3.966Ki ±  0%       ~ (p=0.242 n=6)
DecodeReadBufSize/1024                   4.370Ki ±  0%     4.371Ki ±  0%       ~ (p=0.861 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.341Ki ±  0%       ~ (p=0.121 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       3.000 ± 33%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.223 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=0.455 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.346 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2             8.040Ki ±  0%     8.042Ki ±  1%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32            8.173Ki ±  1%     8.171Ki ±  0%       ~ (p=0.485 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=0.545 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       916.0 ±  0%       916.5 ±  0%       ~ (p=0.675 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     900.0 ±  0%       899.0 ±  0%       ~ (p=0.067 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.94Ki ±  0%     39.93Ki ±  0%       ~ (p=0.102 n=6)
geomean                                                ²                  -0.00%               ²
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
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 4%       ~ (p=1.000 n=6)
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
RecursiveArrayDecode                      123.0 ± 1%      123.0 ± 1%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 3%      53.00 ± 2%       ~ (p=0.346 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.545 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      201.5 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 1%       1.515M ± 1%       ~ (p=0.041 n=6)
ZstdEncodeDecodeLowEntropyLong        103.8k ± 1%       103.9k ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       67.01k ± 1%       66.85k ± 1%       ~ (p=1.000 n=6)
geomean                               218.9k            219.1k       +0.12%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    30.86Ki ± 5%   29.96Ki ± 7%       ~ (p=0.331 n=6)
ZstdEncodeDecodeHighEntropyLong   34.76Ki ± 2%   34.85Ki ± 4%       ~ (p=0.937 n=6)
geomean                           50.89Ki        50.43Ki       -0.90%
¹ all samples are equal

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
Crc64/64KB             853.1k ± 0%       853.0k ± 0%  -0.01% (p=0.009 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.459 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.032 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.102 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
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

pkg: github.com/iskorotkov/avro/v2/soe
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.030k ± 0%       1.031k ± 0%       ~ (p=0.197 n=6)
EncodeRecord             1.296k ± 4%       1.314k ± 2%       ~ (p=0.065 n=6)
AppendEncodeSmall         863.0 ± 6%        863.4 ± 3%       ~ (p=0.619 n=6)
AppendEncodeRecord       1.106k ± 5%       1.124k ± 2%       ~ (p=0.061 n=6)
geomean                  1.063k            1.071k       +0.78%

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
