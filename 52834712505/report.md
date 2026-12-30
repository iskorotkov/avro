## Benchmark report

**Changes over 3%: 18 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `EmbeddedValDecode` | instructions/op | +3.02% |
| `EmbeddedPtrEncode` | instructions/op | +4.71% |
| `SuperheroDecode` | instructions/op | +4.10% |
| `SuperheroEncode` | instructions/op | +5.70% |
| `SuperheroWriteFlush` | instructions/op | +6.71% |
| `DecodeSlabSize/128` | instructions/op | +5.87% |
| `DecodeSlabSize/512` | instructions/op | +6.02% |
| `DecodeSlabSize/1024` | instructions/op | +6.09% |
| `DecodeSlabSize/4096` | instructions/op | +6.09% |
| `EncodeWriteBufSize/128` | instructions/op | +8.81% |
| `EncodeWriteBufSize/512` | instructions/op | +9.22% |
| `EncodeWriteBufSize/1024` | instructions/op | +9.17% |
| `EncodeWriteBufSize/4096` | instructions/op | +9.19% |
| `DecodeReadBufSize/128` | instructions/op | +5.64% |
| `DecodeReadBufSize/512` | instructions/op | +5.93% |
| `DecodeReadBufSize/1024` | instructions/op | +5.91% |
| `DecodeReadBufSize/4096` | instructions/op | +5.83% |
| `LargeBlockDecode/record_array` | instructions/op | +5.67% |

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
ArrayEncode_Int32_1B/n=10                   1.674k ±  1%       1.678k ± 4%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=100                  3.274k ±  1%       3.278k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                 21.91k ±  0%       21.94k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10                   1.749k ±  2%       1.733k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=100                  3.929k ±  0%       3.919k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%       28.39k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=10                 2.061k ±  1%       2.055k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=100                7.042k ±  0%       7.040k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000               59.60k ±  1%       59.41k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=10                   1.729k ±  4%       1.686k ± 5%       ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=100                  3.265k ±  1%       3.267k ± 2%       ~ (p=0.851 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%       21.87k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                   1.726k ±  1%       1.738k ± 1%       ~ (p=0.225 n=6)
ArrayEncode_Int64_2B/n=100                  3.926k ±  0%       3.928k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%       28.40k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_Wide/n=10                 2.501k ±  1%       2.492k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                11.26k ±  0%       11.26k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%       101.3k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=10                   3.131k ±  3%       3.128k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=100                  5.528k ±  1%       5.508k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=1000                 35.21k ±  0%       35.22k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10                   3.190k ±  1%       3.173k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=100                  8.534k ±  0%       8.532k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 71.00k ±  0%       71.05k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                 3.474k ±  1%       3.471k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  0%       12.10k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%       111.5k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10                   2.930k ±  1%       2.933k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                  5.526k ±  0%       5.512k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Int64_1B/n=1000                 34.67k ±  0%       34.64k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10                   3.369k ±  1%       3.334k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Int64_2B/n=100                  8.706k ±  1%       8.711k ± 0%       ~ (p=0.851 n=6)
ArrayDecode_Int64_2B/n=1000                 73.19k ±  0%       73.27k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10                 4.320k ±  1%       4.328k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=100                20.58k ±  0%       20.58k ± 0%       ~ (p=0.970 n=6)
ArrayDecode_Int64_Wide/n=1000               196.6k ±  1%       196.7k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                    2.648k ±  1%       2.668k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100                   4.475k ±  1%       4.481k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                  26.32k ±  1%       26.42k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                    2.771k ±  1%       2.772k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100                   4.808k ±  1%       4.797k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000                  29.02k ±  1%       29.09k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=10                       2.922k ±  1%       2.935k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                      6.801k ±  1%       6.811k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=1000                     48.91k ±  1%       48.95k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=10                     4.653k ±  1%       4.672k ± 4%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100                    20.19k ±  1%       20.14k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                   183.3k ±  1%       183.1k ± 1%       ~ (p=0.589 n=6)
UnionMapEncode/long                         3.078k ±  5%       3.153k ± 6%       ~ (p=0.937 n=6)
UnionMapEncode/string                       2.680k ±  5%       2.791k ± 7%       ~ (p=0.065 n=6)
TypeConvertersDecode/hit                     576.2 ±  3%        574.4 ± 1%       ~ (p=0.394 n=6)
TypeConvertersDecode/miss                    428.9 ±  0%        428.9 ± 0%       ~ (p=0.494 n=6)
GenericDecodeWithConverter                  5.111k ±  2%       5.123k ± 1%       ~ (p=0.485 n=6)
NullableUnionConverterDecode/ptr            2.779k ±  3%       2.783k ± 1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice          2.717k ±  3%       2.718k ± 1%       ~ (p=0.937 n=6)
EmbeddedValDecode                           1.339k ±  2%       1.379k ± 1%  +3.02% (p=0.002 n=6)
EmbeddedPtrDecode                           1.351k ±  2%       1.379k ± 2%  +2.12% (p=0.002 n=6)
EmbeddedValEncode                           1.259k ±  6%       1.278k ± 6%       ~ (p=0.041 n=6)
EmbeddedPtrEncode                           1.235k ±  4%       1.294k ± 2%  +4.71% (p=0.009 n=6)
EnumArrayTextMarshalerEncode/10             5.088k ±  7%       5.092k ± 4%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%       36.93k ± 0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000           358.7k ±  0%       358.6k ± 0%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                1.207k ±  6%       1.217k ± 5%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=2                1.233k ±  6%       1.229k ± 9%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0              1.146k ± 10%       1.158k ± 3%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99             5.415k ±  2%       5.426k ± 1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10                 20.04k ±  2%       19.88k ± 5%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100                174.3k ±  1%       173.5k ± 1%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/1000               2.165M ±  1%       2.181M ± 2%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/10                   9.369k ±  4%       9.336k ± 2%       ~ (p=0.180 n=6)
MapTextMarshalerEncode/100                  69.07k ±  0%       69.17k ± 1%       ~ (p=0.180 n=6)
MapTextMarshalerEncode/1000                 757.8k ±  1%       756.5k ± 0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/10                         11.99k ±  3%       12.14k ± 6%       ~ (p=0.093 n=6)
MapTimeKeyEncode/100                        94.77k ±  0%       94.85k ± 0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/1000                       946.5k ±  0%       948.1k ± 0%       ~ (p=0.240 n=6)
SuperheroDecode                             3.975k ±  1%       4.138k ± 1%  +4.10% (p=0.002 n=6)
SuperheroEncode                             3.265k ±  1%       3.451k ± 1%  +5.70% (p=0.002 n=6)
PartialSuperheroDecode                      1.696k ±  1%       1.746k ± 2%  +2.97% (p=0.002 n=6)
SuperheroGenericDecode                      41.55k ±  2%       41.54k ± 2%       ~ (p=0.485 n=6)
SuperheroReadNext                           15.49k ±  1%       15.54k ± 3%       ~ (p=0.818 n=6)
SuperheroGenericEncode                      30.25k ±  2%       30.98k ± 1%  +2.41% (p=0.004 n=6)
SuperheroWriteFlush                         2.855k ±  1%       3.047k ± 1%  +6.71% (p=0.002 n=6)
MapDecode/n=10                              41.98k ±  1%       42.41k ± 1%       ~ (p=0.065 n=6)
MapDecode/n=50                              181.8k ±  1%       182.2k ± 1%       ~ (p=0.310 n=6)
MapDecode/n=200                             812.0k ±  1%       818.7k ± 1%       ~ (p=0.015 n=6)
MapGenericDecode/n=10                       127.2k ±  2%       126.4k ± 2%       ~ (p=0.485 n=6)
MapGenericDecode/n=50                       572.6k ±  2%       572.9k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=200                      2.349M ±  1%       2.367M ± 1%       ~ (p=0.093 n=6)
DecodeSlabSize/128                          70.35k ±  1%       74.48k ± 1%  +5.87% (p=0.002 n=6)
DecodeSlabSize/512                          65.89k ±  1%       69.86k ± 0%  +6.02% (p=0.002 n=6)
DecodeSlabSize/1024                         65.34k ±  0%       69.32k ± 0%  +6.09% (p=0.002 n=6)
DecodeSlabSize/4096                         64.91k ±  1%       68.86k ± 1%  +6.09% (p=0.002 n=6)
EncodeWriteBufSize/128                      50.01k ±  0%       54.41k ± 0%  +8.81% (p=0.002 n=6)
EncodeWriteBufSize/512                      49.55k ±  0%       54.12k ± 0%  +9.22% (p=0.002 n=6)
EncodeWriteBufSize/1024                     49.57k ±  0%       54.11k ± 0%  +9.17% (p=0.002 n=6)
EncodeWriteBufSize/4096                     49.52k ±  0%       54.07k ± 0%  +9.19% (p=0.002 n=6)
DecodeReadBufSize/128                       77.70k ±  1%       82.09k ± 0%  +5.64% (p=0.002 n=6)
DecodeReadBufSize/512                       69.71k ±  0%       73.85k ± 0%  +5.93% (p=0.002 n=6)
DecodeReadBufSize/1024                      68.64k ±  1%       72.70k ± 1%  +5.91% (p=0.002 n=6)
DecodeReadBufSize/4096                      68.33k ±  1%       72.32k ± 1%  +5.83% (p=0.002 n=6)
NullableUnionPtrDecode                       992.2 ±  3%        968.4 ± 2%       ~ (p=0.368 n=6)
NullableUnionSliceDecode                    1.130k ±  2%       1.109k ± 4%       ~ (p=0.513 n=6)
SkipUnionRecordDecode                       1.641k ±  1%       1.658k ± 1%       ~ (p=0.132 n=6)
SkipRecursiveUnionDecode                    5.220k ±  1%       5.237k ± 1%       ~ (p=0.394 n=6)
RecursiveRecordDecode                       75.26k ±  2%       77.46k ± 1%  +2.93% (p=0.009 n=6)
RecursiveArrayDecode                        244.1k ±  0%       250.7k ± 1%  +2.67% (p=0.002 n=6)
ResolvedRecordDecode                        1.883k ±  1%       1.916k ± 1%  +1.75% (p=0.002 n=6)
RecursiveReadNext                           2.491M ±  3%       2.465M ± 9%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array                 2.601M ±  0%       2.600M ± 0%       ~ (p=0.180 n=6)
LargeBlockDecode/record_array               28.23M ±  0%       29.83M ± 0%  +5.67% (p=0.002 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%       83.30M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                        85.73M ±  0%       85.71M ± 0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                85.26k ±  2%       85.34k ± 3%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32               89.06k ±  1%       88.35k ± 1%       ~ (p=0.394 n=6)
UnionGenericDecode                          16.84k ±  1%       16.90k ± 2%       ~ (p=0.818 n=6)
UnionGenericEncode                          10.25k ±  2%       10.32k ± 2%       ~ (p=0.394 n=6)
UnionMapStructDecode                        13.59k ±  2%       13.56k ± 1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered        3.948k ±  2%       3.967k ± 1%       ~ (p=0.065 n=6)
UnionResolvedStructDecode/unregistered      12.73k ±  2%       12.74k ± 1%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                    50.59k ±  3%       50.29k ± 2%       ~ (p=0.818 n=6)
SchemaParse                                 538.1k ±  2%       539.9k ± 2%       ~ (p=0.699 n=6)
geomean                                     19.79k             20.00k       +1.09%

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
ArrayDecode_Int32_1B/n=1000                845.0 ±  0%       846.0 ±  0%       ~ (p=0.206 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                875.5 ±  0%       876.5 ±  0%       ~ (p=0.446 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              900.0 ±  0%       898.5 ±  1%       ~ (p=0.307 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                881.0 ±  1%       881.0 ±  0%       ~ (p=0.801 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                950.0 ±  0%       950.0 ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.083Ki ±  3%     1.076Ki ±  1%       ~ (p=0.022 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 842.0 ±  0%       842.0 ±  0%       ~ (p=0.864 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 880.5 ±  1%       882.5 ±  0%       ~ (p=0.537 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  1%       823.5 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.827Ki ±  1%     9.811Ki ±  2%       ~ (p=0.561 n=6)
UnionMapEncode/long                        3.000 ± 33%       2.000 ± 50%       ~ (p=0.242 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.387Ki ±  0%     4.387Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  1%       647.0 ±  0%       ~ (p=0.775 n=6)
MapTextUnmarshalerDecode/100             4.895Ki ±  0%     4.889Ki ±  0%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000            96.74Ki ±  0%     96.76Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.97Ki ±  0%     15.97Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.524Ki ±  0%     2.526Ki ±  0%       ~ (p=0.188 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  0%     34.47Ki ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                            52.00 ±  2%       52.50 ±  1%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.017Ki ±  0%     2.021Ki ±  0%       ~ (p=0.390 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=0.567 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.747Ki ±  0%     2.746Ki ±  0%       ~ (p=0.753 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.219 n=6)
MapDecode/n=200                          54.61Ki ±  0%     54.61Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.780Ki ±  0%     7.781Ki ±  0%       ~ (p=0.688 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.15Ki ±  0%       ~ (p=0.688 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.758 n=6)
DecodeSlabSize/128                       3.202Ki ±  0%     3.202Ki ±  0%       ~ (p=0.517 n=6)
DecodeSlabSize/512                       2.700Ki ±  0%     2.700Ki ±  0%       ~ (p=0.452 n=6)
DecodeSlabSize/1024                      2.634Ki ±  0%     2.632Ki ±  0%       ~ (p=0.400 n=6)
DecodeSlabSize/4096                      2.633Ki ±  0%     2.629Ki ±  0%       ~ (p=0.288 n=6)
EncodeWriteBufSize/128                     90.00 ±  4%       89.00 ±  4%       ~ (p=0.199 n=6)
EncodeWriteBufSize/512                     72.00 ±  6%       70.50 ±  5%       ~ (p=0.775 n=6)
EncodeWriteBufSize/1024                    68.50 ±  7%       66.50 ±  4%       ~ (p=0.411 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       18.00 ±  6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.153Ki ±  0%     4.155Ki ±  0%       ~ (p=0.333 n=6)
DecodeReadBufSize/512                    3.982Ki ±  0%     3.982Ki ±  0%       ~ (p=0.859 n=6)
DecodeReadBufSize/1024                   4.388Ki ±  0%     4.388Ki ±  0%       ~ (p=0.961 n=6)
DecodeReadBufSize/4096                   7.356Ki ±  0%     7.355Ki ±  0%       ~ (p=0.861 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.000 ± 50%       ~ (p=0.242 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.44Ki ±  0%     11.44Ki ±  0%       ~ (p=0.247 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.5Ki ±  0%     721.6Ki ±  0%       ~ (p=0.106 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.364 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  1%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.054Ki ±  0%     8.068Ki ±  0%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/32            8.246Ki ±  1%     8.202Ki ±  1%       ~ (p=0.180 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=0.364 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       918.0 ±  0%       918.5 ±  0%       ~ (p=0.675 n=6)
UnionResolvedStructDecode/registered       113.5 ±  0%       114.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ±  0%       ~ (p=0.515 n=6)
CodecBuildDisableCaching                 3.783Ki ±  0%     3.783Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.667 n=6)
geomean                                                ²                  -0.72%               ²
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
MapTimeKeyEncode/1000                     5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ± 2%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 4%      52.50 ± 1%       ~ (p=0.364 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             203.0 ± 0%      202.0 ± 0%       ~ (p=0.242 n=6)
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
DeflateEncode                         1.509M ± 1%       1.506M ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        104.7k ± 2%       104.8k ± 2%       ~ (p=1.000 n=6)
ZstdEncodeDecodeHighEntropyLong       67.86k ± 2%       67.92k ± 2%       ~ (p=0.937 n=6)
geomean                               220.5k            220.5k       -0.01%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    35.68Ki ± 8%   36.06Ki ± 8%       ~ (p=0.370 n=6)
ZstdEncodeDecodeHighEntropyLong   36.28Ki ± 1%   36.24Ki ± 6%       ~ (p=0.942 n=6)
geomean                           60.17Ki        60.35Ki       +0.31%
¹ all samples are equal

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
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=0.394 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.504 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.900 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.258 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.818 n=6)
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
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
