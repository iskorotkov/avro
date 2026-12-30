## Benchmark report

**Changes over 3%: 4 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +10.98% |
| `SkipUnionRecordDecode` | instructions/op | +6.43% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.27% |
| `SchemaParse` | instructions/op | +6.82% |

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
ArrayEncode_Int32_1B/n=10                   1.677k ±  1%      1.696k ±  1%        ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=100                  3.280k ±  1%      3.275k ±  1%        ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=1000                 21.92k ±  0%      21.88k ±  1%        ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                   1.739k ±  1%      1.728k ±  2%        ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=100                  3.929k ±  0%      3.926k ±  0%        ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000                 28.34k ±  0%      28.37k ±  0%        ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=10                 2.052k ±  1%      2.047k ±  1%        ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100                7.044k ±  1%      7.037k ±  0%        ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=1000               59.54k ±  0%      59.62k ±  0%        ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10                   1.712k ±  2%      1.718k ±  3%        ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100                  3.272k ±  1%      3.276k ±  2%        ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                 21.90k ±  0%      21.88k ±  0%        ~ (p=0.667 n=6)
ArrayEncode_Int64_2B/n=10                   1.735k ±  1%      1.735k ±  1%        ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=100                  3.927k ±  0%      3.925k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=1000                 28.35k ±  0%      28.43k ±  1%        ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=10                 2.497k ±  1%      2.496k ±  1%        ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100                11.26k ±  0%      11.25k ±  0%        ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%      101.2k ±  0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                   3.138k ±  2%      3.124k ±  4%        ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                  5.527k ±  1%      5.535k ±  1%        ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=1000                 35.18k ±  0%      35.14k ±  0%        ~ (p=0.132 n=6)
ArrayDecode_Int32_2B/n=10                   3.188k ±  1%      3.171k ±  1%        ~ (p=0.225 n=6)
ArrayDecode_Int32_2B/n=100                  8.528k ±  1%      8.540k ±  1%        ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 71.07k ±  0%      71.06k ±  0%        ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                 3.476k ±  1%      3.474k ±  1%        ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=100                12.11k ±  0%      12.09k ±  1%        ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.5k ±  0%        ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10                   2.950k ±  1%      2.930k ±  3%        ~ (p=0.223 n=6)
ArrayDecode_Int64_1B/n=100                  5.522k ±  1%      5.512k ±  1%        ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000                 34.70k ±  1%      34.57k ±  1%        ~ (p=0.515 n=6)
ArrayDecode_Int64_2B/n=10                   3.356k ±  2%      3.339k ±  2%        ~ (p=0.619 n=6)
ArrayDecode_Int64_2B/n=100                  8.686k ±  1%      8.724k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=1000                 73.40k ±  1%      73.45k ±  1%        ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10                 4.322k ±  1%      4.307k ±  1%        ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                20.65k ±  1%      20.64k ±  0%        ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000               196.5k ±  0%      196.4k ±  0%        ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                    2.663k ±  2%      2.659k ±  1%        ~ (p=0.818 n=6)
ArrayDecode_Float32/n=100                   4.465k ±  1%      4.476k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_Float32/n=1000                  26.37k ±  0%      26.38k ±  0%        ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                    2.738k ±  2%      2.768k ±  3%        ~ (p=0.290 n=6)
ArrayDecode_Float64/n=100                   4.801k ±  1%      4.821k ±  1%        ~ (p=0.065 n=6)
ArrayDecode_Float64/n=1000                  29.01k ±  1%      29.06k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_Bool/n=10                       2.944k ±  2%      2.937k ±  1%        ~ (p=0.485 n=6)
ArrayDecode_Bool/n=100                      6.817k ±  1%      6.819k ±  0%        ~ (p=1.000 n=6)
ArrayDecode_Bool/n=1000                     48.78k ±  1%      49.00k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_String/n=10                     4.666k ±  1%      4.643k ±  1%        ~ (p=0.180 n=6)
ArrayDecode_String/n=100                    20.11k ±  1%      20.11k ±  1%        ~ (p=0.937 n=6)
ArrayDecode_String/n=1000                   183.6k ±  0%      183.3k ±  1%        ~ (p=0.699 n=6)
UnionMapEncode/long                         3.074k ±  8%      3.135k ±  2%        ~ (p=0.589 n=6)
UnionMapEncode/string                       2.801k ±  9%      2.753k ±  4%        ~ (p=0.394 n=6)
TypeConvertersDecode/hit                     572.1 ±  0%       574.6 ± 11%        ~ (p=0.331 n=6)
TypeConvertersDecode/miss                    429.1 ± 15%       429.0 ±  0%        ~ (p=0.264 n=6)
GenericDecodeWithConverter                  5.116k ±  1%      5.104k ±  1%        ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr            2.786k ±  3%      2.789k ±  1%        ~ (p=0.848 n=6)
NullableUnionConverterDecode/slice          2.712k ±  4%      2.715k ±  1%        ~ (p=1.000 n=6)
EmbeddedValDecode                           1.340k ±  2%      1.344k ±  2%        ~ (p=0.556 n=6)
EmbeddedPtrDecode                           1.351k ±  2%      1.352k ±  2%        ~ (p=0.788 n=6)
EmbeddedValEncode                           1.250k ±  9%      1.248k ±  6%        ~ (p=0.853 n=6)
EmbeddedPtrEncode                           1.261k ±  6%      1.241k ±  2%        ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/10             5.206k ±  3%      5.135k ±  1%        ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%      36.95k ±  2%        ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000           358.8k ±  0%      358.6k ±  0%        ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                1.205k ±  3%      1.186k ±  5%        ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=2                1.240k ±  6%      1.237k ±  4%        ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0              1.147k ±  2%      1.149k ±  8%        ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=99             5.432k ±  0%      5.429k ±  1%        ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/10                 20.07k ±  2%      20.17k ±  3%        ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100                173.8k ±  3%      173.9k ±  1%        ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/1000               2.159M ±  3%      2.175M ±  4%        ~ (p=0.240 n=6)
MapTextMarshalerEncode/10                   9.362k ±  2%      9.365k ±  4%        ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.15k ±  0%      69.11k ±  0%        ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                 757.2k ±  1%      757.2k ±  0%        ~ (p=0.818 n=6)
MapTimeKeyEncode/10                         12.12k ±  1%      12.15k ±  2%        ~ (p=1.000 n=6)
MapTimeKeyEncode/100                        94.89k ±  0%      94.95k ±  0%        ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                       946.2k ±  1%      946.8k ±  0%        ~ (p=0.589 n=6)
SuperheroDecode                             3.986k ±  1%      3.964k ±  1%        ~ (p=0.065 n=6)
SuperheroEncode                             3.267k ±  3%      3.259k ±  1%        ~ (p=0.310 n=6)
PartialSuperheroDecode                      1.711k ±  1%      1.711k ±  1%        ~ (p=0.974 n=6)
SuperheroGenericDecode                      41.34k ±  1%      41.61k ±  1%        ~ (p=0.937 n=6)
SuperheroReadNext                           16.21k ±  5%      17.99k ±  7%  +10.98% (p=0.002 n=6)
SuperheroGenericEncode                      30.61k ±  1%      30.87k ±  1%   +0.85% (p=0.009 n=6)
SuperheroWriteFlush                         2.852k ±  4%      2.830k ±  1%        ~ (p=0.071 n=6)
MapDecode/n=10                              42.26k ±  1%      42.53k ±  1%        ~ (p=0.240 n=6)
MapDecode/n=50                              182.5k ±  0%      182.6k ±  1%        ~ (p=0.818 n=6)
MapDecode/n=200                             812.0k ±  1%      811.2k ±  1%        ~ (p=0.589 n=6)
MapGenericDecode/n=10                       127.2k ±  1%      127.0k ±  1%        ~ (p=0.394 n=6)
MapGenericDecode/n=50                       572.8k ±  1%      570.1k ±  1%        ~ (p=0.240 n=6)
MapGenericDecode/n=200                      2.364M ±  2%      2.356M ±  1%        ~ (p=0.699 n=6)
DecodeSlabSize/128                          70.63k ±  1%      70.66k ±  1%        ~ (p=1.000 n=6)
DecodeSlabSize/512                          66.10k ±  1%      65.79k ±  1%        ~ (p=0.180 n=6)
DecodeSlabSize/1024                         65.31k ±  0%      65.45k ±  1%        ~ (p=0.394 n=6)
DecodeSlabSize/4096                         64.99k ±  1%      65.06k ±  1%        ~ (p=1.000 n=6)
EncodeWriteBufSize/128                      50.05k ±  0%      49.97k ±  0%        ~ (p=0.026 n=6)
EncodeWriteBufSize/512                      49.60k ±  0%      49.59k ±  0%        ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                     49.58k ±  0%      49.57k ±  0%        ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                     49.57k ±  0%      49.54k ±  0%        ~ (p=0.041 n=6)
DecodeReadBufSize/128                       78.08k ±  1%      78.14k ±  0%        ~ (p=0.818 n=6)
DecodeReadBufSize/512                       70.01k ±  1%      69.96k ±  0%        ~ (p=0.394 n=6)
DecodeReadBufSize/1024                      68.44k ±  0%      68.72k ±  0%        ~ (p=0.065 n=6)
DecodeReadBufSize/4096                      68.11k ±  0%      68.30k ±  0%        ~ (p=0.132 n=6)
NullableUnionPtrDecode                       979.8 ±  1%       980.2 ±  1%        ~ (p=0.727 n=6)
NullableUnionSliceDecode                    1.109k ±  2%      1.121k ±  1%        ~ (p=0.102 n=6)
SkipUnionRecordDecode                       1.642k ±  1%      1.748k ±  1%   +6.43% (p=0.002 n=6)
SkipRecursiveUnionDecode                    5.223k ±  1%      5.916k ±  0%  +13.27% (p=0.002 n=6)
RecursiveRecordDecode                       75.76k ±  1%      75.80k ±  1%        ~ (p=0.937 n=6)
RecursiveArrayDecode                        243.4k ±  1%      244.7k ±  1%        ~ (p=0.132 n=6)
ResolvedRecordDecode                        1.884k ±  1%      1.883k ±  1%        ~ (p=0.976 n=6)
RecursiveReadNext                           2.552M ± 10%      2.695M ± 13%        ~ (p=0.093 n=6)
LargeBlockDecode/long_array                 2.597M ±  0%      2.600M ±  0%        ~ (p=0.485 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%        ~ (p=0.132 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%      83.30M ±  0%        ~ (p=0.310 n=6)
LargeBlockDecode/map                        85.78M ±  0%      85.68M ±  0%        ~ (p=0.065 n=6)
UnionConverterEncoderBuild/2                85.15k ±  3%      85.22k ±  1%        ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32               88.78k ±  1%      88.83k ±  2%        ~ (p=0.589 n=6)
UnionGenericDecode                          16.93k ±  1%      16.88k ±  1%        ~ (p=0.180 n=6)
UnionGenericEncode                          10.28k ±  3%      10.30k ±  1%        ~ (p=0.818 n=6)
UnionMapStructDecode                        13.67k ±  1%      13.50k ±  2%        ~ (p=0.132 n=6)
UnionResolvedStructDecode/registered        3.947k ±  1%      3.922k ±  1%        ~ (p=0.093 n=6)
UnionResolvedStructDecode/unregistered      12.75k ±  1%      12.71k ±  1%        ~ (p=0.485 n=6)
CodecBuildDisableCaching                    51.04k ±  3%      50.64k ±  2%        ~ (p=0.240 n=6)
SchemaParse                                 546.5k ±  1%      583.7k ±  3%   +6.82% (p=0.002 n=6)
geomean                                     19.82k            19.88k         +0.30%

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
ArrayDecode_Int32_1B/n=1000                847.0 ±  0%       846.0 ±  1%       ~ (p=0.643 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                878.0 ±  0%       878.5 ±  0%       ~ (p=0.732 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              900.5 ±  0%       900.0 ±  1%       ~ (p=0.968 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                884.0 ±  0%       884.0 ±  0%       ~ (p=0.511 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                953.5 ±  1%       954.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.083Ki ±  1%     1.079Ki ±  1%       ~ (p=0.314 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 843.5 ±  0%       843.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 885.0 ±  0%       885.0 ±  0%       ~ (p=0.900 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.819Ki ±  3%     9.827Ki ±  1%       ~ (p=0.777 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       74.00 ±  4%       ~ (p=0.405 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.393Ki ±  1%       ~ (p=0.448 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                648.0 ±  0%       649.5 ±  2%       ~ (p=0.139 n=6)
MapTextUnmarshalerDecode/100             4.882Ki ±  0%     4.881Ki ±  0%       ~ (p=0.848 n=6)
MapTextUnmarshalerDecode/1000            96.84Ki ±  0%     96.73Ki ±  0%       ~ (p=0.978 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  2%     16.36Ki ±  2%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.5 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.530Ki ±  0%       ~ (p=0.126 n=6)
MapTimeKeyEncode/1000                    35.04Ki ±  2%     34.47Ki ±  3%       ~ (p=0.545 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  2%       ~ (p=0.545 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 10%       10.00 ±  0%       ~ (p=0.455 n=6)
SuperheroGenericDecode                   2.024Ki ±  0%     2.024Ki ±  0%       ~ (p=0.922 n=6)
SuperheroReadNext                        1.627Ki ±  0%     1.627Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.748Ki ±  0%     2.748Ki ±  0%       ~ (p=0.634 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.25Ki ±  0%       ~ (p=0.983 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                    7.787Ki ±  0%     7.790Ki ±  0%       ~ (p=0.736 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.12Ki ±  0%       ~ (p=0.275 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=0.212 n=6)
DecodeSlabSize/128                       3.206Ki ±  0%     3.205Ki ±  0%       ~ (p=0.420 n=6)
DecodeSlabSize/512                       2.703Ki ±  0%     2.702Ki ±  0%       ~ (p=0.385 n=6)
DecodeSlabSize/1024                      2.637Ki ±  0%     2.635Ki ±  0%       ~ (p=0.264 n=6)
DecodeSlabSize/4096                      2.636Ki ±  0%     2.628Ki ±  1%       ~ (p=0.331 n=6)
EncodeWriteBufSize/128                     92.00 ± 10%       91.00 ±  2%       ~ (p=0.255 n=6)
EncodeWriteBufSize/512                     73.00 ±  3%       72.50 ±  2%       ~ (p=0.232 n=6)
EncodeWriteBufSize/1024                    70.00 ±  4%       69.00 ±  1%       ~ (p=0.136 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       18.00 ±  6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.159Ki ±  0%     4.159Ki ±  0%       ~ (p=0.420 n=6)
DecodeReadBufSize/512                    3.987Ki ±  0%     3.986Ki ±  0%       ~ (p=0.353 n=6)
DecodeReadBufSize/1024                   4.391Ki ±  0%     4.391Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.358Ki ±  0%       ~ (p=0.368 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ± 33%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.887 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.918 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=0.455 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.448 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.372 n=6)
UnionConverterEncoderBuild/2             8.083Ki ±  1%     8.042Ki ±  1%       ~ (p=0.041 n=6)
UnionConverterEncoderBuild/32            8.222Ki ±  1%     8.238Ki ±  0%       ~ (p=0.485 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.254Ki ±  0%       ~ (p=0.470 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       114.0 ±  1%       114.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       901.5 ±  0%       ~ (p=0.288 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.785Ki ±  0%       ~ (p=0.900 n=6)
SchemaParse                              39.94Ki ±  0%     39.92Ki ±  0%       ~ (p=0.314 n=6)
geomean                                                ²                  -0.04%               ²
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
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ± 0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6)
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
MapDecode/n=10                            57.00 ± 0%      57.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%       ~ (p=0.182 n=6)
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
LargeBlockDecode/record_array             52.50 ± 5%      53.00 ± 2%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.448 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.372 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.5 ± 0%       ~ (p=0.182 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      203.0 ± 0%       ~ (p=0.567 n=6)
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
DeflateEncode                         1.504M ± 1%       1.515M ± 2%       ~ (p=0.240 n=6)
ZstdEncodeDecodeLowEntropyLong        104.5k ± 2%       105.0k ± 2%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       67.33k ± 2%       68.34k ± 3%       ~ (p=0.180 n=6)
geomean                               219.5k            221.5k       +0.92%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 24%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    36.16Ki ± 3%   36.06Ki ±  3%       ~ (p=0.981 n=6)
ZstdEncodeDecodeHighEntropyLong   36.73Ki ± 1%   36.43Ki ±  1%       ~ (p=0.063 n=6)
geomean                           60.68Ki        60.46Ki        -0.36%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     5.000 ± 0%   5.000 ± 20%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           3.107        3.107        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.2k ± 0%       853.2k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.699 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.240 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.738 n=6)
geomean                70.46k            70.45k       -0.01%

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
