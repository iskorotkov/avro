## Benchmark report

**Changes over 3%: 4 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `SuperheroReadNext` | instructions/op | +16.96% |
| `SkipUnionRecordDecode` | instructions/op | +6.43% |
| `SkipRecursiveUnionDecode` | instructions/op | +13.43% |
| `SchemaParse` | instructions/op | +7.68% |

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
ArrayEncode_Int32_1B/n=10                   1.670k ±  2%      1.679k ±  3%        ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100                  3.274k ±  0%      3.275k ±  0%        ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=1000                 21.91k ±  0%      21.89k ±  0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10                   1.748k ±  1%      1.735k ±  1%        ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=100                  3.924k ±  0%      3.931k ±  1%        ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%      28.35k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.052k ±  1%      2.051k ±  0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100                7.051k ±  0%      7.048k ±  0%        ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=1000               59.43k ±  1%      59.46k ±  0%        ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=10                   1.694k ±  3%      1.720k ±  3%        ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=100                  3.265k ±  0%      3.268k ±  0%        ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=1000                 21.87k ±  0%      21.90k ±  0%        ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=10                   1.731k ±  1%      1.735k ±  1%        ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=100                  3.924k ±  0%      3.925k ±  0%        ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.39k ±  0%      28.39k ±  0%        ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                 2.500k ±  0%      2.497k ±  1%        ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=100                11.27k ±  0%      11.25k ±  0%        ~ (p=0.065 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%      101.2k ±  0%        ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=10                   3.130k ±  2%      3.166k ±  4%        ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=100                  5.502k ±  1%      5.532k ±  0%        ~ (p=0.132 n=6)
ArrayDecode_Int32_1B/n=1000                 35.21k ±  0%      35.18k ±  1%        ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=10                   3.177k ±  1%      3.186k ±  1%        ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=100                  8.562k ±  0%      8.525k ±  0%        ~ (p=0.061 n=6)
ArrayDecode_Int32_2B/n=1000                 71.04k ±  0%      70.89k ±  1%        ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=10                 3.453k ±  1%      3.479k ±  1%        ~ (p=0.093 n=6)
ArrayDecode_Int32_Wide/n=100                12.10k ±  0%      12.11k ±  0%        ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.0k ±  0%   -0.46% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=10                   2.936k ±  1%      2.948k ±  2%        ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=100                  5.530k ±  0%      5.531k ±  0%        ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=1000                 34.62k ±  0%      34.54k ±  0%        ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=10                   3.350k ±  1%      3.354k ±  1%        ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=100                  8.721k ±  1%      8.705k ±  0%        ~ (p=0.193 n=6)
ArrayDecode_Int64_2B/n=1000                 73.38k ±  1%      73.47k ±  1%        ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                 4.300k ±  0%      4.301k ±  1%        ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.61k ±  0%      20.59k ±  0%        ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=1000               196.5k ±  0%      196.2k ±  0%        ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                    2.646k ±  0%      2.653k ±  1%        ~ (p=0.818 n=6)
ArrayDecode_Float32/n=100                   4.473k ±  1%      4.484k ±  1%        ~ (p=0.132 n=6)
ArrayDecode_Float32/n=1000                  26.31k ±  1%      26.30k ±  1%        ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                    2.748k ±  2%      2.762k ±  1%        ~ (p=0.485 n=6)
ArrayDecode_Float64/n=100                   4.805k ±  1%      4.801k ±  1%        ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                  29.06k ±  0%      29.05k ±  0%        ~ (p=0.699 n=6)
ArrayDecode_Bool/n=10                       2.934k ±  1%      2.955k ±  1%        ~ (p=0.180 n=6)
ArrayDecode_Bool/n=100                      6.837k ±  1%      6.838k ±  1%        ~ (p=1.000 n=6)
ArrayDecode_Bool/n=1000                     48.87k ±  1%      48.90k ±  1%        ~ (p=0.394 n=6)
ArrayDecode_String/n=10                     4.658k ±  2%      4.643k ±  1%        ~ (p=0.818 n=6)
ArrayDecode_String/n=100                    20.11k ±  0%      20.13k ±  0%        ~ (p=0.310 n=6)
ArrayDecode_String/n=1000                   183.4k ±  0%      183.2k ±  1%        ~ (p=0.818 n=6)
UnionMapEncode/long                         3.153k ±  6%      3.094k ±  9%        ~ (p=0.132 n=6)
UnionMapEncode/string                       2.712k ±  2%      2.723k ±  3%        ~ (p=0.818 n=6)
TypeConvertersDecode/hit                     574.1 ±  1%       580.0 ±  2%        ~ (p=0.132 n=6)
TypeConvertersDecode/miss                    429.0 ± 15%       429.0 ± 15%        ~ (p=0.931 n=6)
GenericDecodeWithConverter                  5.111k ±  1%      5.102k ±  0%        ~ (p=0.589 n=6)
NullableUnionConverterDecode/ptr            2.781k ±  1%      2.782k ±  0%        ~ (p=0.851 n=6)
NullableUnionConverterDecode/slice          2.716k ±  1%      2.703k ±  1%        ~ (p=0.589 n=6)
EmbeddedValDecode                           1.339k ±  2%      1.339k ±  0%        ~ (p=0.071 n=6)
EmbeddedPtrDecode                           1.353k ±  2%      1.373k ±  2%        ~ (p=0.589 n=6)
EmbeddedValEncode                           1.267k ±  4%      1.257k ±  2%        ~ (p=0.699 n=6)
EmbeddedPtrEncode                           1.236k ±  0%      1.262k ±  2%   +2.11% (p=0.002 n=6)
EnumArrayTextMarshalerEncode/10             5.103k ±  1%      5.114k ±  1%        ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100            36.92k ±  0%      36.93k ±  1%        ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000           358.6k ±  0%      358.9k ±  0%        ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=0                1.218k ±  1%      1.199k ±  3%        ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2                1.280k ±  3%      1.258k ±  4%        ~ (p=0.240 n=6)
EnumEncode/symbols=100/index=0              1.165k ±  3%      1.156k ±  5%        ~ (p=0.240 n=6)
EnumEncode/symbols=100/index=99             5.425k ±  1%      5.426k ±  1%        ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                 20.06k ±  4%      19.72k ±  3%        ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/100                174.1k ±  3%      173.8k ±  2%        ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000               2.164M ±  4%      2.125M ±  2%        ~ (p=0.310 n=6)
MapTextMarshalerEncode/10                   9.462k ±  4%      9.388k ±  1%        ~ (p=0.240 n=6)
MapTextMarshalerEncode/100                  69.11k ±  0%      69.31k ±  0%        ~ (p=0.132 n=6)
MapTextMarshalerEncode/1000                 756.5k ±  1%      755.7k ±  1%        ~ (p=0.589 n=6)
MapTimeKeyEncode/10                         12.04k ±  5%      12.24k ±  1%        ~ (p=0.180 n=6)
MapTimeKeyEncode/100                        94.85k ±  0%      94.71k ±  0%        ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                       948.0k ±  1%      946.9k ±  1%        ~ (p=0.699 n=6)
SuperheroDecode                             3.986k ±  1%      3.970k ±  1%        ~ (p=0.699 n=6)
SuperheroEncode                             3.281k ±  1%      3.269k ±  1%        ~ (p=0.037 n=6)
PartialSuperheroDecode                      1.696k ±  2%      1.716k ±  1%        ~ (p=0.818 n=6)
SuperheroGenericDecode                      41.21k ±  1%      41.06k ±  2%        ~ (p=0.699 n=6)
SuperheroReadNext                           15.41k ±  3%      18.02k ±  5%  +16.96% (p=0.002 n=6)
SuperheroGenericEncode                      30.50k ±  3%      30.68k ±  1%        ~ (p=0.310 n=6)
SuperheroWriteFlush                         2.861k ±  1%      2.859k ±  1%        ~ (p=0.310 n=6)
MapDecode/n=10                              42.13k ±  1%      42.07k ±  1%        ~ (p=0.818 n=6)
MapDecode/n=50                              180.9k ±  2%      182.4k ±  2%        ~ (p=0.093 n=6)
MapDecode/n=200                             812.5k ±  0%      810.7k ±  0%        ~ (p=0.240 n=6)
MapGenericDecode/n=10                       126.8k ±  2%      126.5k ±  1%        ~ (p=0.699 n=6)
MapGenericDecode/n=50                       574.6k ±  1%      571.8k ±  1%        ~ (p=0.818 n=6)
MapGenericDecode/n=200                      2.366M ±  1%      2.348M ±  1%        ~ (p=0.065 n=6)
DecodeSlabSize/128                          70.07k ±  1%      70.60k ±  1%        ~ (p=0.180 n=6)
DecodeSlabSize/512                          65.70k ±  0%      65.90k ±  0%        ~ (p=0.394 n=6)
DecodeSlabSize/1024                         65.26k ±  0%      65.51k ±  0%        ~ (p=0.132 n=6)
DecodeSlabSize/4096                         64.97k ±  0%      64.92k ±  0%        ~ (p=0.699 n=6)
EncodeWriteBufSize/128                      49.98k ±  1%      49.99k ±  0%        ~ (p=0.937 n=6)
EncodeWriteBufSize/512                      49.58k ±  0%      49.57k ±  0%        ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                     49.56k ±  0%      49.57k ±  0%        ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                     49.51k ±  0%      49.51k ±  0%        ~ (p=1.000 n=6)
DecodeReadBufSize/128                       78.15k ±  0%      78.18k ±  0%        ~ (p=0.937 n=6)
DecodeReadBufSize/512                       70.02k ±  1%      69.85k ±  1%        ~ (p=0.589 n=6)
DecodeReadBufSize/1024                      68.37k ±  1%      68.50k ±  0%        ~ (p=0.394 n=6)
DecodeReadBufSize/4096                      68.28k ±  1%      68.23k ±  0%        ~ (p=1.000 n=6)
NullableUnionPtrDecode                       980.4 ±  1%       980.0 ±  1%        ~ (p=0.459 n=6)
NullableUnionSliceDecode                    1.109k ±  2%      1.133k ±  2%        ~ (p=0.017 n=6)
SkipUnionRecordDecode                       1.641k ±  1%      1.746k ±  1%   +6.43% (p=0.002 n=6)
SkipRecursiveUnionDecode                    5.222k ±  0%      5.923k ±  1%  +13.43% (p=0.002 n=6)
RecursiveRecordDecode                       75.36k ±  1%      76.89k ±  2%   +2.02% (p=0.009 n=6)
RecursiveArrayDecode                        244.2k ±  1%      245.0k ±  1%        ~ (p=0.180 n=6)
ResolvedRecordDecode                        1.871k ±  1%      1.883k ±  1%        ~ (p=0.225 n=6)
RecursiveReadNext                           2.532M ±  7%      2.777M ±  6%        ~ (p=0.015 n=6)
LargeBlockDecode/long_array                 2.598M ±  0%      2.602M ±  0%        ~ (p=0.310 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%        ~ (p=0.180 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%      83.31M ±  0%        ~ (p=0.699 n=6)
LargeBlockDecode/map                        85.76M ±  0%      85.72M ±  0%        ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2                85.32k ±  2%      84.91k ±  1%        ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32               88.61k ±  1%      88.76k ±  1%        ~ (p=0.485 n=6)
UnionGenericDecode                          16.84k ±  1%      16.75k ±  1%        ~ (p=0.310 n=6)
UnionGenericEncode                          10.23k ±  3%      10.27k ±  2%        ~ (p=0.818 n=6)
UnionMapStructDecode                        13.58k ±  2%      13.63k ±  2%        ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered        3.928k ±  1%      3.901k ±  2%        ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered      12.60k ±  2%      12.65k ±  1%        ~ (p=0.699 n=6)
CodecBuildDisableCaching                    50.35k ±  2%      49.82k ±  2%        ~ (p=0.093 n=6)
SchemaParse                                 543.7k ±  1%      585.5k ±  1%   +7.68% (p=0.002 n=6)
geomean                                     19.80k            19.89k         +0.46%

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
ArrayDecode_Int32_1B/n=1000                845.5 ±  0%       845.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                877.0 ±  0%       876.0 ±  0%       ~ (p=0.448 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              899.5 ±  0%       898.0 ±  0%       ~ (p=0.139 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                882.5 ±  0%       881.0 ±  0%       ~ (p=0.022 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                949.0 ±  1%       951.0 ±  1%       ~ (p=0.727 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.082Ki ±  1%     1.079Ki ±  1%       ~ (p=0.242 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 842.0 ±  0%       842.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 885.5 ±  0%       884.5 ±  0%       ~ (p=0.424 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.827Ki ±  0%     9.827Ki ±  0%       ~ (p=0.636 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.384Ki ±  0%     4.387Ki ±  0%       ~ (p=0.732 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       647.0 ±  0%       ~ (p=0.636 n=6)
MapTextUnmarshalerDecode/100             4.889Ki ±  0%     4.885Ki ±  0%       ~ (p=0.556 n=6)
MapTextUnmarshalerDecode/1000            96.81Ki ±  0%     96.89Ki ±  0%       ~ (p=0.740 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.97Ki ±  0%     15.97Ki ±  2%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.526Ki ±  0%     2.525Ki ±  0%       ~ (p=0.450 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  0%     34.47Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            52.00 ±  2%       52.50 ±  1%       ~ (p=0.545 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.016Ki ±  0%     2.020Ki ±  0%       ~ (p=0.195 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.745Ki ±  0%     2.746Ki ±  0%       ~ (p=0.411 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.918 n=6)
MapDecode/n=200                          54.61Ki ±  0%     54.61Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.781Ki ±  0%     7.781Ki ±  0%       ~ (p=0.719 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.15Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.870 n=6)
DecodeSlabSize/128                       3.200Ki ±  0%     3.202Ki ±  0%       ~ (p=0.082 n=6)
DecodeSlabSize/512                       2.699Ki ±  0%     2.700Ki ±  0%       ~ (p=0.297 n=6)
DecodeSlabSize/1024                      2.633Ki ±  0%     2.633Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                      2.633Ki ±  0%     2.630Ki ±  0%       ~ (p=0.922 n=6)
EncodeWriteBufSize/128                     88.50 ±  6%       88.00 ±  5%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     71.50 ±  3%       72.00 ±  3%       ~ (p=0.753 n=6)
EncodeWriteBufSize/1024                    67.50 ±  2%       68.00 ±  4%       ~ (p=0.301 n=6)
EncodeWriteBufSize/4096                    17.50 ±  3%       17.50 ±  3%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.155Ki ±  0%     4.154Ki ±  0%       ~ (p=0.775 n=6)
DecodeReadBufSize/512                    3.983Ki ±  0%     3.982Ki ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/1024                   4.388Ki ±  0%     4.387Ki ±  0%       ~ (p=0.396 n=6)
DecodeReadBufSize/4096                   7.357Ki ±  0%     7.355Ki ±  0%       ~ (p=0.149 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       3.000 ±  0%       ~ (p=0.455 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.734 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.913 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.935 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2             8.070Ki ±  1%     8.049Ki ±  1%       ~ (p=0.331 n=6)
UnionConverterEncoderBuild/32            8.233Ki ±  1%     8.235Ki ±  1%       ~ (p=0.699 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=0.182 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       114.0 ±  1%       113.0 ±  1%       ~ (p=0.242 n=6)
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.783Ki ±  0%     3.783Ki ±  0%       ~ (p=0.968 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.920 n=6)
geomean                                                ²                  +0.00%               ²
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
MapDecode/n=10                            56.00 ± 2%      56.00 ± 2%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             52.50 ± 3%      52.00 ± 8%       ~ (p=0.935 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.5 ± 0%      202.5 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.510M ± 1%       1.508M ± 0%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        103.7k ± 1%       104.0k ± 2%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       68.80k ± 4%       67.58k ± 2%       ~ (p=0.093 n=6)
geomean                               220.9k            219.7k       -0.55%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 63%   168.2Ki ± 63%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    35.07Ki ±  5%   35.15Ki ±  5%       ~ (p=0.957 n=6)
ZstdEncodeDecodeHighEntropyLong   36.47Ki ±  1%   36.38Ki ±  8%       ~ (p=0.292 n=6)
geomean                           59.93Ki         59.92Ki        -0.01%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     5.000 ± 60%   5.000 ± 60%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           3.107         3.107        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.3k ± 0%       853.1k ± 0%       ~ (p=0.394 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.974 n=6)
Crc64/1KB              13.39k ± 0%       13.40k ± 0%       ~ (p=0.167 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
Sum/LittleEndian       53.35k ± 0%       53.34k ± 0%       ~ (p=0.777 n=6)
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
