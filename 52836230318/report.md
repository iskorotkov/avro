## Benchmark report

**Changes over 4%: 1 worse, 0 better**

| Benchmark | Metric | Change |
|---|---|--:|
| `EnumEncode/symbols=100/index=0` | instructions/op | +7.17% |

`ddf0165` (base) vs `d8028bb` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │               head.txt                │
                                       │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10                   1.671k ±  1%      1.686k ±  5%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100                  3.277k ±  1%      3.269k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                 21.91k ±  0%      21.91k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=10                   1.742k ±  1%      1.737k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                  3.923k ±  0%      3.922k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000                 28.40k ±  0%      28.40k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.060k ±  1%      2.050k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int32_Wide/n=100                7.044k ±  0%      7.033k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=1000               59.41k ±  0%      59.60k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=10                   1.676k ±  1%      1.730k ±  3%  +3.23% (p=0.009 n=6)
ArrayEncode_Int64_1B/n=100                  3.268k ±  0%      3.272k ±  2%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%      21.89k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10                   1.740k ±  1%      1.728k ±  1%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=100                  3.923k ±  0%      3.921k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000                 28.34k ±  0%      28.32k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10                 2.496k ±  1%      2.499k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%      11.27k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%      101.1k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_1B/n=10                   3.148k ±  2%      3.105k ±  3%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=100                  5.526k ±  1%      5.525k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000                 35.20k ±  0%      35.14k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10                   3.219k ±  2%      3.198k ±  2%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                  8.516k ±  1%      8.555k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=1000                 71.03k ±  0%      70.93k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                 3.482k ±  1%      3.474k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=100                12.13k ±  0%      12.14k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  0%      111.4k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                   2.927k ±  1%      2.927k ±  2%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                  5.521k ±  1%      5.511k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=1000                 34.66k ±  0%      34.58k ±  0%  -0.26% (p=0.009 n=6)
ArrayDecode_Int64_2B/n=10                   3.352k ±  1%      3.353k ±  2%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=100                  8.709k ±  1%      8.719k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000                 73.36k ±  0%      73.27k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10                 4.296k ±  1%      4.294k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%      20.57k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%      195.9k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=10                    2.657k ±  1%      2.664k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                   4.460k ±  1%      4.471k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                  26.37k ±  1%      26.26k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=10                    2.749k ±  2%      2.760k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100                   4.827k ±  1%      4.790k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=1000                  29.03k ±  1%      28.96k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=10                       2.925k ±  2%      2.940k ±  2%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=100                      6.837k ±  1%      6.835k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=1000                     48.90k ±  0%      48.85k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                     4.662k ±  1%      4.675k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=100                    20.20k ±  1%      20.06k ±  1%       ~ (p=0.041 n=6)
ArrayDecode_String/n=1000                   183.2k ±  1%      183.4k ±  2%       ~ (p=0.818 n=6)
UnionMapEncode/long                         3.104k ±  4%      3.110k ± 20%       ~ (p=0.937 n=6)
UnionMapEncode/string                       2.734k ±  5%      2.711k ± 10%       ~ (p=1.000 n=6)
TypeConvertersDecode/hit                     572.7 ±  1%       573.4 ±  1%       ~ (p=0.784 n=6)
TypeConvertersDecode/miss                    429.1 ± 15%       429.1 ±  0%       ~ (p=1.000 n=6)
GenericDecodeWithConverter                  5.126k ±  2%      5.127k ±  1%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/ptr            2.790k ±  4%      2.792k ±  1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice          2.717k ±  3%      2.720k ±  1%       ~ (p=0.818 n=6)
EmbeddedValDecode                           1.358k ±  1%      1.344k ±  4%       ~ (p=0.818 n=6)
EmbeddedPtrDecode                           1.352k ±  2%      1.351k ±  2%       ~ (p=0.418 n=6)
EmbeddedValEncode                           1.259k ±  6%      1.247k ±  4%       ~ (p=0.589 n=6)
EmbeddedPtrEncode                           1.241k ±  2%      1.259k ±  2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10             5.138k ±  2%      5.103k ±  3%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%      36.94k ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000           358.7k ±  0%      358.7k ±  0%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=0                1.204k ±  6%      1.223k ±  7%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=2                1.231k ±  5%      1.301k ±  6%       ~ (p=0.093 n=6)
EnumEncode/symbols=100/index=0              1.145k ±  2%      1.227k ±  6%  +7.17% (p=0.009 n=6)
EnumEncode/symbols=100/index=99             5.429k ±  0%      5.438k ±  2%       ~ (p=0.132 n=6)
MapTextUnmarshalerDecode/10                 20.11k ±  1%      20.20k ±  2%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100                173.8k ±  1%      174.2k ±  1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/1000               2.171M ±  1%      2.172M ±  1%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                   9.470k ±  2%      9.357k ±  1%       ~ (p=0.093 n=6)
MapTextMarshalerEncode/100                  69.06k ±  1%      69.18k ±  0%       ~ (p=0.093 n=6)
MapTextMarshalerEncode/1000                 757.7k ±  0%      759.1k ±  0%       ~ (p=0.485 n=6)
MapTimeKeyEncode/10                         12.03k ±  3%      12.10k ±  5%       ~ (p=0.310 n=6)
MapTimeKeyEncode/100                        94.81k ±  0%      94.82k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                       946.6k ±  0%      948.1k ±  0%       ~ (p=0.589 n=6)
SuperheroDecode                             3.969k ±  2%      3.970k ±  1%       ~ (p=0.589 n=6)
SuperheroEncode                             3.278k ±  1%      3.280k ±  1%       ~ (p=0.818 n=6)
PartialSuperheroDecode                      1.711k ±  1%      1.700k ±  1%       ~ (p=1.000 n=6)
SuperheroGenericDecode                      41.60k ±  1%      41.29k ±  3%       ~ (p=0.310 n=6)
SuperheroReadNext                           15.83k ±  5%      15.93k ±  3%       ~ (p=0.937 n=6)
SuperheroGenericEncode                      30.59k ±  1%      30.69k ±  1%       ~ (p=0.485 n=6)
SuperheroWriteFlush                         2.858k ±  1%      2.858k ±  1%       ~ (p=0.909 n=6)
MapDecode/n=10                              42.32k ±  1%      42.10k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=50                              181.6k ±  1%      182.2k ±  1%       ~ (p=0.818 n=6)
MapDecode/n=200                             812.1k ±  1%      812.2k ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                       127.2k ±  2%      128.1k ±  1%       ~ (p=0.699 n=6)
MapGenericDecode/n=50                       575.3k ±  1%      572.3k ±  2%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                      2.358M ±  1%      2.368M ±  2%       ~ (p=0.485 n=6)
DecodeSlabSize/128                          70.47k ±  0%      70.77k ±  1%       ~ (p=0.180 n=6)
DecodeSlabSize/512                          66.06k ±  0%      66.03k ±  1%       ~ (p=0.699 n=6)
DecodeSlabSize/1024                         65.44k ±  1%      65.46k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                         64.88k ±  0%      64.90k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/128                      50.05k ±  1%      49.99k ±  0%       ~ (p=0.180 n=6)
EncodeWriteBufSize/512                      49.57k ±  0%      49.59k ±  0%       ~ (p=0.041 n=6)
EncodeWriteBufSize/1024                     49.56k ±  0%      49.57k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                     49.53k ±  0%      49.53k ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/128                       78.02k ±  1%      78.17k ±  1%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                       69.97k ±  0%      69.92k ±  1%       ~ (p=0.818 n=6)
DecodeReadBufSize/1024                      68.68k ±  1%      68.53k ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/4096                      68.50k ±  1%      68.46k ±  1%       ~ (p=0.485 n=6)
NullableUnionPtrDecode                       979.9 ±  1%       992.4 ±  2%       ~ (p=0.219 n=6)
NullableUnionSliceDecode                    1.121k ±  2%      1.132k ±  2%       ~ (p=0.937 n=6)
SkipUnionRecordDecode                       1.620k ±  1%      1.623k ±  1%       ~ (p=1.000 n=6)
SkipRecursiveUnionDecode                    5.222k ±  0%      5.223k ±  0%       ~ (p=0.556 n=6)
RecursiveRecordDecode                       75.28k ±  2%      75.85k ±  1%       ~ (p=0.699 n=6)
RecursiveArrayDecode                        244.2k ±  2%      244.2k ±  1%       ~ (p=1.000 n=6)
ResolvedRecordDecode                        1.883k ±  1%      1.884k ±  1%       ~ (p=1.000 n=6)
RecursiveReadNext                           2.458M ±  5%      2.503M ± 11%       ~ (p=0.310 n=6)
LargeBlockDecode/long_array                 2.602M ±  0%      2.600M ±  0%       ~ (p=0.818 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.485 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%      83.34M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                        85.77M ±  0%      85.68M ±  0%       ~ (p=0.093 n=6)
UnionConverterEncoderBuild/2                85.56k ±  2%      84.38k ±  2%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32               88.76k ±  1%      88.97k ±  1%       ~ (p=0.937 n=6)
UnionGenericDecode                          16.86k ±  2%      16.83k ±  1%       ~ (p=1.000 n=6)
UnionGenericEncode                          10.25k ±  5%      10.32k ±  3%       ~ (p=0.240 n=6)
UnionMapStructDecode                        13.53k ±  1%      13.71k ±  2%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered        3.934k ±  1%      3.947k ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered      12.66k ±  1%      12.71k ±  1%       ~ (p=0.699 n=6)
CodecBuildDisableCaching                    50.67k ±  2%      50.62k ±  3%       ~ (p=0.589 n=6)
SchemaParse                                 539.9k ±  2%      546.6k ±  2%       ~ (p=0.026 n=6)
geomean                                     19.80k            19.84k        +0.17%

                                       │    base.txt     │                head.txt                │
                                       │      B/op       │      B/op       vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                847.0 ±  0%       847.0 ±   0%       ~ (p=0.991 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                878.0 ±  0%       878.5 ±   0%       ~ (p=0.727 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              902.5 ±  0%       903.5 ±   0%       ~ (p=0.281 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                885.0 ±  0%       885.0 ±   0%       ~ (p=0.738 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                955.5 ±  1%       956.5 ±   0%       ~ (p=0.307 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.087Ki ±  1%     1.085Ki ±   0%       ~ (p=0.556 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 844.5 ±  0%       843.0 ±   0%       ~ (p=0.145 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 885.5 ±  1%       884.5 ±   0%       ~ (p=0.418 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±   0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±   0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±   0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.844Ki ±  0%     9.827Ki ±   0%       ~ (p=0.457 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ± 200%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±   0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±   0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±   0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       416.0 ±   0%       ~ (p=0.567 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  4%       24.00 ±   8%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/slice         53.00 ±  2%       53.00 ±   0%       ~ (p=1.000 n=6)
EmbeddedValDecode                          6.000 ± 17%       6.000 ±  17%       ~ (p=1.000 n=6)
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ±  17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±   0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±   0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            74.00 ±  1%       73.00 ±   1%       ~ (p=0.567 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±   0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.393Ki ±  0%     4.393Ki ±   0%       ~ (p=0.636 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±   0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±   0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±   0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±   0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.5 ±  0%       648.5 ±   0%       ~ (p=0.335 n=6)
MapTextUnmarshalerDecode/100             4.880Ki ±  0%     4.887Ki ±   0%       ~ (p=0.619 n=6)
MapTextUnmarshalerDecode/1000            96.70Ki ±  0%     96.70Ki ±   0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±   0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±   0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  0%     16.36Ki ±   2%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±   0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.531Ki ±   0%       ~ (p=0.721 n=6)
MapTimeKeyEncode/1000                    35.04Ki ±  2%     35.04Ki ±   2%       ~ (p=1.000 n=6)
SuperheroDecode                            53.50 ±  3%       53.00 ±   2%       ~ (p=0.494 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±   0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 10%       11.00 ±   9%       ~ (p=0.242 n=6)
SuperheroGenericDecode                   2.022Ki ±  0%     2.023Ki ±   0%       ~ (p=0.784 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±   0%       ~ (p=0.719 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±   0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±   0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.749Ki ±  0%     2.750Ki ±   0%       ~ (p=0.716 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±   0%       ~ (p=1.000 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±   0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                    7.789Ki ±  0%     7.789Ki ±   0%       ~ (p=0.706 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±   0%       ~ (p=0.394 n=6)
MapGenericDecode/n=200                   149.3Ki ±  0%     149.5Ki ±   0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.207Ki ±  0%     3.206Ki ±   0%       ~ (p=0.682 n=6)
DecodeSlabSize/512                       2.705Ki ±  0%     2.706Ki ±   0%       ~ (p=0.959 n=6)
DecodeSlabSize/1024                      2.636Ki ±  0%     2.637Ki ±   0%       ~ (p=0.361 n=6)
DecodeSlabSize/4096                      2.640Ki ±  0%     2.636Ki ±   0%       ~ (p=0.968 n=6)
EncodeWriteBufSize/128                     96.50 ±  6%       91.50 ±   4%       ~ (p=0.102 n=6)
EncodeWriteBufSize/512                     73.00 ±  1%       73.00 ±   5%       ~ (p=0.636 n=6)
EncodeWriteBufSize/1024                    69.00 ±  3%       69.00 ±  19%       ~ (p=0.810 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       18.00 ±   6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.157Ki ±  0%     4.159Ki ±   0%       ~ (p=0.420 n=6)
DecodeReadBufSize/512                    3.986Ki ±  0%     3.986Ki ±   0%       ~ (p=0.803 n=6)
DecodeReadBufSize/1024                   4.390Ki ±  0%     4.391Ki ±   0%       ~ (p=0.284 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.360Ki ±   0%       ~ (p=0.260 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±   0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±   0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±   0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±   0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±   0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±   0%       ~ (p=0.846 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ±  25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±   0%       ~ (p=0.558 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±   0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±   0%       ~ (p=0.437 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±   0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±   0%       ~ (p=0.758 n=6)
UnionConverterEncoderBuild/2             8.046Ki ±  1%     8.078Ki ±   0%       ~ (p=0.093 n=6)
UnionConverterEncoderBuild/32            8.250Ki ±  1%     8.237Ki ±   1%       ~ (p=0.483 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±   0%       ~ (p=1.000 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±   0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±   0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±   0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     901.0 ±  0%       901.0 ±   0%       ~ (p=0.636 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.786Ki ±   0%       ~ (p=0.188 n=6)
SchemaParse                              39.95Ki ±  0%     39.93Ki ±   0%       ~ (p=0.931 n=6)
geomean                                                ²                   +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt               │
                                       │   allocs/op   │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            57.00 ± 0%      57.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.041k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 33%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ± 4%      52.50 ±  5%       ~ (p=0.437 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.758 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             203.0 ± 0%      202.5 ±  0%       ~ (p=0.545 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                 +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.504M ± 0%       1.511M ± 1%       ~ (p=0.065 n=6)
ZstdEncodeDecodeLowEntropyLong        104.9k ± 2%       104.5k ± 2%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       66.83k ± 3%       67.58k ± 3%       ~ (p=0.589 n=6)
geomean                               219.3k            220.1k       +0.38%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 63%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    37.41Ki ± 7%   37.20Ki ±  4%       ~ (p=0.459 n=6)
ZstdEncodeDecodeHighEntropyLong   36.82Ki ± 2%   36.61Ki ±  1%       ~ (p=0.180 n=6)
geomean                           61.42Ki        61.19Ki        -0.38%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     5.000 ± 0%   5.000 ± 60%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           3.107        3.107        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=0.240 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.485 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.699 n=6)
Sum/BigEndian          53.36k ± 0%       53.37k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.394 n=6)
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
