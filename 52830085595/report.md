## Benchmark report

**No change over 3%**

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
ArrayEncode_Int32_1B/n=10                   1.684k ±  1%      1.665k ±  2%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=100                  3.280k ±  1%      3.276k ±  0%       ~ (p=0.260 n=6)
ArrayEncode_Int32_1B/n=1000                 21.87k ±  0%      21.90k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=10                   1.752k ±  2%      1.733k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=100                  3.932k ±  1%      3.931k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000                 28.34k ±  0%      28.39k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.057k ±  1%      2.054k ±  1%       ~ (p=0.372 n=6)
ArrayEncode_Int32_Wide/n=100                7.045k ±  0%      7.031k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=1000               59.40k ±  0%      59.49k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=10                   1.703k ±  2%      1.719k ±  4%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=100                  3.267k ±  2%      3.261k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000                 21.92k ±  0%      21.91k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                   1.740k ±  1%      1.730k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                  3.924k ±  0%      3.923k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%      28.38k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=10                 2.497k ±  0%      2.496k ±  0%       ~ (p=0.974 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%      11.24k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%      101.1k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                   3.074k ±  2%      3.129k ±  3%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=100                  5.489k ±  1%      5.515k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=1000                 35.22k ±  1%      35.18k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=10                   3.167k ±  1%      3.166k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                  8.553k ±  1%      8.553k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=1000                 71.09k ±  1%      71.08k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                 3.465k ±  1%      3.462k ±  0%       ~ (p=0.974 n=6)
ArrayDecode_Int32_Wide/n=100                12.09k ±  0%      12.12k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.4k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10                   2.941k ±  0%      2.926k ±  1%       ~ (p=0.045 n=6)
ArrayDecode_Int64_1B/n=100                  5.529k ±  1%      5.525k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000                 34.63k ±  1%      34.67k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=10                   3.356k ±  1%      3.358k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=100                  8.712k ±  0%      8.715k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000                 73.39k ±  0%      73.38k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10                 4.296k ±  0%      4.287k ±  1%       ~ (p=0.331 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%      20.60k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%      196.4k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                    2.650k ±  1%      2.658k ±  2%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=100                   4.483k ±  1%      4.481k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=1000                  26.32k ±  1%      26.38k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                    2.758k ±  1%      2.758k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=100                   4.795k ±  1%      4.801k ±  1%       ~ (p=0.255 n=6)
ArrayDecode_Float64/n=1000                  29.04k ±  1%      29.03k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=10                       2.922k ±  1%      2.927k ±  2%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=100                      6.815k ±  1%      6.817k ±  2%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                     48.75k ±  0%      48.93k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_String/n=10                     4.671k ±  1%      4.650k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=100                    20.13k ±  1%      20.13k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                   182.7k ±  0%      183.2k ±  1%       ~ (p=0.589 n=6)
UnionMapEncode/long                         2.915k ±  6%      3.031k ±  6%       ~ (p=0.240 n=6)
UnionMapEncode/string                       2.611k ± 10%      2.664k ±  4%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                     572.1 ±  2%       573.7 ±  1%       ~ (p=1.000 n=6)
TypeConvertersDecode/miss                    429.0 ±  0%       428.9 ±  0%       ~ (p=0.236 n=6)
GenericDecodeWithConverter                  5.093k ±  1%      5.105k ±  2%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr            2.773k ±  1%      2.774k ±  1%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/slice          2.711k ±  2%      2.704k ±  0%       ~ (p=0.180 n=6)
EmbeddedValDecode                           1.337k ±  2%      1.338k ±  2%       ~ (p=0.219 n=6)
EmbeddedPtrDecode                           1.360k ±  1%      1.348k ±  2%       ~ (p=0.485 n=6)
EmbeddedValEncode                           1.234k ±  8%      1.255k ±  2%       ~ (p=0.784 n=6)
EmbeddedPtrEncode                           1.258k ±  8%      1.258k ±  2%       ~ (p=0.784 n=6)
EnumArrayTextMarshalerEncode/10             5.111k ±  4%      5.090k ±  2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100            36.92k ±  0%      36.91k ±  0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000           358.6k ±  0%      358.6k ±  0%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=0                1.186k ±  5%      1.197k ±  4%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2                1.243k ±  7%      1.255k ±  5%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0              1.164k ±  6%      1.162k ±  5%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=99             5.419k ±  1%      5.418k ±  1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10                 19.96k ±  1%      19.93k ±  4%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100                173.8k ±  2%      173.6k ±  5%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/1000               2.087M ±  4%      2.131M ±  3%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/10                   9.364k ±  1%      9.356k ±  2%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/100                  69.03k ±  0%      69.19k ±  0%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/1000                 756.6k ±  0%      756.4k ±  0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                         12.03k ±  1%      12.10k ±  3%       ~ (p=0.240 n=6)
MapTimeKeyEncode/100                        94.65k ±  0%      94.77k ±  0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/1000                       946.8k ±  0%      946.1k ±  0%       ~ (p=0.818 n=6)
SuperheroDecode                             3.943k ±  1%      3.949k ±  0%       ~ (p=0.589 n=6)
SuperheroEncode                             3.257k ±  1%      3.255k ±  1%       ~ (p=0.818 n=6)
PartialSuperheroDecode                      1.693k ±  1%      1.718k ±  2%       ~ (p=0.104 n=6)
SuperheroGenericDecode                      41.22k ±  1%      40.78k ±  2%       ~ (p=0.065 n=6)
SuperheroReadNext                           15.51k ±  3%      15.58k ± 14%       ~ (p=0.589 n=6)
SuperheroGenericEncode                      30.43k ±  1%      30.49k ±  1%       ~ (p=0.589 n=6)
SuperheroWriteFlush                         2.842k ±  1%      2.834k ±  1%       ~ (p=0.394 n=6)
MapDecode/n=10                              41.96k ±  1%      41.86k ±  1%       ~ (p=0.699 n=6)
MapDecode/n=50                              182.6k ±  1%      181.1k ±  1%       ~ (p=0.310 n=6)
MapDecode/n=200                             811.5k ±  1%      814.0k ±  1%       ~ (p=0.310 n=6)
MapGenericDecode/n=10                       126.4k ±  2%      125.4k ±  1%       ~ (p=0.310 n=6)
MapGenericDecode/n=50                       573.5k ±  1%      573.6k ±  1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                      2.361M ±  1%      2.356M ±  1%       ~ (p=0.589 n=6)
DecodeSlabSize/128                          70.28k ±  1%      70.05k ±  0%       ~ (p=0.394 n=6)
DecodeSlabSize/512                          65.64k ±  0%      65.71k ±  1%       ~ (p=0.589 n=6)
DecodeSlabSize/1024                         65.20k ±  1%      65.04k ±  0%  -0.26% (p=0.004 n=6)
DecodeSlabSize/4096                         64.98k ±  0%      64.63k ±  1%       ~ (p=0.065 n=6)
EncodeWriteBufSize/128                      49.88k ±  0%      49.86k ±  0%       ~ (p=0.180 n=6)
EncodeWriteBufSize/512                      49.50k ±  0%      49.49k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                     49.49k ±  0%      49.47k ±  0%       ~ (p=0.132 n=6)
EncodeWriteBufSize/4096                     49.45k ±  0%      49.45k ±  0%       ~ (p=0.937 n=6)
DecodeReadBufSize/128                       77.81k ±  1%      77.71k ±  1%       ~ (p=0.699 n=6)
DecodeReadBufSize/512                       69.76k ±  0%      69.68k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/1024                      68.23k ±  1%      68.55k ±  1%       ~ (p=0.310 n=6)
DecodeReadBufSize/4096                      68.07k ±  1%      68.07k ±  1%       ~ (p=0.818 n=6)
NullableUnionPtrDecode                       991.6 ±  3%       991.7 ±  2%       ~ (p=0.784 n=6)
NullableUnionSliceDecode                    1.132k ±  3%      1.132k ±  2%       ~ (p=0.485 n=6)
SkipUnionRecordDecode                       1.640k ±  1%      1.639k ±  1%       ~ (p=0.729 n=6)
SkipRecursiveUnionDecode                    5.214k ±  0%      5.218k ±  0%       ~ (p=0.699 n=6)
RecursiveRecordDecode                       75.61k ±  1%      75.42k ±  1%       ~ (p=0.310 n=6)
RecursiveArrayDecode                        243.5k ±  0%      243.5k ±  0%       ~ (p=0.485 n=6)
ResolvedRecordDecode                        1.882k ±  1%      1.883k ±  1%       ~ (p=0.162 n=6)
RecursiveReadNext                           2.512M ±  6%      2.537M ± 12%       ~ (p=0.240 n=6)
LargeBlockDecode/long_array                 2.598M ±  0%      2.597M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.041 n=6)
LargeBlockDecode/generic_array              83.33M ±  0%      83.35M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                        85.71M ±  0%      85.71M ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2                86.40k ±  1%      85.18k ±  3%       ~ (p=0.180 n=6)
UnionConverterEncoderBuild/32               86.61k ±  2%      86.02k ±  1%       ~ (p=0.240 n=6)
UnionGenericDecode                          16.71k ±  1%      16.62k ±  1%       ~ (p=0.589 n=6)
UnionGenericEncode                          10.27k ±  2%      10.19k ±  1%       ~ (p=0.394 n=6)
UnionMapStructDecode                        13.63k ±  2%      13.50k ±  2%       ~ (p=0.132 n=6)
UnionResolvedStructDecode/registered        3.896k ±  1%      3.876k ±  1%       ~ (p=0.026 n=6)
UnionResolvedStructDecode/unregistered      12.74k ±  1%      12.60k ±  1%       ~ (p=0.041 n=6)
CodecBuildDisableCaching                    50.86k ±  2%      50.43k ±  3%       ~ (p=0.240 n=6)
SchemaParse                                 539.8k ±  2%      541.2k ±  2%       ~ (p=0.699 n=6)
geomean                                     19.75k            19.76k        +0.03%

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
ArrayDecode_Int32_1B/n=1000                840.0 ±  0%       840.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                866.5 ±  0%       867.0 ±  0%       ~ (p=0.697 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              886.5 ±  0%       886.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                873.0 ±  0%       872.5 ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                930.5 ±  0%       930.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.039Ki ±  0%     1.038Ki ±  1%       ~ (p=0.288 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 838.0 ±  0%       837.0 ±  0%       ~ (p=0.567 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 871.0 ±  0%       871.5 ±  1%       ~ (p=0.621 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    822.0 ±  0%       822.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.700Ki ±  0%     9.712Ki ±  0%       ~ (p=0.935 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ± 50%       ~ (p=0.455 n=6)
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
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.372Ki ±  0%     4.372Ki ±  1%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       646.5 ±  0%       ~ (p=0.695 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.883Ki ±  0%       ~ (p=0.513 n=6)
MapTextUnmarshalerDecode/1000            96.76Ki ±  0%     96.87Ki ±  0%       ~ (p=0.740 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.82Ki ±  1%     15.82Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.516Ki ±  0%     2.516Ki ±  0%       ~ (p=0.545 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±  2%     32.11Ki ±  2%       ~ (p=0.567 n=6)
SuperheroDecode                            52.00 ±  2%       52.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.016Ki ±  0%     2.012Ki ±  0%       ~ (p=0.165 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.626Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.744Ki ±  0%     2.745Ki ±  0%       ~ (p=0.662 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=1.000 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.66Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.780Ki ±  0%     7.775Ki ±  0%       ~ (p=0.604 n=6)
MapGenericDecode/n=50                    34.08Ki ±  0%     34.14Ki ±  0%       ~ (p=0.468 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.189Ki ±  0%     3.190Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                       2.688Ki ±  0%     2.689Ki ±  0%       ~ (p=0.859 n=6)
DecodeSlabSize/1024                      2.621Ki ±  0%     2.621Ki ±  0%       ~ (p=0.238 n=6)
DecodeSlabSize/4096                      2.629Ki ±  0%     2.630Ki ±  1%       ~ (p=0.848 n=6)
EncodeWriteBufSize/128                     76.00 ±  4%       75.50 ±  1%       ~ (p=0.708 n=6)
EncodeWriteBufSize/512                     61.00 ±  3%       60.50 ±  4%       ~ (p=0.621 n=6)
EncodeWriteBufSize/1024                    57.00 ±  2%       57.00 ±  4%       ~ (p=0.801 n=6)
EncodeWriteBufSize/4096                    15.00 ±  0%       15.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                    4.143Ki ±  0%     4.141Ki ±  0%       ~ (p=0.513 n=6)
DecodeReadBufSize/512                    3.973Ki ±  0%     3.972Ki ±  0%       ~ (p=0.372 n=6)
DecodeReadBufSize/1024                   4.377Ki ±  0%     4.377Ki ±  0%       ~ (p=0.764 n=6)
DecodeReadBufSize/4096                   7.346Ki ±  0%     7.346Ki ±  0%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 50%       3.000 ± 33%       ~ (p=0.242 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.44Ki ±  0%       ~ (p=0.556 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.197 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.184 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.042Ki ±  0%     8.044Ki ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32            8.231Ki ±  0%     8.199Ki ±  1%       ~ (p=0.013 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  4%       26.00 ±  4%       ~ (p=0.567 n=6)
UnionMapStructDecode                       917.0 ±  0%       917.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     900.5 ±  0%       900.0 ±  0%       ~ (p=0.494 n=6)
CodecBuildDisableCaching                 3.782Ki ±  0%     3.781Ki ±  0%       ~ (p=0.145 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.504 n=6)
geomean                                                ²                  +0.33%               ²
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
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 2%      56.00 ±  0%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ± 0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ± 0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ± 0%      9.000 ± 11%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                    8.000 ± 0%      8.000 ± 12%       ~ (p=0.455 n=6)
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 3%      53.50 ±  3%       ~ (p=0.184 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      201.5 ±  0%       ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32             203.0 ± 0%      202.0 ±  0%       ~ (p=0.061 n=6)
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
DeflateEncode                         1.507M ± 1%       1.509M ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 1%       104.9k ± 1%       ~ (p=0.180 n=6)
ZstdEncodeDecodeHighEntropyLong       67.61k ± 1%       67.58k ± 1%       ~ (p=0.937 n=6)
geomean                               219.6k            220.3k       +0.35%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     141.8Ki ± 0%   141.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    34.17Ki ± 8%   35.33Ki ± 7%       ~ (p=0.383 n=6)
ZstdEncodeDecodeHighEntropyLong   35.72Ki ± 1%   35.60Ki ± 0%       ~ (p=0.485 n=6)
geomean                           55.72Ki        56.28Ki       +1.01%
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
Crc64/64KB             853.2k ± 0%       853.1k ± 0%       ~ (p=0.589 n=6)
Crc64/4KB              53.37k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.310 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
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
EncodeSmall              1.031k ± 0%       1.030k ± 0%       ~ (p=0.379 n=6)
EncodeRecord             1.310k ± 3%       1.294k ± 5%       ~ (p=0.223 n=6)
AppendEncodeSmall         863.9 ± 0%        863.6 ± 0%       ~ (p=0.035 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.909 n=6)
geomean                  1.066k            1.062k       -0.32%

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
