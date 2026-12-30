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
ArrayEncode_Int32_1B/n=10                   1.665k ±  3%      1.665k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100                  3.266k ±  0%      3.274k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=1000                 21.86k ±  0%      21.90k ±  1%       ~ (p=0.065 n=6)
ArrayEncode_Int32_2B/n=10                   1.733k ±  1%      1.731k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=100                  3.925k ±  0%      3.921k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int32_2B/n=1000                 28.35k ±  0%      28.40k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=10                 2.058k ±  0%      2.063k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100                7.036k ±  0%      7.044k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=1000               59.42k ±  0%      59.42k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=10                   1.701k ±  3%      1.689k ±  3%       ~ (p=0.457 n=6)
ArrayEncode_Int64_1B/n=100                  3.270k ±  1%      3.269k ±  0%       ~ (p=0.329 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%      21.87k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int64_2B/n=10                   1.730k ±  1%      1.726k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=100                  3.924k ±  1%      3.922k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%      28.38k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_Wide/n=10                 2.501k ±  0%      2.500k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%      11.25k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%      101.1k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=10                   3.107k ±  3%      3.087k ±  4%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=100                  5.532k ±  1%      5.513k ±  1%       ~ (p=0.026 n=6)
ArrayDecode_Int32_1B/n=1000                 35.12k ±  0%      35.17k ±  0%       ~ (p=0.082 n=6)
ArrayDecode_Int32_2B/n=10                   3.176k ±  2%      3.176k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                  8.540k ±  0%      8.543k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 70.82k ±  0%      71.01k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=10                 3.453k ±  1%      3.453k ±  1%       ~ (p=0.563 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  1%      12.10k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  0%      111.2k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                   2.925k ±  1%      2.921k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=100                  5.503k ±  1%      5.526k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=1000                 34.55k ±  0%      34.65k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10                   3.328k ±  1%      3.342k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=100                  8.717k ±  1%      8.715k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=1000                 73.35k ±  0%      73.43k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10                 4.303k ±  1%      4.293k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%      20.61k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000               196.3k ±  0%      195.5k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=10                    2.639k ±  1%      2.653k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=100                   4.473k ±  1%      4.462k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=1000                  26.41k ±  1%      26.38k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                    2.730k ±  2%      2.738k ±  2%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=100                   4.802k ±  1%      4.820k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000                  29.03k ±  0%      29.02k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                       2.928k ±  1%      2.906k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=100                      6.836k ±  1%      6.816k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=1000                     48.91k ±  0%      48.95k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                     4.642k ±  1%      4.635k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100                    20.17k ±  0%      20.17k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                   182.9k ±  0%      183.5k ±  1%       ~ (p=0.485 n=6)
UnionMapEncode/long                         3.104k ±  7%      2.977k ±  5%       ~ (p=0.026 n=6)
UnionMapEncode/string                       2.702k ±  7%      2.668k ±  3%       ~ (p=0.180 n=6)
TypeConvertersDecode/hit                     570.9 ±  1%       570.3 ±  3%       ~ (p=0.461 n=6)
TypeConvertersDecode/miss                    428.9 ± 15%       428.6 ±  0%       ~ (p=0.526 n=6)
GenericDecodeWithConverter                  5.069k ±  1%      5.069k ±  1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr            2.770k ±  1%      2.778k ±  3%       ~ (p=0.485 n=6)
NullableUnionConverterDecode/slice          2.698k ±  1%      2.700k ±  4%       ~ (p=0.258 n=6)
EmbeddedValDecode                           1.335k ±  2%      1.337k ±  2%       ~ (p=0.630 n=6)
EmbeddedPtrDecode                           1.345k ±  0%      1.359k ±  1%       ~ (p=0.015 n=6)
EmbeddedValEncode                           1.243k ±  6%      1.243k ±  1%       ~ (p=0.667 n=6)
EmbeddedPtrEncode                           1.246k ±  1%      1.258k ±  0%       ~ (p=0.169 n=6)
EnumArrayTextMarshalerEncode/10             5.054k ±  1%      5.088k ±  2%       ~ (p=0.041 n=6)
EnumArrayTextMarshalerEncode/100            36.88k ±  0%      36.89k ±  0%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000           357.8k ±  0%      358.1k ±  0%       ~ (p=0.041 n=6)
EnumEncode/symbols=3/index=0                1.155k ±  7%      1.168k ±  5%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=2                1.219k ±  2%      1.237k ±  2%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=0              1.144k ±  2%      1.144k ±  3%       ~ (p=0.699 n=6)
EnumEncode/symbols=100/index=99             5.409k ±  0%      5.408k ±  1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10                 19.72k ±  2%      19.68k ±  1%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100                173.4k ±  2%      173.1k ±  3%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/1000               2.167M ±  5%      2.122M ±  3%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                   9.312k ±  2%      9.316k ±  1%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/100                  69.10k ±  0%      69.02k ±  0%       ~ (p=0.132 n=6)
MapTextMarshalerEncode/1000                 755.5k ±  0%      756.1k ±  0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/10                         12.00k ±  1%      12.05k ±  2%       ~ (p=0.699 n=6)
MapTimeKeyEncode/100                        94.74k ±  0%      94.80k ±  0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                       946.1k ±  0%      944.4k ±  0%       ~ (p=0.093 n=6)
SuperheroDecode                             3.932k ±  0%      3.925k ±  1%       ~ (p=0.699 n=6)
SuperheroEncode                             3.261k ±  1%      3.246k ±  1%       ~ (p=0.180 n=6)
PartialSuperheroDecode                      1.715k ±  2%      1.691k ±  3%       ~ (p=0.786 n=6)
SuperheroGenericDecode                      41.11k ±  2%      41.40k ±  1%       ~ (p=0.485 n=6)
SuperheroReadNext                           15.46k ±  2%      15.51k ± 10%       ~ (p=0.937 n=6)
SuperheroGenericEncode                      30.25k ±  1%      30.76k ±  1%       ~ (p=0.015 n=6)
SuperheroWriteFlush                         2.846k ±  1%      2.845k ±  1%       ~ (p=1.000 n=6)
MapDecode/n=10                              41.66k ±  1%      41.91k ±  1%       ~ (p=0.240 n=6)
MapDecode/n=50                              181.3k ±  1%      182.3k ±  1%       ~ (p=0.394 n=6)
MapDecode/n=200                             811.2k ±  0%      810.3k ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                       126.8k ±  1%      125.0k ±  2%       ~ (p=0.041 n=6)
MapGenericDecode/n=50                       572.3k ±  2%      573.1k ±  1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                      2.362M ±  1%      2.356M ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/128                          69.90k ±  1%      70.20k ±  1%       ~ (p=0.093 n=6)
DecodeSlabSize/512                          65.75k ±  0%      65.69k ±  0%       ~ (p=0.699 n=6)
DecodeSlabSize/1024                         64.92k ±  0%      65.03k ±  0%       ~ (p=0.180 n=6)
DecodeSlabSize/4096                         64.77k ±  0%      64.96k ±  1%       ~ (p=0.240 n=6)
EncodeWriteBufSize/128                      49.79k ±  0%      49.78k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/512                      49.45k ±  0%      49.44k ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                     49.42k ±  0%      49.44k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                     49.40k ±  0%      49.42k ±  0%       ~ (p=0.240 n=6)
DecodeReadBufSize/128                       77.38k ±  1%      77.52k ±  0%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                       69.54k ±  1%      69.50k ±  1%       ~ (p=0.937 n=6)
DecodeReadBufSize/1024                      68.12k ±  1%      68.05k ±  1%       ~ (p=0.394 n=6)
DecodeReadBufSize/4096                      68.08k ±  1%      68.04k ±  1%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                       990.8 ±  2%      1015.6 ±  5%       ~ (p=0.167 n=6)
NullableUnionSliceDecode                    1.129k ±  2%      1.132k ±  2%       ~ (p=0.818 n=6)
SkipUnionRecordDecode                       1.626k ±  2%      1.626k ±  1%       ~ (p=0.974 n=6)
SkipRecursiveUnionDecode                    5.213k ±  0%      5.215k ±  0%       ~ (p=0.818 n=6)
RecursiveRecordDecode                       75.73k ±  1%      75.82k ±  1%       ~ (p=1.000 n=6)
RecursiveArrayDecode                        243.0k ±  1%      244.2k ±  1%       ~ (p=0.026 n=6)
ResolvedRecordDecode                        1.880k ±  1%      1.882k ±  1%       ~ (p=0.394 n=6)
RecursiveReadNext                           2.490M ±  4%      2.475M ±  7%       ~ (p=1.000 n=6)
LargeBlockDecode/long_array                 2.595M ±  0%      2.601M ±  0%       ~ (p=0.180 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.394 n=6)
LargeBlockDecode/generic_array              83.33M ±  0%      83.35M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                        85.72M ±  0%      85.73M ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2                85.64k ±  2%      85.51k ±  2%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32               85.06k ±  5%      85.32k ±  3%       ~ (p=0.937 n=6)
UnionGenericDecode                          16.73k ±  1%      16.61k ±  2%       ~ (p=0.310 n=6)
UnionGenericEncode                          10.26k ±  2%      10.13k ±  3%       ~ (p=0.180 n=6)
UnionMapStructDecode                        13.50k ±  2%      13.55k ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered        3.851k ±  0%      3.906k ±  1%  +1.44% (p=0.009 n=6)
UnionResolvedStructDecode/unregistered      12.59k ±  1%      12.66k ±  1%       ~ (p=0.093 n=6)
CodecBuildDisableCaching                    50.28k ±  4%      50.55k ±  3%       ~ (p=0.818 n=6)
SchemaParse                                 538.1k ±  2%      540.4k ±  3%       ~ (p=0.485 n=6)
geomean                                     19.72k            19.73k        +0.02%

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
ArrayDecode_Int32_2B/n=1000                860.0 ±  0%       860.5 ±  0%       ~ (p=0.556 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.0 ±  0%       878.0 ±  0%       ~ (p=0.784 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.5 ±  0%       865.0 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                919.5 ±  0%       918.0 ±  0%       ~ (p=0.725 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.015Ki ±  3%     1.009Ki ±  0%       ~ (p=0.045 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.5 ±  0%       834.5 ±  1%       ~ (p=0.729 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 866.5 ±  0%       866.0 ±  0%       ~ (p=0.491 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=1000                9.603Ki ±  0%     9.612Ki ±  1%       ~ (p=0.076 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       414.0 ±  0%       ~ (p=0.242 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.360Ki ±  0%     4.361Ki ±  0%       ~ (p=0.461 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.5 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.887Ki ±  0%     4.894Ki ±  0%       ~ (p=0.104 n=6)
MapTextUnmarshalerDecode/1000            96.80Ki ±  0%     96.79Ki ±  0%       ~ (p=0.729 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.64Ki ±  0%     15.64Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.697 n=6)
MapTimeKeyEncode/1000                    32.11Ki ±  2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  2%       51.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.014Ki ±  0%     2.014Ki ±  0%       ~ (p=0.929 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.739Ki ±  0%     2.739Ki ±  0%       ~ (p=0.859 n=6)
MapDecode/n=50                           11.23Ki ±  0%     11.25Ki ±  0%       ~ (p=0.366 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.766Ki ±  0%     7.767Ki ±  0%       ~ (p=0.790 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.316 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.632 n=6)
DecodeSlabSize/128                       3.183Ki ±  0%     3.182Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                       2.683Ki ±  0%     2.684Ki ±  0%       ~ (p=0.654 n=6)
DecodeSlabSize/1024                      2.617Ki ±  0%     2.618Ki ±  0%       ~ (p=0.437 n=6)
DecodeSlabSize/4096                      2.624Ki ±  1%     2.619Ki ±  0%       ~ (p=0.727 n=6)
EncodeWriteBufSize/128                     69.00 ±  7%       67.50 ±  5%       ~ (p=0.258 n=6)
EncodeWriteBufSize/512                     54.00 ±  4%       54.50 ±  3%       ~ (p=0.870 n=6)
EncodeWriteBufSize/1024                    51.50 ±  3%       52.00 ±  2%       ~ (p=0.426 n=6)
EncodeWriteBufSize/4096                    13.00 ±  8%       13.50 ±  4%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.133Ki ±  0%     4.134Ki ±  0%       ~ (p=0.472 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=0.346 n=6)
DecodeReadBufSize/1024                   4.370Ki ±  0%     4.372Ki ±  0%       ~ (p=0.214 n=6)
DecodeReadBufSize/4096                   7.341Ki ±  0%     7.340Ki ±  0%       ~ (p=0.942 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       2.000 ± 50%       ~ (p=0.242 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.950 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ±  0%       ~ (p=0.455 n=6)
RecursiveReadNext                        721.5Ki ±  0%     721.6Ki ±  0%       ~ (p=0.405 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.545 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.727 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.405 n=6)
UnionConverterEncoderBuild/2             8.055Ki ±  1%     8.040Ki ±  0%       ~ (p=0.734 n=6)
UnionConverterEncoderBuild/32            8.149Ki ±  1%     8.155Ki ±  1%       ~ (p=0.485 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       916.0 ±  0%       916.0 ±  0%       ~ (p=0.636 n=6)
UnionResolvedStructDecode/registered       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.0 ±  0%       899.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=0.409 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.952 n=6)
geomean                                                ²                  -0.31%               ²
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
MapGenericDecode/n=10                     176.0 ± 1%      176.0 ± 0%       ~ (p=1.000 n=6)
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
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 9%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ± 1%      123.0 ± 0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.50 ± 5%      52.50 ± 3%       ~ (p=0.472 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.727 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.405 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      201.5 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.511M ± 1%       1.511M ± 0%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        103.8k ± 1%       104.1k ± 2%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       67.15k ± 1%       67.68k ± 2%       ~ (p=0.310 n=6)
geomean                               219.2k            220.0k       +0.39%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    30.04Ki ± 3%   31.47Ki ± 5%       ~ (p=0.100 n=6)
ZstdEncodeDecodeHighEntropyLong   34.96Ki ± 1%   35.31Ki ± 2%       ~ (p=0.132 n=6)
geomean                           50.53Ki        51.49Ki       +1.89%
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
Crc64/64KB             853.1k ± 0%       853.0k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.121 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.387 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.331 n=6)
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
EncodeSmall              1.030k ± 0%       1.031k ± 0%       ~ (p=0.253 n=6)
EncodeRecord             1.295k ± 1%       1.288k ± 1%       ~ (p=0.290 n=6)
AppendEncodeSmall         863.1 ± 0%        862.7 ± 0%       ~ (p=0.978 n=6)
AppendEncodeRecord       1.106k ± 0%       1.105k ± 0%       ~ (p=0.240 n=6)
geomean                  1.062k            1.061k       -0.15%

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
