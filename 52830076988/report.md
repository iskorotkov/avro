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
ArrayEncode_Int32_1B/n=10                   1.660k ±  2%      1.666k ±  1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=100                  3.267k ±  0%      3.279k ±  1%       ~ (p=0.180 n=6)
ArrayEncode_Int32_1B/n=1000                 21.88k ±  0%      21.88k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10                   1.730k ±  1%      1.747k ±  1%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=100                  3.922k ±  0%      3.931k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=1000                 28.37k ±  0%      28.42k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int32_Wide/n=10                 2.061k ±  0%      2.052k ±  0%       ~ (p=0.026 n=6)
ArrayEncode_Int32_Wide/n=100                7.046k ±  0%      7.044k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000               59.40k ±  0%      59.44k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10                   1.696k ±  4%      1.683k ±  2%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=100                  3.270k ±  1%      3.261k ±  1%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=1000                 21.91k ±  0%      21.89k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=10                   1.729k ±  1%      1.732k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100                  3.924k ±  1%      3.922k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%      28.35k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                 2.485k ±  1%      2.495k ±  1%       ~ (p=0.065 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%      11.23k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=1000               101.0k ±  0%      101.1k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10                   3.096k ±  5%      3.126k ±  4%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=100                  5.532k ±  1%      5.497k ±  1%       ~ (p=0.093 n=6)
ArrayDecode_Int32_1B/n=1000                 35.11k ±  0%      35.14k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10                   3.194k ±  1%      3.179k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=100                  8.549k ±  0%      8.555k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 70.97k ±  0%      71.03k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                 3.461k ±  2%      3.454k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=100                12.09k ±  0%      12.12k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.3k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=10                   2.915k ±  1%      2.928k ±  4%       ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=100                  5.516k ±  1%      5.530k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=1000                 34.66k ±  0%      34.66k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10                   3.343k ±  1%      3.351k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=100                  8.716k ±  1%      8.703k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=1000                 73.38k ±  0%      73.33k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=10                 4.296k ±  0%      4.296k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                20.63k ±  0%      20.64k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000               195.9k ±  0%      196.4k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=10                    2.644k ±  1%      2.650k ±  0%       ~ (p=0.457 n=6)
ArrayDecode_Float32/n=100                   4.470k ±  1%      4.474k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=1000                  26.24k ±  1%      26.41k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=10                    2.737k ±  2%      2.732k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                   4.808k ±  1%      4.816k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=1000                  28.91k ±  1%      29.02k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=10                       2.921k ±  1%      2.922k ±  2%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                      6.819k ±  1%      6.819k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                     48.59k ±  1%      48.98k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                     4.652k ±  2%      4.657k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                    20.18k ±  0%      20.16k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=1000                   182.6k ±  1%      182.8k ±  1%       ~ (p=0.589 n=6)
UnionMapEncode/long                         3.026k ±  2%      3.006k ±  6%       ~ (p=0.818 n=6)
UnionMapEncode/string                       2.708k ±  4%      2.736k ±  3%       ~ (p=0.818 n=6)
TypeConvertersDecode/hit                     574.1 ±  1%       583.4 ±  2%       ~ (p=0.065 n=6)
TypeConvertersDecode/miss                    428.9 ± 15%       428.9 ± 15%       ~ (p=0.437 n=6)
GenericDecodeWithConverter                  5.081k ±  1%      5.088k ±  1%       ~ (p=0.589 n=6)
NullableUnionConverterDecode/ptr            2.772k ±  0%      2.774k ±  1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice          2.708k ±  1%      2.704k ±  1%       ~ (p=0.418 n=6)
EmbeddedValDecode                           1.335k ±  2%      1.350k ±  1%       ~ (p=0.240 n=6)
EmbeddedPtrDecode                           1.350k ±  2%      1.368k ±  1%       ~ (p=0.485 n=6)
EmbeddedValEncode                           1.262k ±  3%      1.269k ±  5%       ~ (p=0.818 n=6)
EmbeddedPtrEncode                           1.233k ±  2%      1.239k ±  4%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/10             5.107k ±  2%      5.072k ±  2%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/100            36.86k ±  0%      36.90k ±  0%       ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/1000           358.2k ±  0%      358.1k ±  0%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=0                1.169k ±  7%      1.202k ±  4%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=2                1.233k ±  7%      1.238k ±  3%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=0              1.135k ± 10%      1.143k ±  2%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=99             5.385k ±  2%      5.404k ±  0%       ~ (p=0.061 n=6)
MapTextUnmarshalerDecode/10                 19.63k ±  2%      19.78k ±  3%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/100                174.2k ±  3%      172.7k ±  2%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/1000               2.113M ±  3%      2.132M ±  2%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/10                   9.314k ±  0%      9.328k ±  1%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.03k ±  1%      68.99k ±  0%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/1000                 755.3k ±  0%      755.3k ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                         11.95k ±  2%      12.03k ±  2%       ~ (p=0.041 n=6)
MapTimeKeyEncode/100                        94.66k ±  0%      94.69k ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                       943.9k ±  0%      945.9k ±  0%       ~ (p=0.394 n=6)
SuperheroDecode                             3.935k ±  1%      3.929k ±  1%       ~ (p=0.818 n=6)
SuperheroEncode                             3.258k ±  0%      3.256k ±  1%       ~ (p=0.818 n=6)
PartialSuperheroDecode                      1.690k ±  2%      1.692k ±  1%       ~ (p=0.965 n=6)
SuperheroGenericDecode                      40.97k ±  1%      41.08k ±  1%       ~ (p=0.589 n=6)
SuperheroReadNext                           15.33k ±  3%      15.43k ±  5%       ~ (p=0.485 n=6)
SuperheroGenericEncode                      30.67k ±  1%      30.86k ±  2%       ~ (p=0.240 n=6)
SuperheroWriteFlush                         2.854k ±  1%      2.847k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=10                              41.65k ±  1%      41.88k ±  0%       ~ (p=0.240 n=6)
MapDecode/n=50                              182.5k ±  0%      182.6k ±  1%       ~ (p=0.699 n=6)
MapDecode/n=200                             809.6k ±  1%      812.5k ±  1%       ~ (p=0.589 n=6)
MapGenericDecode/n=10                       126.5k ±  1%      126.2k ±  1%       ~ (p=0.485 n=6)
MapGenericDecode/n=50                       571.4k ±  1%      568.7k ±  4%       ~ (p=0.699 n=6)
MapGenericDecode/n=200                      2.348M ±  1%      2.352M ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/128                          69.89k ±  1%      70.15k ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/512                          65.68k ±  1%      65.64k ±  0%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                         65.10k ±  0%      65.03k ±  1%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                         64.61k ±  0%      64.60k ±  1%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                      49.77k ±  0%      49.81k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/512                      49.45k ±  0%      49.46k ±  0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/1024                     49.43k ±  0%      49.44k ±  0%       ~ (p=0.851 n=6)
EncodeWriteBufSize/4096                     49.42k ±  0%      49.42k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                       77.86k ±  0%      77.63k ±  1%       ~ (p=0.041 n=6)
DecodeReadBufSize/512                       69.48k ±  0%      69.71k ±  0%       ~ (p=0.065 n=6)
DecodeReadBufSize/1024                      68.29k ±  1%      68.23k ±  0%       ~ (p=0.699 n=6)
DecodeReadBufSize/4096                      68.17k ±  1%      68.19k ±  1%       ~ (p=0.937 n=6)
NullableUnionPtrDecode                       991.5 ±  3%       978.8 ±  6%       ~ (p=0.604 n=6)
NullableUnionSliceDecode                    1.120k ±  1%      1.132k ±  0%       ~ (p=0.485 n=6)
SkipUnionRecordDecode                       1.615k ±  1%      1.638k ±  1%       ~ (p=0.093 n=6)
SkipRecursiveUnionDecode                    5.208k ±  0%      5.195k ±  1%       ~ (p=0.818 n=6)
RecursiveRecordDecode                       75.48k ±  2%      75.22k ±  1%       ~ (p=0.394 n=6)
RecursiveArrayDecode                        244.4k ±  1%      243.6k ±  0%       ~ (p=0.394 n=6)
ResolvedRecordDecode                        1.880k ±  1%      1.870k ±  1%       ~ (p=1.000 n=6)
RecursiveReadNext                           2.457M ±  4%      2.447M ±  3%       ~ (p=0.485 n=6)
LargeBlockDecode/long_array                 2.596M ±  0%      2.601M ±  0%       ~ (p=0.132 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array              83.36M ±  0%      83.39M ±  0%       ~ (p=0.394 n=6)
LargeBlockDecode/map                        85.75M ±  0%      85.70M ±  0%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/2                85.89k ±  2%      85.37k ±  1%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32               85.72k ±  2%      85.64k ±  2%       ~ (p=0.818 n=6)
UnionGenericDecode                          16.57k ±  1%      16.69k ±  1%       ~ (p=0.310 n=6)
UnionGenericEncode                          10.28k ±  1%      10.24k ±  2%       ~ (p=0.818 n=6)
UnionMapStructDecode                        13.48k ±  1%      13.44k ±  2%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered        3.865k ±  1%      3.873k ±  1%       ~ (p=0.485 n=6)
UnionResolvedStructDecode/unregistered      12.59k ±  1%      12.61k ±  1%       ~ (p=0.937 n=6)
CodecBuildDisableCaching                    50.56k ±  1%      50.99k ±  2%       ~ (p=0.310 n=6)
SchemaParse                                 544.6k ±  2%      539.0k ±  2%       ~ (p=0.485 n=6)
geomean                                     19.72k            19.74k        +0.13%

                                       │    base.txt    │               head.txt                │
                                       │      B/op      │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ± 0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ± 0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ± 0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ± 0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ± 0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ± 0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ± 0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ± 0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ± 0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ± 0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ± 0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ± 0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ± 0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ± 0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ± 0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ± 0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ± 0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ± 0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                837.0 ± 0%       836.0 ±  0%       ~ (p=0.535 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                860.5 ± 0%       860.0 ±  0%       ~ (p=0.792 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              879.0 ± 1%       878.5 ±  2%       ~ (p=0.623 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                864.0 ± 0%       864.5 ±  0%       ~ (p=0.935 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                918.5 ± 0%       918.5 ±  0%       ~ (p=0.662 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ± 0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.012Ki ± 0%     1.011Ki ±  3%       ~ (p=0.838 n=6)
ArrayDecode_Float32/n=10                   808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ± 1%       834.5 ±  0%       ~ (p=0.364 n=6)
ArrayDecode_Float64/n=10                   808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 865.5 ± 1%       866.0 ±  0%       ~ (p=0.965 n=6)
ArrayDecode_Bool/n=10                      808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ± 0%       820.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ± 0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ± 0%     1.799Ki ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=1000                9.593Ki ± 0%     9.603Ki ±  0%       ~ (p=0.515 n=6)
UnionMapEncode/long                        2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ± 0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ± 0%       414.5 ±  0%       ~ (p=0.545 n=6)
NullableUnionConverterDecode/ptr           24.00 ± 0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ± 0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ± 0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ± 0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.361Ki ± 0%     4.361Ki ±  0%       ~ (p=0.955 n=6)
EnumEncode/symbols=3/index=0               17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ± 0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ± 0%       645.5 ±  0%       ~ (p=0.446 n=6)
MapTextUnmarshalerDecode/100             4.883Ki ± 0%     4.881Ki ±  0%       ~ (p=0.524 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ± 0%     96.82Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ± 0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ± 0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.64Ki ± 1%     15.69Ki ±  2%       ~ (p=0.632 n=6)
MapTimeKeyEncode/10                        441.0 ± 0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ± 0%     2.511Ki ±  0%       ~ (p=0.636 n=6)
MapTimeKeyEncode/1000                    32.11Ki ± 2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ± 0%       51.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ± 0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.013Ki ± 0%     2.013Ki ±  0%       ~ (p=0.922 n=6)
SuperheroReadNext                        1.625Ki ± 0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ± 0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.739Ki ± 0%     2.739Ki ±  0%       ~ (p=0.981 n=6)
MapDecode/n=50                           11.25Ki ± 0%     11.24Ki ±  0%       ~ (p=0.690 n=6)
MapDecode/n=200                          54.64Ki ± 0%     54.64Ki ±  0%       ~ (p=0.758 n=6)
MapGenericDecode/n=10                    7.766Ki ± 0%     7.766Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                    34.13Ki ± 0%     34.13Ki ±  0%       ~ (p=0.998 n=6)
MapGenericDecode/n=200                   149.5Ki ± 0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.184Ki ± 0%     3.183Ki ±  0%       ~ (p=0.946 n=6)
DecodeSlabSize/512                       2.684Ki ± 0%     2.683Ki ±  0%       ~ (p=0.639 n=6)
DecodeSlabSize/1024                      2.616Ki ± 0%     2.617Ki ±  0%       ~ (p=0.275 n=6)
DecodeSlabSize/4096                      2.617Ki ± 0%     2.618Ki ±  0%       ~ (p=0.470 n=6)
EncodeWriteBufSize/128                     69.00 ± 9%       68.00 ±  9%       ~ (p=0.284 n=6)
EncodeWriteBufSize/512                     55.00 ± 5%       55.00 ±  2%       ~ (p=0.842 n=6)
EncodeWriteBufSize/1024                    52.00 ± 2%       52.50 ±  1%       ~ (p=0.232 n=6)
EncodeWriteBufSize/4096                    13.50 ± 4%       14.00 ±  7%       ~ (p=0.545 n=6)
DecodeReadBufSize/128                    4.134Ki ± 0%     4.134Ki ±  0%       ~ (p=0.706 n=6)
DecodeReadBufSize/512                    3.965Ki ± 0%     3.966Ki ±  0%       ~ (p=0.043 n=6)
DecodeReadBufSize/1024                   4.370Ki ± 0%     4.371Ki ±  0%       ~ (p=0.242 n=6)
DecodeReadBufSize/4096                   7.340Ki ± 0%     7.341Ki ±  0%       ~ (p=0.197 n=6)
NullableUnionPtrDecode                     0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ± 0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 0%       2.500 ± 20%       ~ (p=0.182 n=6)
RecursiveRecordDecode                    1.562Ki ± 0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ± 0%     11.43Ki ±  0%       ~ (p=0.537 n=6)
ResolvedRecordDecode                       4.000 ± 0%       3.500 ± 14%       ~ (p=0.182 n=6)
RecursiveReadNext                        721.6Ki ± 0%     721.6Ki ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array              784.1Ki ± 0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ± 0%     2.292Mi ±  0%       ~ (p=0.301 n=6)
LargeBlockDecode/generic_array           2.295Mi ± 0%     2.295Mi ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     4.565Mi ± 0%     4.565Mi ±  0%       ~ (p=0.470 n=6)
UnionConverterEncoderBuild/2             8.042Ki ± 0%     8.055Ki ±  0%       ~ (p=0.195 n=6)
UnionConverterEncoderBuild/32            8.163Ki ± 1%     8.173Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericDecode                       1.253Ki ± 0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ± 0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       916.0 ± 0%       916.0 ±  0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       113.0 ± 0%       113.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     899.5 ± 0%       899.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.779Ki ± 0%     3.779Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.93Ki ± 0%     39.93Ki ±  0%       ~ (p=0.569 n=6)
geomean                                               ²                  +0.11%               ²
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
DecodeSlabSize/128                        26.00 ± 4%      26.00 ± 4%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             52.50 ± 5%      54.00 ± 4%       ~ (p=0.368 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.470 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.03%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.511M ± 0%       1.505M ± 2%       ~ (p=0.180 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 1%       103.6k ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       67.69k ± 1%       66.89k ± 1%       ~ (p=0.065 n=6)
geomean                               219.9k            218.5k       -0.61%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 12%   122.8Ki ± 12%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    30.52Ki ±  4%   31.08Ki ±  6%       ~ (p=0.816 n=6)
ZstdEncodeDecodeHighEntropyLong   35.32Ki ±  1%   35.01Ki ±  2%       ~ (p=0.738 n=6)
geomean                           50.97Ki         51.13Ki        +0.32%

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
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.957 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.459 n=6)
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
EncodeSmall              1.030k ± 0%       1.030k ± 0%       ~ (p=0.665 n=6)
EncodeRecord             1.296k ± 3%       1.299k ± 1%       ~ (p=1.000 n=6)
AppendEncodeSmall         862.8 ± 0%        867.9 ± 3%       ~ (p=0.054 n=6)
AppendEncodeRecord       1.105k ± 0%       1.106k ± 2%       ~ (p=0.236 n=6)
geomean                  1.062k            1.065k       +0.24%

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
