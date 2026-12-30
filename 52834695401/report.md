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
ArrayEncode_Int32_1B/n=10                   1.668k ±  3%      1.677k ±  5%       ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=100                  3.270k ±  0%      3.276k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                 21.89k ±  0%      21.91k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=10                   1.740k ±  1%      1.733k ±  1%       ~ (p=0.667 n=6)
ArrayEncode_Int32_2B/n=100                  3.927k ±  0%      3.922k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  1%      28.42k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=10                 2.052k ±  1%      2.057k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100                7.036k ±  0%      7.052k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=1000               59.40k ±  0%      59.50k ±  1%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=10                   1.694k ±  2%      1.722k ±  3%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=100                  3.270k ±  0%      3.281k ±  3%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%      21.90k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10                   1.732k ±  1%      1.739k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=100                  3.923k ±  0%      3.931k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000                 28.41k ±  0%      28.39k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                 2.498k ±  0%      2.495k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%      11.25k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%      101.0k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                   3.140k ±  2%      3.135k ±  3%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100                  5.532k ±  1%      5.528k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=1000                 35.25k ±  1%      35.21k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                   3.206k ±  1%      3.207k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100                  8.541k ±  0%      8.550k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=1000                 71.13k ±  1%      71.01k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10                 3.466k ±  1%      3.464k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=100                12.09k ±  0%      12.15k ±  1%       ~ (p=0.093 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.5k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=10                   2.941k ±  0%      2.941k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=100                  5.523k ±  0%      5.512k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=1000                 34.64k ±  1%      34.58k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10                   3.360k ±  1%      3.366k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                  8.737k ±  1%      8.751k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=1000                 73.38k ±  0%      73.33k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=10                 4.319k ±  1%      4.297k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=100                20.60k ±  1%      20.61k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%      196.0k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                    2.676k ±  1%      2.665k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=100                   4.479k ±  1%      4.482k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=1000                  26.37k ±  0%      26.36k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                    2.751k ±  2%      2.786k ±  2%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=100                   4.817k ±  1%      4.816k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=1000                  29.03k ±  0%      29.07k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                       2.935k ±  1%      2.944k ±  2%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                      6.821k ±  1%      6.835k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                     49.04k ±  1%      48.95k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                     4.653k ±  1%      4.626k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=100                    20.11k ±  1%      20.16k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                   183.0k ±  1%      183.7k ±  1%       ~ (p=0.310 n=6)
UnionMapEncode/long                         3.082k ±  5%      3.225k ±  7%       ~ (p=0.240 n=6)
UnionMapEncode/string                       2.691k ±  5%      2.682k ± 12%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                     571.2 ±  1%       575.2 ±  1%       ~ (p=0.132 n=6)
TypeConvertersDecode/miss                    428.9 ±  0%       429.1 ±  0%       ~ (p=0.240 n=6)
GenericDecodeWithConverter                  5.105k ±  1%      5.131k ±  1%       ~ (p=0.065 n=6)
NullableUnionConverterDecode/ptr            2.782k ±  0%      2.799k ±  3%       ~ (p=0.015 n=6)
NullableUnionConverterDecode/slice          2.710k ±  1%      2.705k ±  3%       ~ (p=0.818 n=6)
EmbeddedValDecode                           1.341k ±  2%      1.341k ±  2%       ~ (p=0.905 n=6)
EmbeddedPtrDecode                           1.349k ±  2%      1.351k ±  2%       ~ (p=0.394 n=6)
EmbeddedValEncode                           1.260k ±  6%      1.237k ± 10%       ~ (p=0.818 n=6)
EmbeddedPtrEncode                           1.259k ±  3%      1.243k ±  8%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/10             5.170k ±  2%      5.120k ±  1%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%      36.96k ±  0%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000           358.8k ±  0%      358.6k ±  0%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0                1.197k ±  3%      1.166k ±  5%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=2                1.275k ±  6%      1.211k ±  7%       ~ (p=0.240 n=6)
EnumEncode/symbols=100/index=0              1.166k ±  6%      1.159k ±  3%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99             5.448k ±  1%      5.437k ±  1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10                 19.88k ±  1%      19.92k ±  2%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100                174.2k ±  1%      173.5k ±  4%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/1000               2.173M ±  1%      2.100M ±  5%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/10                   9.339k ±  1%      9.372k ±  2%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/100                  69.16k ±  1%      69.16k ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/1000                 758.1k ±  0%      758.2k ±  1%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                         12.12k ±  1%      12.11k ±  2%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                        94.84k ±  1%      94.98k ±  0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/1000                       947.3k ±  1%      948.4k ±  0%       ~ (p=0.699 n=6)
SuperheroDecode                             3.969k ±  0%      3.984k ±  1%       ~ (p=0.132 n=6)
SuperheroEncode                             3.271k ±  1%      3.267k ±  1%       ~ (p=0.937 n=6)
PartialSuperheroDecode                      1.723k ±  0%      1.700k ±  1%  -1.34% (p=0.009 n=6)
SuperheroGenericDecode                      41.13k ±  1%      41.60k ±  2%       ~ (p=0.015 n=6)
SuperheroReadNext                           15.73k ±  3%      15.44k ±  2%       ~ (p=0.132 n=6)
SuperheroGenericEncode                      30.59k ±  2%      30.77k ±  1%       ~ (p=0.699 n=6)
SuperheroWriteFlush                         2.840k ±  1%      2.850k ±  1%       ~ (p=0.818 n=6)
MapDecode/n=10                              42.24k ±  1%      42.18k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=50                              181.9k ±  1%      181.8k ±  2%       ~ (p=0.818 n=6)
MapDecode/n=200                             812.6k ±  1%      814.8k ±  1%       ~ (p=0.394 n=6)
MapGenericDecode/n=10                       127.7k ±  1%      128.5k ±  2%       ~ (p=0.310 n=6)
MapGenericDecode/n=50                       573.4k ±  1%      570.5k ±  1%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                      2.371M ±  2%      2.360M ±  0%       ~ (p=0.240 n=6)
DecodeSlabSize/128                          70.62k ±  1%      70.66k ±  0%       ~ (p=0.699 n=6)
DecodeSlabSize/512                          65.85k ±  1%      65.90k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                         65.43k ±  0%      65.55k ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/4096                         65.12k ±  1%      65.21k ±  0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                      49.88k ±  0%      49.98k ±  0%       ~ (p=0.180 n=6)
EncodeWriteBufSize/512                      49.57k ±  0%      49.58k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                     49.56k ±  0%      49.56k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                     49.56k ±  0%      49.53k ±  0%       ~ (p=0.180 n=6)
DecodeReadBufSize/128                       78.24k ±  0%      78.03k ±  1%       ~ (p=0.180 n=6)
DecodeReadBufSize/512                       69.83k ±  1%      69.82k ±  1%       ~ (p=0.818 n=6)
DecodeReadBufSize/1024                      68.64k ±  1%      68.40k ±  0%       ~ (p=0.240 n=6)
DecodeReadBufSize/4096                      68.31k ±  1%      68.42k ±  1%       ~ (p=0.937 n=6)
NullableUnionPtrDecode                       991.8 ±  2%       992.5 ±  3%       ~ (p=0.452 n=6)
NullableUnionSliceDecode                    1.135k ±  3%      1.129k ±  2%       ~ (p=0.180 n=6)
SkipUnionRecordDecode                       1.642k ±  3%      1.642k ±  1%       ~ (p=0.513 n=6)
SkipRecursiveUnionDecode                    5.210k ±  0%      5.212k ±  0%       ~ (p=0.937 n=6)
RecursiveRecordDecode                       75.95k ±  2%      75.89k ±  2%       ~ (p=0.937 n=6)
RecursiveArrayDecode                        244.2k ±  1%      244.2k ±  2%       ~ (p=0.937 n=6)
ResolvedRecordDecode                        1.882k ±  1%      1.884k ±  2%       ~ (p=0.074 n=6)
RecursiveReadNext                           2.530M ± 11%      2.506M ±  6%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array                 2.597M ±  0%      2.600M ±  0%       ~ (p=0.485 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.394 n=6)
LargeBlockDecode/generic_array              83.33M ±  0%      83.33M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                        85.75M ±  0%      85.72M ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2                85.26k ±  2%      84.89k ±  2%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32               89.05k ±  1%      88.74k ±  1%       ~ (p=0.699 n=6)
UnionGenericDecode                          16.86k ±  2%      16.79k ±  2%       ~ (p=0.394 n=6)
UnionGenericEncode                          10.28k ±  2%      10.23k ±  2%       ~ (p=0.699 n=6)
UnionMapStructDecode                        13.58k ±  2%      13.62k ±  1%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered        3.945k ±  1%      3.950k ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered      12.75k ±  2%      12.71k ±  1%       ~ (p=0.818 n=6)
CodecBuildDisableCaching                    50.20k ±  1%      50.26k ±  4%       ~ (p=0.937 n=6)
SchemaParse                                 540.3k ±  1%      548.9k ±  2%       ~ (p=0.065 n=6)
geomean                                     19.82k            19.80k        -0.06%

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
ArrayDecode_Int32_1B/n=1000                847.0 ±  0%       847.5 ±  0%       ~ (p=0.656 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                877.0 ±  1%       879.0 ±  0%       ~ (p=0.199 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              902.5 ±  0%       902.5 ±  0%       ~ (p=0.773 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                885.0 ±  0%       885.0 ±  0%       ~ (p=0.526 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                957.5 ±  1%       954.5 ±  0%       ~ (p=0.139 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.085Ki ±  7%     1.082Ki ±  1%       ~ (p=0.208 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 843.5 ±  0%       844.5 ±  0%       ~ (p=0.524 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 887.0 ±  0%       887.0 ±  0%       ~ (p=0.693 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=0.182 n=6)
ArrayDecode_String/n=1000                9.827Ki ±  0%     9.827Ki ±  0%       ~ (p=1.000 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.5 ±  0%       416.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       74.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.393Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.0 ±  0%       649.0 ±  0%       ~ (p=0.857 n=6)
MapTextUnmarshalerDecode/100             4.878Ki ±  0%     4.881Ki ±  0%       ~ (p=0.026 n=6)
MapTextUnmarshalerDecode/1000            96.84Ki ±  0%     96.67Ki ±  0%       ~ (p=0.545 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  0%     16.36Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  1%     2.531Ki ±  0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                    35.61Ki ±  3%     35.61Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  0%       53.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     11.00 ±  9%       10.50 ±  5%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.021Ki ±  0%     2.023Ki ±  0%       ~ (p=0.258 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=0.636 n=6)
SuperheroGenericEncode                     112.5 ±  1%       112.0 ±  0%       ~ (p=0.182 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.751Ki ±  0%     2.750Ki ±  0%       ~ (p=0.496 n=6)
MapDecode/n=50                           11.23Ki ±  0%     11.25Ki ±  0%       ~ (p=0.169 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                    7.786Ki ±  0%     7.787Ki ±  0%       ~ (p=0.688 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.16Ki ±  0%       ~ (p=0.400 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.3Ki ±  0%       ~ (p=0.242 n=6)
DecodeSlabSize/128                       3.207Ki ±  0%     3.206Ki ±  0%       ~ (p=0.307 n=6)
DecodeSlabSize/512                       2.703Ki ±  0%     2.701Ki ±  0%       ~ (p=0.206 n=6)
DecodeSlabSize/1024                      2.636Ki ±  0%     2.634Ki ±  0%       ~ (p=0.026 n=6)
DecodeSlabSize/4096                      2.628Ki ±  1%     2.636Ki ±  0%       ~ (p=0.641 n=6)
EncodeWriteBufSize/128                     90.00 ±  1%       90.00 ±  2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     73.00 ±  3%       72.50 ±  3%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    69.00 ±  1%       69.00 ±  1%       ~ (p=0.636 n=6)
EncodeWriteBufSize/4096                    18.00 ± 28%       18.00 ±  0%       ~ (p=0.455 n=6)
DecodeReadBufSize/128                    4.158Ki ±  0%     4.158Ki ±  0%       ~ (p=0.998 n=6)
DecodeReadBufSize/512                    3.985Ki ±  0%     3.986Ki ±  0%       ~ (p=0.578 n=6)
DecodeReadBufSize/1024                   4.390Ki ±  0%     4.389Ki ±  0%       ~ (p=0.892 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.360Ki ±  0%       ~ (p=0.719 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ± 33%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.576 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.645 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.805 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.015 n=6)
UnionConverterEncoderBuild/2             8.042Ki ±  0%     8.045Ki ±  1%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32            8.211Ki ±  1%     8.244Ki ±  1%       ~ (p=0.329 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.254Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.0 ±  0%       902.0 ±  0%       ~ (p=0.123 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.785Ki ±  0%       ~ (p=0.487 n=6)
SchemaParse                              39.95Ki ±  0%     39.93Ki ±  0%       ~ (p=0.392 n=6)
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
MapDecode/n=10                            57.00 ± 0%      57.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ± 0%     3.040k ± 0%       ~ (p=0.242 n=6)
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
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ± 4%      52.50 ± 1%       ~ (p=0.805 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.015 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.512M ± 1%       1.502M ± 2%       ~ (p=0.132 n=6)
ZstdEncodeDecodeLowEntropyLong        104.0k ± 1%       104.3k ± 0%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       68.26k ± 1%       67.69k ± 3%       ~ (p=0.394 n=6)
geomean                               220.6k            219.7k       -0.40%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    36.26Ki ± 1%   35.97Ki ± 1%       ~ (p=0.089 n=6)
ZstdEncodeDecodeHighEntropyLong   36.54Ki ± 0%   36.50Ki ± 2%       ~ (p=0.820 n=6)
geomean                           60.63Ki        60.45Ki       -0.31%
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
Crc64/64KB             853.2k ± 0%       853.2k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.485 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.699 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.818 n=6)
geomean                70.46k            70.46k       +0.00%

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
