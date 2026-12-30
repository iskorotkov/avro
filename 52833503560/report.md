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
ArrayEncode_Int32_1B/n=10                   1.681k ±  1%      1.692k ±  2%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=100                  3.271k ±  1%      3.266k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                 21.89k ±  1%      21.88k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=10                   1.750k ±  2%      1.744k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                  3.931k ±  1%      3.928k ±  0%       ~ (p=0.738 n=6)
ArrayEncode_Int32_2B/n=1000                 28.32k ±  1%      28.37k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=10                 2.061k ±  1%      2.058k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100                7.041k ±  0%      7.040k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000               59.43k ±  0%      59.43k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10                   1.723k ±  3%      1.715k ±  2%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100                  3.263k ±  0%      3.269k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=1000                 21.90k ±  0%      21.91k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=10                   1.739k ±  1%      1.734k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=100                  3.922k ±  0%      3.926k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%      28.39k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10                 2.502k ±  0%      2.493k ±  0%       ~ (p=0.169 n=6)
ArrayEncode_Int64_Wide/n=100                11.26k ±  0%      11.24k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=1000               101.3k ±  0%      101.2k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                   3.152k ±  5%      3.113k ±  3%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=100                  5.524k ±  2%      5.521k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                 35.14k ±  0%      35.22k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=10                   3.196k ±  1%      3.199k ±  2%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=100                  8.522k ±  1%      8.552k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=1000                 71.03k ±  0%      71.06k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=10                 3.476k ±  1%      3.462k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100                12.13k ±  1%      12.10k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.4k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=10                   2.938k ±  0%      2.939k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                  5.531k ±  1%      5.495k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=1000                 34.68k ±  1%      34.68k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10                   3.379k ±  1%      3.351k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_2B/n=100                  8.694k ±  1%      8.708k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000                 73.38k ±  1%      73.41k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=10                 4.304k ±  1%      4.313k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%      20.60k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=1000               196.5k ±  0%      196.4k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=10                    2.654k ±  1%      2.657k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=100                   4.467k ±  1%      4.491k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=1000                  26.36k ±  1%      26.41k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=10                    2.749k ±  1%      2.768k ±  1%       ~ (p=0.041 n=6)
ArrayDecode_Float64/n=100                   4.809k ±  1%      4.814k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                  28.98k ±  1%      29.05k ±  1%       ~ (p=0.093 n=6)
ArrayDecode_Bool/n=10                       2.943k ±  2%      2.947k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                      6.819k ±  1%      6.846k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=1000                     48.89k ±  0%      48.95k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                     4.676k ±  3%      4.722k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=100                    20.13k ±  0%      20.12k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                   183.2k ±  1%      183.4k ±  1%       ~ (p=0.699 n=6)
UnionMapEncode/long                         3.083k ±  5%      3.148k ±  6%       ~ (p=0.310 n=6)
UnionMapEncode/string                       2.704k ±  4%      2.754k ±  8%       ~ (p=0.699 n=6)
TypeConvertersDecode/hit                     572.9 ±  0%       575.6 ± 20%       ~ (p=0.093 n=6)
TypeConvertersDecode/miss                    429.1 ±  0%       429.0 ± 20%       ~ (p=0.374 n=6)
GenericDecodeWithConverter                  5.175k ±  1%      5.105k ±  1%       ~ (p=0.093 n=6)
NullableUnionConverterDecode/ptr            2.786k ±  4%      2.786k ±  1%       ~ (p=0.513 n=6)
NullableUnionConverterDecode/slice          2.719k ±  3%      2.718k ±  2%       ~ (p=1.000 n=6)
EmbeddedValDecode                           1.365k ±  2%      1.352k ±  1%       ~ (p=0.366 n=6)
EmbeddedPtrDecode                           1.352k ±  2%      1.364k ±  1%       ~ (p=0.738 n=6)
EmbeddedValEncode                           1.262k ±  7%      1.272k ±  7%       ~ (p=0.515 n=6)
EmbeddedPtrEncode                           1.263k ±  2%      1.238k ±  2%       ~ (p=0.065 n=6)
EnumArrayTextMarshalerEncode/10             5.118k ±  4%      5.124k ±  2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100            36.95k ±  0%      36.95k ±  0%       ~ (p=0.660 n=6)
EnumArrayTextMarshalerEncode/1000           358.5k ±  0%      358.8k ±  0%       ~ (p=0.065 n=6)
EnumEncode/symbols=3/index=0                1.204k ±  5%      1.207k ±  3%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2                1.238k ±  4%      1.243k ±  3%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=0              1.157k ±  1%      1.156k ±  3%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=99             5.429k ±  0%      5.426k ±  0%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/10                 19.92k ±  4%      20.13k ±  1%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/100                174.6k ±  1%      174.0k ±  1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000               2.142M ±  2%      2.174M ±  1%       ~ (p=0.093 n=6)
MapTextMarshalerEncode/10                   9.361k ±  1%      9.391k ±  1%       ~ (p=0.180 n=6)
MapTextMarshalerEncode/100                  69.18k ±  1%      69.13k ±  0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                 759.0k ±  1%      758.5k ±  0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/10                         12.17k ±  2%      12.08k ±  3%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                        94.77k ±  0%      94.79k ±  1%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                       947.1k ±  0%      946.9k ±  1%       ~ (p=0.818 n=6)
SuperheroDecode                             3.974k ±  1%      3.973k ±  0%       ~ (p=0.937 n=6)
SuperheroEncode                             3.271k ±  1%      3.274k ±  1%       ~ (p=0.699 n=6)
PartialSuperheroDecode                      1.723k ±  2%      1.709k ±  1%       ~ (p=0.418 n=6)
SuperheroGenericDecode                      41.54k ±  1%      41.34k ±  2%       ~ (p=0.589 n=6)
SuperheroReadNext                           15.68k ± 11%      15.65k ±  7%       ~ (p=0.589 n=6)
SuperheroGenericEncode                      30.63k ±  2%      30.51k ±  2%       ~ (p=0.485 n=6)
SuperheroWriteFlush                         2.847k ±  1%      2.846k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=10                              42.19k ±  1%      42.43k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=50                              183.2k ±  1%      182.0k ±  1%       ~ (p=0.394 n=6)
MapDecode/n=200                             810.7k ±  0%      813.8k ±  1%       ~ (p=0.015 n=6)
MapGenericDecode/n=10                       127.3k ±  1%      127.4k ±  3%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                       577.9k ±  1%      571.7k ±  1%       ~ (p=0.093 n=6)
MapGenericDecode/n=200                      2.354M ±  1%      2.359M ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/128                          70.68k ±  1%      70.29k ±  0%       ~ (p=0.041 n=6)
DecodeSlabSize/512                          65.95k ±  0%      65.90k ±  0%       ~ (p=0.394 n=6)
DecodeSlabSize/1024                         65.23k ±  0%      65.38k ±  0%       ~ (p=0.180 n=6)
DecodeSlabSize/4096                         64.91k ±  1%      65.17k ±  1%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                      50.01k ±  1%      49.98k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/512                      49.59k ±  0%      49.57k ±  0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/1024                     49.56k ±  0%      49.56k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                     49.53k ±  0%      49.53k ±  0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                       78.08k ±  0%      78.14k ±  0%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                       69.84k ±  1%      69.83k ±  1%       ~ (p=0.699 n=6)
DecodeReadBufSize/1024                      68.45k ±  1%      68.48k ±  1%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                      68.49k ±  0%      68.46k ±  1%       ~ (p=0.485 n=6)
NullableUnionPtrDecode                       980.1 ±  1%       968.2 ±  3%       ~ (p=0.374 n=6)
NullableUnionSliceDecode                    1.133k ±  2%      1.124k ±  2%       ~ (p=0.937 n=6)
SkipUnionRecordDecode                       1.642k ±  2%      1.643k ±  3%       ~ (p=0.974 n=6)
SkipRecursiveUnionDecode                    5.223k ±  0%      5.222k ±  0%       ~ (p=0.331 n=6)
RecursiveRecordDecode                       76.15k ±  1%      75.00k ±  0%  -1.51% (p=0.002 n=6)
RecursiveArrayDecode                        243.5k ±  1%      245.2k ±  1%       ~ (p=0.180 n=6)
ResolvedRecordDecode                        1.871k ±  1%      1.883k ±  1%       ~ (p=0.329 n=6)
RecursiveReadNext                           2.482M ±  6%      2.524M ±  6%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array                 2.594M ±  0%      2.601M ±  0%       ~ (p=0.240 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array              83.30M ±  0%      83.32M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                        85.68M ±  0%      85.71M ±  0%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                84.94k ±  2%      84.68k ±  2%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32               89.09k ±  2%      88.65k ±  2%       ~ (p=0.589 n=6)
UnionGenericDecode                          16.85k ±  2%      16.84k ±  1%       ~ (p=1.000 n=6)
UnionGenericEncode                          10.29k ±  2%      10.42k ±  3%       ~ (p=0.485 n=6)
UnionMapStructDecode                        13.59k ±  2%      13.49k ±  1%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/registered        3.948k ±  1%      3.937k ±  1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/unregistered      12.83k ±  3%      12.69k ±  2%       ~ (p=0.310 n=6)
CodecBuildDisableCaching                    49.71k ±  4%      50.00k ±  3%       ~ (p=0.310 n=6)
SchemaParse                                 546.7k ±  1%      541.1k ±  2%       ~ (p=0.310 n=6)
geomean                                     19.82k            19.82k        -0.00%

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
ArrayDecode_Int32_1B/n=1000                846.0 ±  1%       848.0 ±  0%       ~ (p=0.039 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                878.0 ±  0%       879.0 ±  7%       ~ (p=0.158 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              900.5 ±  0%       902.0 ±  0%       ~ (p=0.316 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                884.0 ±  0%       886.0 ±  0%       ~ (p=0.100 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                952.5 ±  0%       957.5 ±  0%  +0.52% (p=0.002 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.087Ki ±  1%     1.089Ki ±  7%       ~ (p=0.894 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 843.5 ±  1%       844.0 ±  0%       ~ (p=0.909 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 885.0 ±  1%       888.0 ±  6%       ~ (p=0.050 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=0.545 n=6)
ArrayDecode_String/n=1000                9.827Ki ±  0%     9.827Ki ±  2%       ~ (p=0.634 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  2%       ~ (p=1.000 n=6)
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            74.00 ±  1%       74.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.393Ki ±  0%       ~ (p=0.545 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.0 ±  0%       649.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.886Ki ±  0%     4.873Ki ±  0%       ~ (p=0.013 n=6)
MapTextUnmarshalerDecode/1000            96.70Ki ±  0%     97.03Ki ±  0%       ~ (p=0.167 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  2%     16.36Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.531Ki ±  0%       ~ (p=0.978 n=6)
MapTimeKeyEncode/1000                    35.04Ki ±  2%     34.47Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.50 ±  5%       10.00 ± 10%       ~ (p=0.545 n=6)
SuperheroGenericDecode                   2.022Ki ±  0%     2.022Ki ±  0%       ~ (p=0.983 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=0.494 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.750Ki ±  0%     2.750Ki ±  0%       ~ (p=0.812 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.589 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.787Ki ±  0%     7.784Ki ±  0%       ~ (p=0.496 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.206Ki ±  0%     3.205Ki ±  0%       ~ (p=0.641 n=6)
DecodeSlabSize/512                       2.703Ki ±  0%     2.703Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                      2.636Ki ±  0%     2.635Ki ±  0%       ~ (p=0.481 n=6)
DecodeSlabSize/4096                      2.631Ki ±  1%     2.640Ki ±  0%       ~ (p=0.292 n=6)
EncodeWriteBufSize/128                     91.00 ±  4%       89.50 ±  3%       ~ (p=0.080 n=6)
EncodeWriteBufSize/512                     72.50 ±  8%       72.50 ±  2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                    68.00 ±  3%       68.50 ±  2%       ~ (p=0.426 n=6)
EncodeWriteBufSize/4096                    18.00 ±  0%       18.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                    4.159Ki ±  0%     4.158Ki ±  0%       ~ (p=0.654 n=6)
DecodeReadBufSize/512                    3.986Ki ±  0%     3.986Ki ±  0%       ~ (p=0.634 n=6)
DecodeReadBufSize/1024                   4.391Ki ±  0%     4.391Ki ±  0%       ~ (p=0.851 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.359Ki ±  0%       ~ (p=0.844 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       3.000 ±  0%       ~ (p=0.455 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.364 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.805 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.835 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.057Ki ±  1%     8.064Ki ±  1%       ~ (p=0.909 n=6)
UnionConverterEncoderBuild/32            8.238Ki ±  1%     8.230Ki ±  1%       ~ (p=0.589 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.545 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     901.5 ±  0%       900.5 ±  0%       ~ (p=0.524 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.785Ki ±  0%       ~ (p=0.827 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.998 n=6)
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
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.021k ± 0%       ~ (p=0.182 n=6)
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
MapGenericDecode/n=200                   3.041k ± 0%     3.041k ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             52.50 ± 5%      52.50 ± 3%       ~ (p=0.835 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             203.0 ± 0%      202.0 ± 0%       ~ (p=0.567 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                -0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.510M ± 1%       1.508M ± 2%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        104.4k ± 2%       104.7k ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeHighEntropyLong       67.52k ± 3%       68.00k ± 3%       ~ (p=0.818 n=6)
geomean                               220.0k            220.6k       +0.26%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    36.87Ki ± 5%   35.87Ki ± 9%       ~ (p=0.058 n=6)
ZstdEncodeDecodeHighEntropyLong   36.51Ki ± 2%   36.71Ki ± 1%       ~ (p=0.413 n=6)
geomean                           60.95Ki        60.51Ki       -0.73%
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
Crc64/64KB             853.2k ± 0%       853.2k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.048 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.119 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.394 n=6)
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

pkg: github.com/iskorotkov/avro/v2/soe
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.033k ± 0%       1.032k ± 0%       ~ (p=0.725 n=6)
EncodeRecord             1.308k ± 2%       1.310k ± 2%       ~ (p=1.000 n=6)
AppendEncodeSmall         864.7 ± 3%        868.5 ± 2%       ~ (p=0.848 n=6)
AppendEncodeRecord       1.106k ± 2%       1.106k ± 3%       ~ (p=0.909 n=6)
geomean                  1.066k            1.068k       +0.13%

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
