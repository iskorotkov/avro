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
ArrayEncode_Int32_1B/n=10                   1.678k ±  0%      1.673k ±  4%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=100                  3.279k ±  0%      3.272k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                 21.90k ±  0%      21.92k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=10                   1.739k ±  1%      1.742k ±  1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=100                  3.935k ±  1%      3.928k ±  0%       ~ (p=0.368 n=6)
ArrayEncode_Int32_2B/n=1000                 28.37k ±  1%      28.40k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.054k ±  1%      2.056k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100                7.053k ±  0%      7.046k ±  0%       ~ (p=0.255 n=6)
ArrayEncode_Int32_Wide/n=1000               59.47k ±  0%      59.57k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=10                   1.698k ±  2%      1.724k ±  3%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=100                  3.266k ±  1%      3.280k ±  1%       ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=1000                 21.91k ±  0%      21.90k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=10                   1.744k ±  1%      1.743k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=100                  3.934k ±  0%      3.926k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=1000                 28.37k ±  0%      28.39k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=10                 2.495k ±  0%      2.496k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                11.25k ±  0%      11.25k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%      101.1k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                   3.128k ±  3%      3.115k ±  2%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=100                  5.509k ±  2%      5.530k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=1000                 35.24k ±  0%      35.22k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10                   3.190k ±  1%      3.166k ±  2%       ~ (p=0.554 n=6)
ArrayDecode_Int32_2B/n=100                  8.546k ±  1%      8.550k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 71.10k ±  1%      71.03k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10                 3.454k ±  1%      3.468k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=100                12.09k ±  0%      12.14k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=1000               111.6k ±  1%      111.6k ±  1%       ~ (p=0.623 n=6)
ArrayDecode_Int64_1B/n=10                   2.934k ±  1%      2.936k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                  5.548k ±  1%      5.518k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000                 34.78k ±  1%      34.69k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                   3.353k ±  1%      3.350k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=100                  8.711k ±  1%      8.702k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=1000                 73.49k ±  1%      73.54k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10                 4.314k ±  1%      4.304k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%      20.62k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=1000               196.6k ±  1%      196.3k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                    2.652k ±  1%      2.652k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                   4.472k ±  1%      4.481k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=1000                  26.31k ±  1%      26.42k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=10                    2.751k ±  1%      2.741k ±  2%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=100                   4.798k ±  1%      4.804k ±  1%       ~ (p=0.732 n=6)
ArrayDecode_Float64/n=1000                  29.14k ±  1%      29.08k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=10                       2.917k ±  2%      2.938k ±  2%       ~ (p=0.180 n=6)
ArrayDecode_Bool/n=100                      6.824k ±  1%      6.842k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                     48.98k ±  1%      48.99k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_String/n=10                     4.682k ±  2%      4.652k ±  2%       ~ (p=0.258 n=6)
ArrayDecode_String/n=100                    20.20k ±  1%      20.09k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000                   183.9k ±  1%      183.5k ±  0%       ~ (p=0.310 n=6)
UnionMapEncode/long                         3.022k ±  9%      3.204k ±  5%       ~ (p=0.180 n=6)
UnionMapEncode/string                       2.691k ±  7%      2.731k ±  8%       ~ (p=0.699 n=6)
TypeConvertersDecode/hit                     571.6 ±  1%       572.0 ±  1%       ~ (p=0.939 n=6)
TypeConvertersDecode/miss                    429.1 ±  0%       429.1 ± 15%       ~ (p=0.288 n=6)
GenericDecodeWithConverter                  5.102k ±  1%      5.121k ±  1%       ~ (p=0.394 n=6)
NullableUnionConverterDecode/ptr            2.789k ±  1%      2.787k ±  3%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/slice          2.711k ±  1%      2.724k ±  1%       ~ (p=0.132 n=6)
EmbeddedValDecode                           1.341k ±  2%      1.341k ±  2%       ~ (p=0.786 n=6)
EmbeddedPtrDecode                           1.351k ±  0%      1.366k ±  2%       ~ (p=0.041 n=6)
EmbeddedValEncode                           1.248k ±  9%      1.280k ±  4%       ~ (p=0.589 n=6)
EmbeddedPtrEncode                           1.248k ±  2%      1.261k ±  2%       ~ (p=0.513 n=6)
EnumArrayTextMarshalerEncode/10             5.123k ±  1%      5.099k ±  1%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/100            36.94k ±  0%      36.93k ±  0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000           358.7k ±  1%      359.1k ±  1%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=0                1.201k ±  5%      1.214k ±  6%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2                1.241k ±  4%      1.258k ±  5%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0              1.158k ±  2%      1.156k ±  4%       ~ (p=0.699 n=6)
EnumEncode/symbols=100/index=99             5.430k ±  1%      5.436k ±  0%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/10                 20.03k ±  4%      19.84k ±  1%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/100                175.3k ±  5%      173.6k ±  2%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/1000               2.151M ±  3%      2.147M ±  4%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                   9.366k ±  1%      9.367k ±  1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                  69.18k ±  0%      69.09k ±  0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000                 758.3k ±  1%      758.1k ±  1%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         12.10k ±  2%      12.09k ±  6%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                        94.82k ±  0%      94.88k ±  0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/1000                       948.8k ±  0%      948.8k ±  0%       ~ (p=1.000 n=6)
SuperheroDecode                             3.974k ±  1%      3.962k ±  1%       ~ (p=0.093 n=6)
SuperheroEncode                             3.280k ±  1%      3.277k ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                      1.722k ±  1%      1.721k ±  1%       ~ (p=0.857 n=6)
SuperheroGenericDecode                      41.16k ±  1%      41.40k ±  2%       ~ (p=0.485 n=6)
SuperheroReadNext                           15.64k ±  7%      15.76k ±  3%       ~ (p=1.000 n=6)
SuperheroGenericEncode                      30.59k ±  1%      30.74k ±  1%       ~ (p=0.485 n=6)
SuperheroWriteFlush                         2.863k ±  1%      2.865k ±  1%       ~ (p=0.677 n=6)
MapDecode/n=10                              42.38k ±  1%      42.19k ±  1%       ~ (p=0.485 n=6)
MapDecode/n=50                              182.2k ±  1%      182.2k ±  1%       ~ (p=0.818 n=6)
MapDecode/n=200                             816.4k ±  1%      813.8k ±  1%       ~ (p=0.310 n=6)
MapGenericDecode/n=10                       128.0k ±  2%      127.8k ±  2%       ~ (p=0.937 n=6)
MapGenericDecode/n=50                       572.8k ±  1%      571.9k ±  1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                      2.356M ±  1%      2.370M ±  1%       ~ (p=0.310 n=6)
DecodeSlabSize/128                          70.53k ±  1%      70.52k ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/512                          66.03k ±  1%      65.99k ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                         65.54k ±  1%      65.53k ±  1%       ~ (p=0.699 n=6)
DecodeSlabSize/4096                         65.22k ±  0%      65.00k ±  1%       ~ (p=0.132 n=6)
EncodeWriteBufSize/128                      50.03k ±  0%      50.09k ±  0%       ~ (p=0.132 n=6)
EncodeWriteBufSize/512                      49.63k ±  0%      49.62k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/1024                     49.60k ±  0%      49.60k ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                     49.59k ±  1%      49.56k ±  0%       ~ (p=0.310 n=6)
DecodeReadBufSize/128                       77.93k ±  0%      77.90k ±  0%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                       69.85k ±  0%      69.80k ±  1%       ~ (p=0.937 n=6)
DecodeReadBufSize/1024                      68.40k ±  1%      68.84k ±  1%  +0.64% (p=0.009 n=6)
DecodeReadBufSize/4096                      68.52k ±  1%      68.12k ±  1%       ~ (p=0.180 n=6)
NullableUnionPtrDecode                       991.9 ±  2%       980.4 ±  1%       ~ (p=0.738 n=6)
NullableUnionSliceDecode                    1.111k ±  2%      1.111k ±  2%       ~ (p=1.000 n=6)
SkipUnionRecordDecode                       1.642k ±  2%      1.642k ±  2%       ~ (p=0.699 n=6)
SkipRecursiveUnionDecode                    5.223k ±  1%      5.227k ±  1%       ~ (p=0.394 n=6)
RecursiveRecordDecode                       75.35k ±  2%      75.19k ±  2%       ~ (p=0.937 n=6)
RecursiveArrayDecode                        243.5k ±  3%      243.6k ±  1%       ~ (p=0.818 n=6)
ResolvedRecordDecode                        1.884k ±  0%      1.883k ±  1%       ~ (p=0.372 n=6)
RecursiveReadNext                           2.486M ± 14%      2.470M ±  4%       ~ (p=0.818 n=6)
LargeBlockDecode/long_array                 2.606M ±  1%      2.606M ±  1%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array              83.33M ±  0%      83.33M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                        85.72M ±  0%      85.74M ±  0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                85.67k ±  3%      85.53k ±  2%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32               89.02k ±  1%      89.15k ±  2%       ~ (p=0.818 n=6)
UnionGenericDecode                          16.87k ±  1%      16.87k ±  2%       ~ (p=0.818 n=6)
UnionGenericEncode                          10.27k ±  1%      10.12k ±  3%       ~ (p=0.093 n=6)
UnionMapStructDecode                        13.49k ±  2%      13.52k ±  1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered        3.918k ±  1%      3.937k ±  1%       ~ (p=0.485 n=6)
UnionResolvedStructDecode/unregistered      12.73k ±  1%      12.68k ±  0%       ~ (p=0.093 n=6)
CodecBuildDisableCaching                    50.99k ±  4%      50.03k ±  2%       ~ (p=0.132 n=6)
SchemaParse                                 545.4k ±  1%      546.0k ±  1%       ~ (p=0.485 n=6)
geomean                                     19.80k            19.82k        +0.07%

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
ArrayDecode_Int32_1B/n=1000                849.0 ±  0%       850.5 ±  0%       ~ (p=0.784 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                883.0 ±  0%       885.0 ±  0%       ~ (p=0.455 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              909.5 ±  0%       909.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                890.0 ±  0%       892.5 ±  1%       ~ (p=0.297 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                967.5 ±  1%       969.5 ±  1%       ~ (p=0.329 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.107Ki ±  6%     1.114Ki ±  1%       ~ (p=0.656 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 844.0 ±  0%       846.5 ±  0%       ~ (p=0.361 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 888.0 ±  0%       890.0 ±  0%       ~ (p=0.050 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    826.0 ±  0%       826.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=100                 1.801Ki ±  0%     1.801Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.907Ki ±  1%     9.897Ki ±  1%       ~ (p=0.316 n=6)
UnionMapEncode/long                        3.000 ± 33%       3.000 ±  0%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            74.00 ±  1%       73.50 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000        4.393Ki ±  0%     4.393Ki ±  0%       ~ (p=0.740 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  5%       20.00 ±  5%       ~ (p=0.242 n=6)
MapTextUnmarshalerDecode/10                648.0 ±  0%       648.0 ±  0%       ~ (p=0.688 n=6)
MapTextUnmarshalerDecode/100             4.883Ki ±  0%     4.883Ki ±  0%       ~ (p=0.550 n=6)
MapTextUnmarshalerDecode/1000            96.89Ki ±  0%     96.87Ki ±  0%       ~ (p=0.301 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  2%     16.17Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.530Ki ±  0%       ~ (p=0.675 n=6)
MapTimeKeyEncode/1000                    35.61Ki ±  3%     35.04Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ± 10%       10.50 ±  5%       ~ (p=0.545 n=6)
SuperheroGenericDecode                   2.020Ki ±  0%     2.019Ki ±  0%       ~ (p=0.455 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.749Ki ±  0%     2.750Ki ±  0%       ~ (p=0.779 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.23Ki ±  0%       ~ (p=0.264 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.69Ki ±  0%       ~ (p=0.297 n=6)
MapGenericDecode/n=10                    7.779Ki ±  0%     7.782Ki ±  0%       ~ (p=0.827 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.15Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.6Ki ±  0%     149.6Ki ±  0%       ~ (p=0.545 n=6)
DecodeSlabSize/128                       3.208Ki ±  0%     3.207Ki ±  0%       ~ (p=0.955 n=6)
DecodeSlabSize/512                       2.705Ki ±  0%     2.707Ki ±  0%       ~ (p=0.567 n=6)
DecodeSlabSize/1024                      2.642Ki ±  0%     2.638Ki ±  0%       ~ (p=0.022 n=6)
DecodeSlabSize/4096                      2.639Ki ±  1%     2.636Ki ±  1%       ~ (p=0.942 n=6)
EncodeWriteBufSize/128                     97.50 ±  5%       97.00 ±  3%       ~ (p=0.974 n=6)
EncodeWriteBufSize/512                     78.00 ±  4%       77.50 ±  3%       ~ (p=0.859 n=6)
EncodeWriteBufSize/1024                    73.50 ±  2%       73.50 ±  6%       ~ (p=0.784 n=6)
EncodeWriteBufSize/4096                    19.50 ±  3%       19.00 ±  5%       ~ (p=0.232 n=6)
DecodeReadBufSize/128                    4.162Ki ±  0%     4.161Ki ±  0%       ~ (p=0.489 n=6)
DecodeReadBufSize/512                    3.987Ki ±  0%     3.987Ki ±  0%       ~ (p=0.998 n=6)
DecodeReadBufSize/1024                   4.392Ki ±  0%     4.394Ki ±  0%       ~ (p=0.145 n=6)
DecodeReadBufSize/4096                   7.361Ki ±  0%     7.360Ki ±  0%       ~ (p=0.952 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.325 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.652 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.697 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.470 n=6)
UnionConverterEncoderBuild/2             8.060Ki ±  1%     8.059Ki ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32            8.231Ki ±  0%     8.230Ki ±  1%       ~ (p=0.626 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=0.719 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       917.5 ±  0%       917.5 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     901.0 ±  0%       901.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.785Ki ±  0%       ~ (p=0.182 n=6)
SchemaParse                              39.92Ki ±  0%     39.94Ki ±  0%       ~ (p=0.056 n=6)
geomean                                                ²                  +0.04%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt     │               head.txt                │
                                       │    allocs/op    │   allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±   0%      5.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±   0%      6.000 ±   0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±   0%      27.00 ±   0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±   0%      1.000 ±   0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±   0%      1.000 ±   0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±   0%      8.000 ±   0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±   0%      3.000 ±   0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±   0%      1.000 ±   0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±   0%      1.000 ±   0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±   0%      12.00 ±   0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±   0%      102.0 ±   0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±   0%     1.002k ±   0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±   0%      36.00 ±   0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±   0%      306.0 ±   0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.021k ±   0%     3.020k ±   0%       ~ (p=0.061 n=6)
MapTextMarshalerEncode/10                 14.00 ±   0%      14.00 ±   0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±   0%      104.0 ±   0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±   0%     1.004k ±   0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±   0%      4.000 ±   0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     5.000 ±   0%      5.000 ±   0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±   0%      1.000 ±   0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±   0%      60.00 ±   0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±   0%      28.00 ±   0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±   0%      1.000 ±   0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            57.00 ±   0%      57.00 ±   0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±   0%      218.0 ±   0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±   0%      830.0 ±   0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ±   0%      177.0 ±   0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ±   0%      778.0 ±   0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.041k ±   0%     3.041k ±   0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                        26.00 ±   0%      26.00 ±   0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±   0%      6.000 ±   0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±   0%      3.000 ±   0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 100%      1.000 ± 100%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                    0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±   0%      29.00 ±   0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ±   0%      12.00 ±   0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    9.000 ±   0%      9.000 ±   0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    8.000 ±   0%      8.000 ±   0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±   0%      100.0 ±   0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±   0%      123.0 ±   0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±   0%      0.000 ±   0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±   0%     4.398k ±   0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±   0%      2.000 ±   0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ±   4%      53.00 ±   4%       ~ (p=0.652 n=6)
LargeBlockDecode/generic_array           100.0k ±   0%     100.0k ±   0%       ~ (p=0.697 n=6)
LargeBlockDecode/map                     100.8k ±   0%     100.8k ±   0%       ~ (p=0.470 n=6)
UnionConverterEncoderBuild/2              202.0 ±   0%      202.0 ±   0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ±   0%      202.0 ±   0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ±   0%      24.00 ±   0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±   0%      1.000 ±   0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±   0%      19.00 ±   0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±   0%      3.000 ±   0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±   0%      17.00 ±   0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±   0%      70.00 ±   0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±   0%      738.0 ±   0%       ~ (p=1.000 n=6) ¹
geomean                                                ²                  -0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.509M ± 1%       1.516M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        104.1k ± 2%       104.2k ± 2%       ~ (p=1.000 n=6)
ZstdEncodeDecodeHighEntropyLong       67.03k ± 2%       67.54k ± 2%       ~ (p=0.310 n=6)
geomean                               219.2k            220.1k       +0.42%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 24%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    37.30Ki ± 5%   37.52Ki ±  3%       ~ (p=0.677 n=6)
ZstdEncodeDecodeHighEntropyLong   36.79Ki ± 2%   36.51Ki ±  2%       ~ (p=0.589 n=6)
geomean                           61.35Ki        61.31Ki        -0.06%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     5.000 ± 0%   5.000 ± 20%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           3.107        3.107        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.2k ± 0%       853.4k ± 0%       ~ (p=0.310 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.180 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.290 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.240 n=6)
Sum/LittleEndian       53.35k ± 0%       53.32k ± 0%       ~ (p=0.180 n=6)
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
