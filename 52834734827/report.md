## Benchmark report

**No change over 3%**

`c9fb4f2` (base) vs `c9fb4f2` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                       │    base.txt     │               head.txt                │
                                       │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10                   1.664k ±  2%      1.669k ±  2%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100                  3.274k ±  0%      3.270k ±  0%       ~ (p=0.558 n=6)
ArrayEncode_Int32_1B/n=1000                 21.87k ±  0%      21.88k ±  0%       ~ (p=0.667 n=6)
ArrayEncode_Int32_2B/n=10                   1.727k ±  1%      1.732k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                  3.920k ±  0%      3.925k ±  0%       ~ (p=0.329 n=6)
ArrayEncode_Int32_2B/n=1000                 28.36k ±  0%      28.34k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=10                 2.052k ±  1%      2.048k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100                7.046k ±  0%      7.045k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=1000               59.50k ±  0%      59.39k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=10                   1.674k ±  3%      1.669k ±  2%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=100                  3.268k ±  0%      3.256k ±  0%  -0.38% (p=0.009 n=6)
ArrayEncode_Int64_1B/n=1000                 21.88k ±  0%      21.87k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=10                   1.728k ±  0%      1.728k ±  0%       ~ (p=0.665 n=6)
ArrayEncode_Int64_2B/n=100                  3.919k ±  0%      3.923k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%      28.32k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10                 2.490k ±  0%      2.487k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%      11.25k ±  0%       ~ (p=0.563 n=6)
ArrayEncode_Int64_Wide/n=1000               101.0k ±  0%      101.1k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=10                   3.080k ±  4%      3.080k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100                  5.531k ±  0%      5.524k ±  0%       ~ (p=0.457 n=6)
ArrayDecode_Int32_1B/n=1000                 35.13k ±  0%      35.19k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10                   3.165k ±  1%      3.156k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=100                  8.553k ±  0%      8.548k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=1000                 70.93k ±  0%      70.79k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                 3.452k ±  2%      3.447k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=100                12.13k ±  0%      12.12k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=1000               111.2k ±  0%      111.4k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=10                   2.922k ±  1%      2.917k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100                  5.525k ±  1%      5.520k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000                 34.63k ±  1%      34.69k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                   3.333k ±  1%      3.323k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                  8.713k ±  0%      8.710k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000                 73.06k ±  1%      73.14k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                 4.291k ±  0%      4.281k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=100                20.60k ±  0%      20.61k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000               196.0k ±  0%      196.5k ±  0%       ~ (p=0.041 n=6)
ArrayDecode_Float32/n=10                    2.630k ±  2%      2.632k ±  2%       ~ (p=0.619 n=6)
ArrayDecode_Float32/n=100                   4.463k ±  1%      4.486k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Float32/n=1000                  26.40k ±  1%      26.34k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                    2.741k ±  2%      2.732k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=100                   4.800k ±  0%      4.836k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=1000                  29.06k ±  1%      28.89k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Bool/n=10                       2.903k ±  1%      2.904k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                      6.830k ±  1%      6.825k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=1000                     48.59k ±  1%      48.66k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=10                     4.636k ±  1%      4.619k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=100                    20.17k ±  0%      20.17k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_String/n=1000                   182.0k ±  1%      182.9k ±  1%       ~ (p=0.310 n=6)
UnionMapEncode/long                         2.975k ±  6%      2.935k ±  5%       ~ (p=1.000 n=6)
UnionMapEncode/string                       2.641k ±  3%      2.629k ±  3%       ~ (p=0.589 n=6)
TypeConvertersDecode/hit                     572.0 ±  1%       573.0 ±  2%       ~ (p=0.699 n=6)
TypeConvertersDecode/miss                    428.8 ± 15%       428.9 ± 15%       ~ (p=0.799 n=6)
GenericDecodeWithConverter                  5.074k ±  1%      5.076k ±  1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr            2.767k ±  1%      2.772k ±  0%       ~ (p=0.290 n=6)
NullableUnionConverterDecode/slice          2.698k ±  0%      2.705k ±  1%       ~ (p=0.045 n=6)
EmbeddedValDecode                           1.337k ±  2%      1.337k ±  2%       ~ (p=0.937 n=6)
EmbeddedPtrDecode                           1.346k ±  2%      1.358k ±  1%       ~ (p=0.240 n=6)
EmbeddedValEncode                           1.254k ±  2%      1.254k ±  2%       ~ (p=0.485 n=6)
EmbeddedPtrEncode                           1.257k ±  2%      1.256k ±  2%       ~ (p=0.558 n=6)
EnumArrayTextMarshalerEncode/10             5.050k ±  1%      5.068k ±  1%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/100            36.82k ±  0%      36.88k ±  0%       ~ (p=0.180 n=6)
EnumArrayTextMarshalerEncode/1000           357.8k ±  0%      357.8k ±  0%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=0                1.168k ±  5%      1.192k ±  6%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2                1.218k ±  2%      1.225k ±  6%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0              1.157k ±  2%      1.156k ±  3%       ~ (p=0.377 n=6)
EnumEncode/symbols=100/index=99             5.393k ±  0%      5.398k ±  0%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/10                 19.64k ±  1%      19.56k ±  2%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100                172.9k ±  3%      167.4k ±  4%       ~ (p=0.132 n=6)
MapTextUnmarshalerDecode/1000               2.115M ±  2%      2.093M ±  3%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/10                   9.302k ±  1%      9.297k ±  1%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/100                  68.99k ±  1%      69.04k ±  0%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/1000                 755.5k ±  0%      755.3k ±  0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                         11.98k ±  2%      11.90k ±  2%       ~ (p=0.180 n=6)
MapTimeKeyEncode/100                        94.54k ±  0%      94.70k ±  0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/1000                       944.3k ±  0%      943.4k ±  0%       ~ (p=0.485 n=6)
SuperheroDecode                             3.933k ±  1%      3.911k ±  1%       ~ (p=0.065 n=6)
SuperheroEncode                             3.258k ±  1%      3.251k ±  1%       ~ (p=0.132 n=6)
PartialSuperheroDecode                      1.690k ±  1%      1.690k ±  1%       ~ (p=0.571 n=6)
SuperheroGenericDecode                      40.85k ±  1%      40.66k ±  2%       ~ (p=1.000 n=6)
SuperheroReadNext                           15.49k ±  2%      15.48k ±  7%       ~ (p=1.000 n=6)
SuperheroGenericEncode                      30.40k ±  2%      30.26k ±  1%       ~ (p=0.818 n=6)
SuperheroWriteFlush                         2.856k ±  1%      2.849k ±  1%       ~ (p=0.093 n=6)
MapDecode/n=10                              41.52k ±  1%      41.66k ±  1%       ~ (p=0.699 n=6)
MapDecode/n=50                              181.8k ±  1%      181.9k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=200                             811.7k ±  0%      811.3k ±  0%       ~ (p=0.699 n=6)
MapGenericDecode/n=10                       124.5k ±  2%      125.4k ±  1%       ~ (p=0.485 n=6)
MapGenericDecode/n=50                       573.0k ±  2%      573.1k ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                      2.353M ±  1%      2.345M ±  1%       ~ (p=0.699 n=6)
DecodeSlabSize/128                          69.69k ±  1%      69.64k ±  0%       ~ (p=0.699 n=6)
DecodeSlabSize/512                          65.47k ±  0%      65.42k ±  0%       ~ (p=0.310 n=6)
DecodeSlabSize/1024                         65.01k ±  0%      64.83k ±  1%       ~ (p=0.240 n=6)
DecodeSlabSize/4096                         64.61k ±  0%      64.45k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/128                      49.55k ±  0%      49.65k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/512                      49.36k ±  0%      49.37k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/1024                     49.35k ±  0%      49.36k ±  0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/4096                     49.34k ±  0%      49.35k ±  0%       ~ (p=0.310 n=6)
DecodeReadBufSize/128                       77.14k ±  1%      77.35k ±  0%       ~ (p=0.132 n=6)
DecodeReadBufSize/512                       69.26k ±  1%      69.54k ±  0%       ~ (p=0.180 n=6)
DecodeReadBufSize/1024                      68.02k ±  0%      68.09k ±  0%       ~ (p=0.310 n=6)
DecodeReadBufSize/4096                      67.83k ±  0%      67.82k ±  0%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                       979.0 ±  1%       967.0 ±  2%       ~ (p=0.290 n=6)
NullableUnionSliceDecode                    1.132k ±  2%      1.132k ±  2%       ~ (p=0.900 n=6)
SkipUnionRecordDecode                       1.637k ±  1%      1.613k ±  3%       ~ (p=0.281 n=6)
SkipRecursiveUnionDecode                    5.211k ±  0%      5.200k ±  0%       ~ (p=1.000 n=6)
RecursiveRecordDecode                       75.36k ±  1%      75.06k ±  2%       ~ (p=0.065 n=6)
RecursiveArrayDecode                        242.8k ±  0%      245.0k ±  1%  +0.91% (p=0.004 n=6)
ResolvedRecordDecode                        1.882k ±  1%      1.882k ±  0%       ~ (p=0.952 n=6)
RecursiveReadNext                           2.489M ±  3%      2.433M ±  3%       ~ (p=0.132 n=6)
LargeBlockDecode/long_array                 2.597M ±  0%      2.594M ±  1%       ~ (p=0.394 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.132 n=6)
LargeBlockDecode/generic_array              83.41M ±  0%      83.36M ±  0%       ~ (p=0.394 n=6)
LargeBlockDecode/map                        85.74M ±  0%      85.75M ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2                85.47k ±  1%      86.37k ±  2%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/32               85.83k ±  2%      85.04k ±  4%       ~ (p=0.818 n=6)
UnionGenericDecode                          16.68k ±  1%      16.60k ±  1%       ~ (p=0.310 n=6)
UnionGenericEncode                          10.23k ±  3%      10.08k ±  2%       ~ (p=0.041 n=6)
UnionMapStructDecode                        13.50k ±  2%      13.43k ±  3%       ~ (p=0.394 n=6)
UnionResolvedStructDecode/registered        3.853k ±  1%      3.839k ±  1%       ~ (p=0.180 n=6)
UnionResolvedStructDecode/unregistered      12.58k ±  0%      12.58k ±  2%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                    50.11k ±  2%      49.94k ±  3%       ~ (p=0.937 n=6)
SchemaParse                                 540.6k ±  1%      539.7k ±  1%       ~ (p=0.485 n=6)
geomean                                     19.69k            19.67k        -0.10%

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
ArrayDecode_Int32_1B/n=1000                832.0 ±  0%       832.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                851.5 ±  1%       851.5 ±  0%       ~ (p=0.965 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              865.0 ±  0%       865.5 ±  0%       ~ (p=0.407 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.0 ±  0%       856.0 ±  0%       ~ (p=0.113 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                896.0 ±  0%       898.0 ±  0%       ~ (p=0.011 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              994.0 ±  0%       997.0 ±  0%       ~ (p=0.019 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 829.0 ±  0%       830.0 ±  0%       ~ (p=0.567 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 855.5 ±  0%       855.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ±  0%       818.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.457Ki ±  0%     9.454Ki ±  0%       ~ (p=0.764 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.345Ki ±  0%     4.345Ki ±  0%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.885Ki ±  0%     4.884Ki ±  0%       ~ (p=0.619 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.82Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.25Ki ±  0%     15.29Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.501Ki ±  0%     2.501Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    30.62Ki ±  2%     30.62Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            50.00 ±  0%       50.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.009Ki ±  0%     2.007Ki ±  0%       ~ (p=0.132 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.734Ki ±  0%     2.735Ki ±  0%       ~ (p=0.537 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.848 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.762Ki ±  0%     7.764Ki ±  0%       ~ (p=0.569 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.12Ki ±  0%       ~ (p=0.606 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.727 n=6)
DecodeSlabSize/128                       3.172Ki ±  0%     3.172Ki ±  0%       ~ (p=0.818 n=6)
DecodeSlabSize/512                       2.672Ki ±  0%     2.672Ki ±  0%       ~ (p=0.727 n=6)
DecodeSlabSize/1024                      2.606Ki ±  0%     2.605Ki ±  0%       ~ (p=0.119 n=6)
DecodeSlabSize/4096                      2.603Ki ±  0%     2.604Ki ±  0%       ~ (p=0.896 n=6)
EncodeWriteBufSize/128                     53.50 ±  5%       55.00 ±  4%       ~ (p=0.100 n=6)
EncodeWriteBufSize/512                     43.00 ±  2%       43.00 ±  2%       ~ (p=0.636 n=6)
EncodeWriteBufSize/1024                    40.50 ±  4%       41.00 ±  2%       ~ (p=0.494 n=6)
EncodeWriteBufSize/4096                    11.00 ±  9%       11.00 ±  9%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.121Ki ±  0%     4.121Ki ±  0%       ~ (p=0.998 n=6)
DecodeReadBufSize/512                    3.955Ki ±  0%     3.955Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.360Ki ±  0%     4.360Ki ±  0%       ~ (p=0.864 n=6)
DecodeReadBufSize/4096                   7.330Ki ±  0%     7.330Ki ±  0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.42Ki ±  0%       ~ (p=0.613 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.803 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.838 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.063Ki ±  0%     8.057Ki ±  1%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32            8.168Ki ±  0%     8.158Ki ±  0%       ~ (p=0.123 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ±  0%       915.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     898.0 ±  0%       899.0 ±  0%       ~ (p=0.567 n=6)
CodecBuildDisableCaching                 3.777Ki ±  0%     3.776Ki ±  0%       ~ (p=0.242 n=6)
SchemaParse                              39.94Ki ±  0%     39.93Ki ±  0%       ~ (p=0.203 n=6)
geomean                                                ²                  +0.04%               ²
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
DecodeSlabSize/128                        25.00 ± 0%      25.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      122.0 ± 0%      122.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             53.00 ± 6%      53.00 ± 2%       ~ (p=0.777 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.519M ± 1%       1.506M ± 1%  -0.81% (p=0.002 n=6)
ZstdEncodeDecodeLowEntropyLong        104.3k ± 1%       103.8k ± 0%       ~ (p=0.240 n=6)
ZstdEncodeDecodeHighEntropyLong       66.76k ± 1%       67.16k ± 2%       ~ (p=0.485 n=6)
geomean                               219.5k            219.0k       -0.25%

                                │    base.txt    │              head.txt               │
                                │      B/op      │     B/op       vs base              │
DeflateEncode                     108.64Ki ± 10%   97.60Ki ± 11%       ~ (p=0.080 n=6)
ZstdEncodeDecodeLowEntropyLong     28.65Ki ±  3%   29.14Ki ±  3%       ~ (p=0.461 n=6)
ZstdEncodeDecodeHighEntropyLong    34.44Ki ±  1%   34.55Ki ±  2%       ~ (p=0.818 n=6)
geomean                            47.50Ki         46.15Ki        -2.86%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.310 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.723 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.180 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.589 n=6)
geomean                70.44k            70.44k       -0.00%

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
EncodeSmall              1.043k ± 2%       1.047k ± 1%       ~ (p=0.818 n=6)
EncodeRecord             1.333k ± 3%       1.327k ± 2%       ~ (p=0.461 n=6)
AppendEncodeSmall         868.0 ± 3%        868.1 ± 3%       ~ (p=0.942 n=6)
AppendEncodeRecord       1.111k ± 2%       1.111k ± 2%       ~ (p=1.000 n=6)
geomean                  1.076k            1.076k       -0.01%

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
