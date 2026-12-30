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
ArrayEncode_Int32_1B/n=10                   1.675k ±  2%      1.674k ±  3%       ~ (p=0.974 n=6)
ArrayEncode_Int32_1B/n=100                  3.266k ±  0%      3.268k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=1000                 21.90k ±  0%      21.88k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=10                   1.726k ±  2%      1.733k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=100                  3.914k ±  0%      3.925k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=1000                 28.38k ±  0%      28.38k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.060k ±  1%      2.058k ±  1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=100                7.045k ±  0%      7.047k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=1000               59.44k ±  0%      59.42k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10                   1.694k ±  5%      1.717k ±  3%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=100                  3.265k ±  1%      3.268k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000                 21.89k ±  0%      21.89k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=10                   1.730k ±  1%      1.730k ±  3%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=100                  3.923k ±  1%      3.922k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                 28.35k ±  0%      28.38k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=10                 2.498k ±  1%      2.497k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100                11.26k ±  0%      11.27k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000               101.1k ±  0%      101.2k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                   3.103k ±  2%      3.149k ±  1%       ~ (p=0.093 n=6)
ArrayDecode_Int32_1B/n=100                  5.528k ±  2%      5.523k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000                 35.12k ±  0%      35.24k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10                   3.179k ±  2%      3.187k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=100                  8.554k ±  0%      8.536k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=1000                 71.05k ±  1%      71.06k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10                 3.462k ±  1%      3.464k ±  2%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=100                12.09k ±  1%      12.12k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  0%      111.5k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                   2.931k ±  2%      2.936k ±  1%       ~ (p=0.665 n=6)
ArrayDecode_Int64_1B/n=100                  5.533k ±  1%      5.528k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000                 34.64k ±  0%      34.64k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10                   3.358k ±  0%      3.348k ±  2%       ~ (p=0.416 n=6)
ArrayDecode_Int64_2B/n=100                  8.709k ±  0%      8.707k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=1000                 73.38k ±  1%      73.32k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10                 4.301k ±  1%      4.303k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                20.64k ±  1%      20.65k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000               196.5k ±  0%      196.6k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                    2.650k ±  1%      2.667k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100                   4.476k ±  1%      4.461k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000                  26.37k ±  1%      26.26k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                    2.774k ±  1%      2.759k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=100                   4.809k ±  1%      4.809k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000                  29.05k ±  0%      29.04k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                       2.943k ±  1%      2.933k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=100                      6.811k ±  0%      6.812k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                     48.94k ±  1%      48.92k ±  1%       ~ (p=0.732 n=6)
ArrayDecode_String/n=10                     4.663k ±  1%      4.631k ±  3%       ~ (p=0.589 n=6)
ArrayDecode_String/n=100                    20.07k ±  1%      20.15k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_String/n=1000                   183.2k ±  0%      182.8k ±  1%       ~ (p=0.485 n=6)
UnionMapEncode/long                         3.087k ±  3%      3.111k ±  6%       ~ (p=1.000 n=6)
UnionMapEncode/string                       2.679k ±  7%      2.759k ±  4%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                     574.5 ± 12%       576.4 ±  6%       ~ (p=0.394 n=6)
TypeConvertersDecode/miss                    429.2 ± 15%       429.1 ±  0%       ~ (p=0.113 n=6)
GenericDecodeWithConverter                  5.104k ±  1%      5.102k ±  1%       ~ (p=0.974 n=6)
NullableUnionConverterDecode/ptr            2.784k ±  3%      2.783k ±  3%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/slice          2.716k ±  3%      2.702k ±  4%       ~ (p=0.853 n=6)
EmbeddedValDecode                           1.364k ±  2%      1.362k ±  2%       ~ (p=0.589 n=6)
EmbeddedPtrDecode                           1.363k ±  3%      1.349k ±  3%       ~ (p=0.104 n=6)
EmbeddedValEncode                           1.238k ±  8%      1.305k ±  6%       ~ (p=0.180 n=6)
EmbeddedPtrEncode                           1.260k ±  2%      1.260k ±  4%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/10             5.133k ±  1%      5.137k ±  1%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100            36.93k ±  0%      37.05k ±  0%       ~ (p=0.015 n=6)
EnumArrayTextMarshalerEncode/1000           358.6k ±  0%      358.5k ±  0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                1.181k ±  5%      1.175k ±  6%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2                1.230k ±  4%      1.230k ±  5%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0              1.145k ±  2%      1.147k ±  2%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=99             5.424k ±  0%      5.429k ±  0%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/10                 19.86k ±  3%      19.86k ±  1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100                173.6k ±  1%      174.5k ±  5%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000               2.165M ±  3%      2.096M ±  4%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/10                   9.358k ±  1%      9.376k ±  5%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/100                  69.19k ±  0%      69.17k ±  0%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000                 757.0k ±  1%      756.5k ±  0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/10                         12.05k ±  1%      12.03k ±  3%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                        94.93k ±  0%      94.72k ±  0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/1000                       947.2k ±  0%      946.7k ±  0%       ~ (p=0.818 n=6)
SuperheroDecode                             3.962k ±  1%      3.953k ±  1%       ~ (p=1.000 n=6)
SuperheroEncode                             3.261k ±  1%      3.272k ±  1%       ~ (p=0.589 n=6)
PartialSuperheroDecode                      1.721k ±  1%      1.696k ±  1%       ~ (p=0.015 n=6)
SuperheroGenericDecode                      41.50k ±  1%      41.46k ±  2%       ~ (p=1.000 n=6)
SuperheroReadNext                           15.45k ± 12%      15.65k ±  3%       ~ (p=0.485 n=6)
SuperheroGenericEncode                      30.60k ±  2%      30.58k ±  2%       ~ (p=0.818 n=6)
SuperheroWriteFlush                         2.850k ±  2%      2.845k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=10                              42.03k ±  1%      41.98k ±  0%       ~ (p=0.937 n=6)
MapDecode/n=50                              180.5k ±  2%      182.0k ±  1%       ~ (p=0.180 n=6)
MapDecode/n=200                             812.2k ±  2%      808.7k ±  1%       ~ (p=0.180 n=6)
MapGenericDecode/n=10                       127.8k ±  1%      127.4k ±  3%       ~ (p=0.937 n=6)
MapGenericDecode/n=50                       576.2k ±  2%      572.0k ±  1%       ~ (p=0.699 n=6)
MapGenericDecode/n=200                      2.375M ±  1%      2.351M ±  2%       ~ (p=0.240 n=6)
DecodeSlabSize/128                          70.33k ±  2%      70.31k ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/512                          65.75k ±  0%      66.05k ±  1%       ~ (p=0.180 n=6)
DecodeSlabSize/1024                         65.40k ±  0%      65.18k ±  0%       ~ (p=0.041 n=6)
DecodeSlabSize/4096                         64.86k ±  0%      65.10k ±  1%       ~ (p=0.290 n=6)
EncodeWriteBufSize/128                      49.97k ±  0%      49.97k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/512                      49.58k ±  0%      49.58k ±  0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/1024                     49.61k ±  0%      49.55k ±  0%       ~ (p=0.065 n=6)
EncodeWriteBufSize/4096                     49.52k ±  0%      49.53k ±  0%       ~ (p=0.589 n=6)
DecodeReadBufSize/128                       77.79k ±  1%      77.94k ±  1%       ~ (p=0.394 n=6)
DecodeReadBufSize/512                       69.60k ±  1%      70.07k ±  1%       ~ (p=0.015 n=6)
DecodeReadBufSize/1024                      68.37k ±  1%      68.35k ±  1%       ~ (p=0.818 n=6)
DecodeReadBufSize/4096                      68.37k ±  1%      68.07k ±  1%       ~ (p=0.039 n=6)
NullableUnionPtrDecode                       968.2 ±  2%       980.0 ±  1%       ~ (p=0.732 n=6)
NullableUnionSliceDecode                    1.129k ±  2%      1.133k ±  2%       ~ (p=0.132 n=6)
SkipUnionRecordDecode                       1.617k ±  2%      1.644k ±  4%       ~ (p=0.026 n=6)
SkipRecursiveUnionDecode                    5.221k ±  0%      5.206k ±  0%       ~ (p=0.180 n=6)
RecursiveRecordDecode                       75.03k ±  1%      75.12k ±  2%       ~ (p=0.394 n=6)
RecursiveArrayDecode                        244.5k ±  1%      243.6k ±  1%       ~ (p=0.485 n=6)
ResolvedRecordDecode                        1.871k ±  4%      1.871k ±  1%       ~ (p=0.851 n=6)
RecursiveReadNext                           2.552M ±  6%      2.519M ± 10%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array                 2.606M ±  0%      2.596M ±  0%  -0.37% (p=0.009 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%      83.33M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/map                        85.79M ±  0%      85.74M ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2                84.05k ±  4%      84.64k ±  2%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/32               88.28k ±  1%      88.18k ±  2%       ~ (p=0.394 n=6)
UnionGenericDecode                          16.89k ±  2%      16.75k ±  1%       ~ (p=0.485 n=6)
UnionGenericEncode                          10.29k ±  1%      10.21k ±  1%       ~ (p=0.180 n=6)
UnionMapStructDecode                        13.60k ±  3%      13.56k ±  2%       ~ (p=0.818 n=6)
UnionResolvedStructDecode/registered        3.928k ±  1%      3.924k ±  1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered      12.74k ±  1%      12.74k ±  1%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                    50.70k ±  0%      50.64k ±  1%       ~ (p=0.818 n=6)
SchemaParse                                 542.6k ±  1%      540.4k ±  1%       ~ (p=0.065 n=6)
geomean                                     19.78k            19.79k        +0.04%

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
ArrayDecode_Int32_1B/n=1000                845.5 ±  0%       845.0 ±  0%       ~ (p=0.773 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                876.0 ±  0%       875.5 ±  0%       ~ (p=0.340 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              898.5 ±  0%       898.5 ±  0%       ~ (p=0.885 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                882.0 ±  0%       880.0 ±  0%       ~ (p=0.268 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                952.0 ±  1%       947.5 ±  0%       ~ (p=0.045 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.079Ki ±  1%     1.076Ki ±  3%       ~ (p=0.729 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 842.0 ±  0%       841.0 ±  0%       ~ (p=0.054 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 883.5 ±  0%       883.5 ±  1%       ~ (p=0.879 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.827Ki ±  1%     9.811Ki ±  0%       ~ (p=0.132 n=6)
UnionMapEncode/long                        3.000 ± 33%       2.500 ± 20%       ~ (p=0.545 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ± 17%       6.000 ±  0%       ~ (p=1.000 n=6)
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.387Ki ±  0%     4.387Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                646.5 ±  0%       647.0 ±  0%       ~ (p=0.407 n=6)
MapTextUnmarshalerDecode/100             4.896Ki ±  0%     4.889Ki ±  0%       ~ (p=0.234 n=6)
MapTextUnmarshalerDecode/1000            96.76Ki ±  0%     96.74Ki ±  0%       ~ (p=0.762 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.97Ki ±  0%     15.97Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.526Ki ±  0%     2.526Ki ±  0%       ~ (p=0.989 n=6)
MapTimeKeyEncode/1000                    34.47Ki ±  0%     34.47Ki ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                            52.00 ±  0%       52.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.021Ki ±  0%     2.019Ki ±  0%       ~ (p=0.584 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=0.182 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.746Ki ±  0%     2.746Ki ±  0%       ~ (p=0.797 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.671 n=6)
MapDecode/n=200                          54.61Ki ±  0%     54.61Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.779Ki ±  0%     7.783Ki ±  0%       ~ (p=0.738 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.16Ki ±  0%       ~ (p=0.058 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.202Ki ±  0%     3.201Ki ±  0%       ~ (p=0.872 n=6)
DecodeSlabSize/512                       2.699Ki ±  0%     2.699Ki ±  0%       ~ (p=0.801 n=6)
DecodeSlabSize/1024                      2.634Ki ±  0%     2.631Ki ±  0%       ~ (p=0.227 n=6)
DecodeSlabSize/4096                      2.634Ki ±  0%     2.636Ki ±  0%       ~ (p=0.794 n=6)
EncodeWriteBufSize/128                     86.50 ±  5%       90.00 ±  6%       ~ (p=0.119 n=6)
EncodeWriteBufSize/512                     72.00 ±  6%       72.00 ±  4%       ~ (p=0.924 n=6)
EncodeWriteBufSize/1024                    68.50 ±  9%       67.50 ±  4%       ~ (p=0.158 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       18.00 ±  6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.155Ki ±  0%     4.155Ki ±  0%       ~ (p=0.959 n=6)
DecodeReadBufSize/512                    3.982Ki ±  0%     3.982Ki ±  0%       ~ (p=0.656 n=6)
DecodeReadBufSize/1024                   4.388Ki ±  0%     4.387Ki ±  0%       ~ (p=0.587 n=6)
DecodeReadBufSize/4096                   7.356Ki ±  0%     7.355Ki ±  0%       ~ (p=0.210 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       2.000 ± 50%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.44Ki ±  0%       ~ (p=0.139 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.742 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.526 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.029Ki ±  0%     8.043Ki ±  1%       ~ (p=0.513 n=6)
UnionConverterEncoderBuild/32            8.208Ki ±  0%     8.213Ki ±  0%       ~ (p=0.965 n=6)
UnionGenericDecode                       1.255Ki ±  0%     1.255Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.545 n=6)
UnionResolvedStructDecode/registered       114.0 ±  1%       114.0 ±  1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     900.5 ±  0%       900.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.783Ki ±  0%     3.783Ki ±  0%       ~ (p=0.955 n=6)
SchemaParse                              39.92Ki ±  0%     39.94Ki ±  0%       ~ (p=0.234 n=6)
geomean                                                ²                  -0.33%               ²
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
MapDecode/n=10                            56.00 ± 0%      56.00 ± 2%       ~ (p=1.000 n=6)
MapDecode/n=50                            218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ± 0%      177.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array             53.00 ± 2%      53.00 ± 4%       ~ (p=0.526 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              201.0 ± 0%      202.0 ± 0%       ~ (p=0.567 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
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
DeflateEncode                         1.505M ± 1%       1.504M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        104.2k ± 1%       104.9k ± 2%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       68.52k ± 3%       67.95k ± 2%       ~ (p=0.394 n=6)
geomean                               220.7k            220.5k       -0.08%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     168.2Ki ± 16%   168.2Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    35.42Ki ±  4%   36.46Ki ± 5%       ~ (p=0.074 n=6)
ZstdEncodeDecodeHighEntropyLong   36.30Ki ±  1%   36.11Ki ± 1%       ~ (p=0.372 n=6)
geomean                           60.03Ki         60.51Ki       +0.81%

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
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=0.732 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.732 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.589 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.223 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.623 n=6)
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

pkg: github.com/iskorotkov/avro/v2/soe
                   │    base.txt     │               head.txt                │
                   │ instructions/op │ instructions/op  vs base              │
EncodeSmall              1.031k ± 0%       1.031k ± 0%       ~ (p=0.327 n=6)
EncodeRecord             1.302k ± 2%       1.300k ± 2%       ~ (p=0.589 n=6)
AppendEncodeSmall         864.7 ± 3%        864.6 ± 0%       ~ (p=0.253 n=6)
AppendEncodeRecord       1.106k ± 2%       1.106k ± 0%       ~ (p=0.669 n=6)
geomean                  1.064k            1.064k       -0.06%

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
