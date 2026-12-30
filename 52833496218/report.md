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
ArrayEncode_Int32_1B/n=10                    1.668k ± 1%      1.662k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100                   3.261k ± 1%      3.267k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=1000                  21.92k ± 0%      21.87k ±  0%       ~ (p=0.026 n=6)
ArrayEncode_Int32_2B/n=10                    1.728k ± 0%      1.734k ±  1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=100                   3.917k ± 0%      3.926k ±  0%  +0.24% (p=0.009 n=6)
ArrayEncode_Int32_2B/n=1000                  28.37k ± 0%      28.39k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=10                  2.053k ± 0%      2.059k ±  1%       ~ (p=0.418 n=6)
ArrayEncode_Int32_Wide/n=100                 7.032k ± 0%      7.050k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=1000                59.41k ± 0%      59.43k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10                    1.712k ± 3%      1.676k ±  4%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=100                   3.266k ± 3%      3.261k ±  1%       ~ (p=0.621 n=6)
ArrayEncode_Int64_1B/n=1000                  21.88k ± 0%      21.89k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10                    1.725k ± 0%      1.737k ±  1%       ~ (p=0.017 n=6)
ArrayEncode_Int64_2B/n=100                   3.919k ± 0%      3.924k ±  0%       ~ (p=0.619 n=6)
ArrayEncode_Int64_2B/n=1000                  28.35k ± 0%      28.34k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                  2.496k ± 0%      2.497k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%      11.25k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%      101.1k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=10                    3.049k ± 3%      3.118k ±  3%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=100                   5.530k ± 1%      5.516k ±  1%       ~ (p=0.331 n=6)
ArrayDecode_Int32_1B/n=1000                  35.22k ± 0%      35.14k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=10                    3.162k ± 1%      3.183k ±  2%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=100                   8.544k ± 0%      8.553k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                  71.05k ± 0%      71.03k ±  0%       ~ (p=0.190 n=6)
ArrayDecode_Int32_Wide/n=10                  3.462k ± 1%      3.457k ±  1%       ~ (p=0.416 n=6)
ArrayDecode_Int32_Wide/n=100                 12.15k ± 0%      12.09k ±  0%       ~ (p=0.015 n=6)
ArrayDecode_Int32_Wide/n=1000                111.5k ± 0%      111.5k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=10                    2.923k ± 1%      2.920k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100                   5.519k ± 0%      5.542k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Int64_1B/n=1000                  34.69k ± 0%      34.67k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10                    3.328k ± 1%      3.352k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=100                   8.673k ± 1%      8.707k ±  1%       ~ (p=0.026 n=6)
ArrayDecode_Int64_2B/n=1000                  73.40k ± 0%      73.39k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10                  4.290k ± 1%      4.289k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.63k ± 0%      20.59k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=1000                196.5k ± 0%      196.1k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                     2.647k ± 1%      2.644k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100                    4.468k ± 1%      4.464k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000                   26.41k ± 1%      26.30k ±  1%       ~ (p=0.093 n=6)
ArrayDecode_Float64/n=10                     2.739k ± 3%      2.741k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                    4.822k ± 1%      4.807k ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=1000                   29.01k ± 1%      28.96k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                        2.911k ± 1%      2.917k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                       6.825k ± 1%      6.817k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=1000                      48.90k ± 1%      48.95k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=10                      4.638k ± 1%      4.632k ±  2%       ~ (p=0.699 n=6)
ArrayDecode_String/n=100                     20.11k ± 1%      20.15k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_String/n=1000                    183.1k ± 1%      183.4k ±  0%       ~ (p=0.589 n=6)
UnionMapEncode/long                          3.108k ± 5%      3.000k ±  5%       ~ (p=0.065 n=6)
UnionMapEncode/string                        2.687k ± 9%      2.626k ±  3%       ~ (p=0.065 n=6)
TypeConvertersDecode/hit                      573.5 ± 2%       572.2 ±  3%       ~ (p=0.937 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%       428.9 ± 15%       ~ (p=0.727 n=6)
GenericDecodeWithConverter                   5.076k ± 1%      5.130k ±  2%       ~ (p=0.065 n=6)
NullableUnionConverterDecode/ptr             2.784k ± 1%      2.773k ±  3%       ~ (p=0.240 n=6)
NullableUnionConverterDecode/slice           2.709k ± 2%      2.708k ±  0%       ~ (p=0.485 n=6)
EmbeddedValDecode                            1.337k ± 2%      1.350k ±  1%       ~ (p=0.223 n=6)
EmbeddedPtrDecode                            1.347k ± 2%      1.359k ±  1%       ~ (p=0.152 n=6)
EmbeddedValEncode                            1.254k ± 2%      1.243k ±  3%       ~ (p=0.461 n=6)
EmbeddedPtrEncode                            1.235k ± 2%      1.257k ±  2%       ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/10              5.124k ± 5%      5.091k ±  1%       ~ (p=0.132 n=6)
EnumArrayTextMarshalerEncode/100             36.89k ± 0%      36.89k ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/1000            358.7k ± 0%      358.6k ±  0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                 1.205k ± 4%      1.199k ±  7%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2                 1.259k ± 5%      1.276k ±  6%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=0               1.142k ± 6%      1.154k ±  6%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99              5.416k ± 0%      5.413k ±  1%       ~ (p=0.615 n=6)
MapTextUnmarshalerDecode/10                  19.79k ± 4%      19.87k ±  6%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/100                 173.2k ± 2%      173.8k ±  2%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/1000                2.159M ± 4%      2.166M ±  3%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/10                    9.347k ± 0%      9.361k ±  1%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/100                   69.15k ± 0%      69.01k ±  0%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/1000                  755.0k ± 0%      756.5k ±  0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/10                          12.11k ± 1%      12.05k ±  3%       ~ (p=0.699 n=6)
MapTimeKeyEncode/100                         94.83k ± 0%      94.66k ±  0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/1000                        946.5k ± 0%      946.3k ±  1%       ~ (p=0.937 n=6)
SuperheroDecode                              3.964k ± 1%      3.950k ±  1%       ~ (p=0.615 n=6)
SuperheroEncode                              3.266k ± 1%      3.263k ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                       1.716k ± 1%      1.692k ±  0%       ~ (p=0.240 n=6)
SuperheroGenericDecode                       41.38k ± 2%      41.07k ±  2%       ~ (p=0.589 n=6)
SuperheroReadNext                            15.55k ± 6%      15.66k ±  4%       ~ (p=0.937 n=6)
SuperheroGenericEncode                       30.78k ± 1%      30.44k ±  2%       ~ (p=0.180 n=6)
SuperheroWriteFlush                          2.845k ± 1%      2.843k ±  1%       ~ (p=1.000 n=6)
MapDecode/n=10                               42.02k ± 0%      41.87k ±  1%       ~ (p=0.240 n=6)
MapDecode/n=50                               181.7k ± 2%      180.9k ±  1%       ~ (p=0.240 n=6)
MapDecode/n=200                              813.5k ± 1%      810.4k ±  0%       ~ (p=0.093 n=6)
MapGenericDecode/n=10                        126.1k ± 2%      126.3k ±  1%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                        569.1k ± 2%      568.5k ±  1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                       2.355M ± 1%      2.343M ±  1%       ~ (p=0.394 n=6)
DecodeSlabSize/128                           69.93k ± 1%      70.01k ±  1%       ~ (p=0.485 n=6)
DecodeSlabSize/512                           65.83k ± 0%      65.69k ±  0%       ~ (p=0.310 n=6)
DecodeSlabSize/1024                          65.01k ± 0%      65.11k ±  0%       ~ (p=0.132 n=6)
DecodeSlabSize/4096                          65.10k ± 1%      64.76k ±  0%       ~ (p=0.065 n=6)
EncodeWriteBufSize/128                       49.83k ± 0%      49.85k ±  0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/512                       49.50k ± 0%      49.49k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                      49.48k ± 0%      49.47k ±  0%       ~ (p=0.288 n=6)
EncodeWriteBufSize/4096                      49.45k ± 0%      49.45k ±  0%       ~ (p=0.589 n=6)
DecodeReadBufSize/128                        77.55k ± 1%      77.70k ±  0%       ~ (p=0.485 n=6)
DecodeReadBufSize/512                        69.50k ± 0%      69.79k ±  1%       ~ (p=0.041 n=6)
DecodeReadBufSize/1024                       68.38k ± 0%      68.33k ±  1%       ~ (p=0.818 n=6)
DecodeReadBufSize/4096                       67.87k ± 0%      68.17k ±  1%       ~ (p=0.026 n=6)
NullableUnionPtrDecode                        991.7 ± 2%       967.5 ±  3%       ~ (p=0.238 n=6)
NullableUnionSliceDecode                     1.107k ± 2%      1.121k ±  1%       ~ (p=0.223 n=6)
SkipUnionRecordDecode                        1.640k ± 2%      1.640k ±  1%       ~ (p=0.485 n=6)
SkipRecursiveUnionDecode                     5.216k ± 0%      5.205k ±  1%       ~ (p=0.461 n=6)
RecursiveRecordDecode                        75.33k ± 1%      75.41k ±  1%       ~ (p=1.000 n=6)
RecursiveArrayDecode                         243.7k ± 0%      243.7k ±  1%       ~ (p=0.818 n=6)
ResolvedRecordDecode                         1.871k ± 1%      1.882k ±  0%       ~ (p=0.665 n=6)
RecursiveReadNext                            2.553M ± 5%      2.490M ± 12%       ~ (p=0.240 n=6)
LargeBlockDecode/long_array                  2.593M ± 0%      2.597M ±  0%       ~ (p=0.093 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array               83.36M ± 0%      83.36M ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                         85.74M ± 0%      85.70M ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2                 85.96k ± 2%      85.18k ±  1%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/32                85.75k ± 1%      86.58k ±  1%       ~ (p=0.065 n=6)
UnionGenericDecode                           16.61k ± 1%      16.55k ±  1%       ~ (p=0.818 n=6)
UnionGenericEncode                           10.21k ± 4%      10.06k ±  2%       ~ (p=0.180 n=6)
UnionMapStructDecode                         13.53k ± 2%      13.38k ±  2%       ~ (p=0.310 n=6)
UnionResolvedStructDecode/registered         3.898k ± 1%      3.889k ±  1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered       12.65k ± 0%      12.58k ±  1%       ~ (p=0.065 n=6)
CodecBuildDisableCaching                     50.36k ± 4%      50.21k ±  2%       ~ (p=0.310 n=6)
SchemaParse                                  542.5k ± 1%      540.0k ±  1%       ~ (p=0.041 n=6)
geomean                                      19.75k           19.74k        -0.09%

                                       │    base.txt     │               head.txt               │
                                       │      B/op       │     B/op      vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±  0%       72.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±  0%       440.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±  0%     4.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±  0%       120.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±  0%       920.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±  0%     8.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                840.0 ±  0%       840.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                867.0 ±  1%       865.0 ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              886.5 ±  6%       884.0 ± 0%       ~ (p=0.030 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                872.0 ±  0%       871.5 ± 0%       ~ (p=0.383 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                929.0 ±  0%       928.5 ± 0%       ~ (p=0.426 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.035Ki ±  0%     1.034Ki ± 0%       ~ (p=0.513 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 837.0 ±  0%       837.0 ± 0%       ~ (p=0.924 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 871.0 ±  0%       870.5 ± 0%       ~ (p=0.734 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    821.5 ±  0%       821.5 ± 1%       ~ (p=0.989 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.676Ki ±  1%     9.676Ki ± 1%       ~ (p=0.758 n=6)
UnionMapEncode/long                        2.000 ± 50%       2.000 ± 0%       ~ (p=0.455 n=6)
UnionMapEncode/string                      8.000 ±  0%       8.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±  0%       415.0 ± 1%       ~ (p=0.636 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.372Ki ±  0%     4.370Ki ± 0%       ~ (p=0.545 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±  0%       647.0 ± 0%       ~ (p=0.636 n=6)
MapTextUnmarshalerDecode/100             4.881Ki ±  0%     4.880Ki ± 0%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000            96.74Ki ±  0%     96.77Ki ± 0%       ~ (p=0.197 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.82Ki ±  1%     15.82Ki ± 1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.5 ±  0%       442.0 ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.515Ki ±  0%     2.516Ki ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±  2%     32.76Ki ± 0%       ~ (p=1.000 n=6)
SuperheroDecode                            51.50 ±  1%       52.00 ± 2%       ~ (p=0.545 n=6)
SuperheroEncode                            114.0 ±  1%       114.0 ± 0%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.015Ki ±  0%     2.013Ki ± 0%       ~ (p=0.736 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.626Ki ± 0%       ~ (p=0.080 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.743Ki ±  0%     2.742Ki ± 0%       ~ (p=0.623 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ± 0%       ~ (p=0.565 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.66Ki ± 0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.770Ki ±  0%     7.779Ki ± 0%       ~ (p=0.117 n=6)
MapGenericDecode/n=50                    34.14Ki ±  0%     34.14Ki ± 0%       ~ (p=0.773 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.188Ki ±  0%     3.188Ki ± 0%       ~ (p=0.768 n=6)
DecodeSlabSize/512                       2.688Ki ±  0%     2.688Ki ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                      2.624Ki ±  0%     2.621Ki ± 0%       ~ (p=0.807 n=6)
DecodeSlabSize/4096                      2.620Ki ±  1%     2.625Ki ± 1%       ~ (p=0.303 n=6)
EncodeWriteBufSize/128                     75.00 ±  9%       74.50 ± 6%       ~ (p=0.407 n=6)
EncodeWriteBufSize/512                     60.00 ±  7%       60.00 ± 3%       ~ (p=0.740 n=6)
EncodeWriteBufSize/1024                    56.50 ±  3%       56.00 ± 4%       ~ (p=0.859 n=6)
EncodeWriteBufSize/4096                    15.00 ±  7%       15.00 ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.140Ki ±  1%     4.141Ki ± 0%       ~ (p=0.448 n=6)
DecodeReadBufSize/512                    3.971Ki ±  0%     3.971Ki ± 0%       ~ (p=0.645 n=6)
DecodeReadBufSize/1024                   4.375Ki ±  0%     4.376Ki ± 0%       ~ (p=0.448 n=6)
DecodeReadBufSize/4096                   7.345Ki ±  0%     7.345Ki ± 0%       ~ (p=0.955 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.500 ± 20%       2.000 ± 0%       ~ (p=0.182 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.44Ki ± 0%       ~ (p=0.734 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 0%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ± 0%       ~ (p=0.465 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ± 0%       ~ (p=0.141 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ± 0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.063Ki ±  0%     8.064Ki ± 0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32            8.189Ki ±  1%     8.201Ki ± 1%       ~ (p=0.900 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.254Ki ± 0%       ~ (p=0.242 n=6)
UnionGenericEncode                         25.50 ±  2%       26.00 ± 4%       ~ (p=0.545 n=6)
UnionMapStructDecode                       916.0 ±  0%       917.0 ± 0%       ~ (p=0.242 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ± 1%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     900.0 ±  0%       900.0 ± 0%       ~ (p=0.636 n=6)
CodecBuildDisableCaching                 3.781Ki ±  0%     3.781Ki ± 0%       ~ (p=1.000 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ± 0%       ~ (p=0.530 n=6)
geomean                                                ²                 -0.17%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt    │               head.txt               │
                                       │   allocs/op    │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±  0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±  0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±  0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±  0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±  0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±  0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±  0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ±  0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±  0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     177.0 ±  1%      177.0 ±  0%       ~ (p=0.455 n=6)
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        26.00 ±  0%      26.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     29.00 ±  0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     12.00 ±  8%      12.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                    8.000 ± 12%      9.000 ± 11%       ~ (p=0.567 n=6)
DecodeReadBufSize/4096                    8.000 ± 12%      8.000 ± 12%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             51.50 ±  5%      53.00 ±  2%       ~ (p=0.141 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ±  0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                 +0.12%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.510M ± 1%       1.505M ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong        104.8k ± 1%       104.3k ± 1%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong       68.30k ± 3%       67.37k ± 1%       ~ (p=0.394 n=6)
geomean                               221.1k            219.5k       -0.73%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     141.8Ki ± 19%   141.8Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    33.73Ki ±  6%   33.87Ki ± 5%       ~ (p=0.844 n=6)
ZstdEncodeDecodeHighEntropyLong   35.45Ki ±  1%   35.46Ki ± 1%       ~ (p=0.701 n=6)
geomean                           55.34Ki         55.43Ki       +0.15%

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
Crc64/64KB             853.2k ± 0%       853.2k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.37k ± 0%       53.36k ± 0%       ~ (p=0.619 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.310 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.071 n=6)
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
EncodeSmall              1.031k ± 0%       1.031k ± 0%       ~ (p=0.621 n=6)
EncodeRecord             1.290k ± 2%       1.299k ± 2%       ~ (p=0.394 n=6)
AppendEncodeSmall         863.6 ± 0%        863.7 ± 0%       ~ (p=0.245 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.288 n=6)
geomean                  1.061k            1.063k       +0.15%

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
