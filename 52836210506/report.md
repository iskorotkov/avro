## Benchmark report

**No change over 4%**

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
ArrayEncode_Int32_1B/n=10                    1.662k ± 3%      1.657k ±  2%       ~ (p=0.180 n=6)
ArrayEncode_Int32_1B/n=100                   3.274k ± 0%      3.273k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=1000                  21.90k ± 0%      21.89k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=10                    1.726k ± 0%      1.734k ±  1%       ~ (p=0.121 n=6)
ArrayEncode_Int32_2B/n=100                   3.916k ± 1%      3.928k ±  1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000                  28.39k ± 0%      28.39k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                  2.060k ± 1%      2.060k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100                 7.038k ± 0%      7.048k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=1000                59.47k ± 0%      59.47k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10                    1.718k ± 2%      1.684k ±  5%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=100                   3.273k ± 1%      3.268k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%      21.89k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10                    1.727k ± 2%      1.738k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=100                   3.927k ± 0%      3.919k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                  28.38k ± 0%      28.39k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                  2.496k ± 1%      2.503k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=100                 11.25k ± 0%      11.27k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000                101.2k ± 0%      101.2k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=10                    3.145k ± 3%      3.066k ±  3%       ~ (p=0.093 n=6)
ArrayDecode_Int32_1B/n=100                   5.509k ± 1%      5.520k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                  35.10k ± 0%      35.17k ±  0%  +0.21% (p=0.006 n=6)
ArrayDecode_Int32_2B/n=10                    3.179k ± 1%      3.178k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100                   8.531k ± 0%      8.550k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=1000                  71.00k ± 1%      71.07k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=10                  3.465k ± 0%      3.458k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 0%      12.11k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000                111.4k ± 0%      111.4k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10                    2.927k ± 1%      2.918k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=100                   5.527k ± 0%      5.509k ±  1%       ~ (p=0.102 n=6)
ArrayDecode_Int64_1B/n=1000                  34.68k ± 1%      34.68k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                    3.344k ± 1%      3.345k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=100                   8.721k ± 1%      8.712k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=1000                  73.33k ± 0%      73.39k ±  0%       ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=10                  4.297k ± 1%      4.298k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100                 20.63k ± 0%      20.62k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=1000                196.4k ± 0%      196.3k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                     2.644k ± 1%      2.639k ±  2%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100                    4.466k ± 1%      4.478k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000                   26.36k ± 1%      26.35k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=10                     2.743k ± 1%      2.733k ±  2%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100                    4.801k ± 1%      4.811k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=1000                   29.07k ± 1%      29.00k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=10                        2.922k ± 1%      2.918k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                       6.834k ± 1%      6.813k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=1000                      48.95k ± 1%      48.89k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                      4.636k ± 1%      4.626k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                     20.12k ± 0%      20.17k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_String/n=1000                    183.4k ± 1%      182.9k ±  1%       ~ (p=0.699 n=6)
UnionMapEncode/long                          2.987k ± 4%      3.062k ±  4%       ~ (p=0.240 n=6)
UnionMapEncode/string                        2.588k ± 8%      2.680k ±  5%       ~ (p=0.699 n=6)
TypeConvertersDecode/hit                      571.8 ± 3%       571.5 ±  2%       ~ (p=0.818 n=6)
TypeConvertersDecode/miss                     428.9 ± 0%       428.9 ± 15%       ~ (p=0.491 n=6)
GenericDecodeWithConverter                   5.101k ± 1%      5.117k ±  1%       ~ (p=0.329 n=6)
NullableUnionConverterDecode/ptr             2.771k ± 0%      2.775k ±  4%       ~ (p=0.485 n=6)
NullableUnionConverterDecode/slice           2.703k ± 1%      2.703k ±  2%       ~ (p=0.818 n=6)
EmbeddedValDecode                            1.348k ± 1%      1.348k ±  1%       ~ (p=0.818 n=6)
EmbeddedPtrDecode                            1.359k ± 1%      1.371k ±  2%       ~ (p=0.162 n=6)
EmbeddedValEncode                            1.231k ± 2%      1.232k ±  4%       ~ (p=0.370 n=6)
EmbeddedPtrEncode                            1.259k ± 2%      1.259k ±  2%       ~ (p=0.974 n=6)
EnumArrayTextMarshalerEncode/10              5.129k ± 1%      5.103k ±  2%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/100             36.91k ± 0%      36.90k ±  0%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/1000            358.2k ± 0%      358.3k ±  0%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0                 1.176k ± 5%      1.179k ±  4%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2                 1.230k ± 8%      1.222k ±  2%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=0               1.150k ± 9%      1.150k ±  3%       ~ (p=0.732 n=6)
EnumEncode/symbols=100/index=99              5.398k ± 2%      5.405k ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                  19.76k ± 1%      19.82k ±  3%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100                 173.4k ± 0%      170.6k ±  3%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/1000                2.170M ± 4%      2.123M ±  2%       ~ (p=0.065 n=6)
MapTextMarshalerEncode/10                    9.310k ± 2%      9.311k ±  4%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100                   69.07k ± 0%      69.09k ±  0%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000                  756.2k ± 0%      756.3k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                          11.95k ± 1%      12.01k ±  2%       ~ (p=0.041 n=6)
MapTimeKeyEncode/100                         94.67k ± 0%      94.92k ±  0%       ~ (p=0.132 n=6)
MapTimeKeyEncode/1000                        944.8k ± 0%      945.2k ±  0%       ~ (p=0.699 n=6)
SuperheroDecode                              3.935k ± 1%      3.946k ±  1%       ~ (p=0.420 n=6)
SuperheroEncode                              3.262k ± 1%      3.253k ±  3%       ~ (p=0.937 n=6)
PartialSuperheroDecode                       1.714k ± 1%      1.690k ±  0%       ~ (p=0.065 n=6)
SuperheroGenericDecode                       40.83k ± 1%      41.41k ±  2%       ~ (p=0.093 n=6)
SuperheroReadNext                            15.54k ± 6%      15.53k ±  4%       ~ (p=0.818 n=6)
SuperheroGenericEncode                       30.48k ± 2%      30.70k ±  1%       ~ (p=0.093 n=6)
SuperheroWriteFlush                          2.852k ± 1%      2.835k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=10                               41.77k ± 0%      41.85k ±  1%       ~ (p=0.394 n=6)
MapDecode/n=50                               181.7k ± 1%      182.1k ±  1%       ~ (p=0.589 n=6)
MapDecode/n=200                              812.6k ± 1%      810.3k ±  1%       ~ (p=0.132 n=6)
MapGenericDecode/n=10                        124.9k ± 1%      125.1k ±  2%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                        568.4k ± 1%      573.0k ±  1%       ~ (p=0.132 n=6)
MapGenericDecode/n=200                       2.357M ± 2%      2.360M ±  1%       ~ (p=0.937 n=6)
DecodeSlabSize/128                           69.70k ± 1%      69.85k ±  1%       ~ (p=0.065 n=6)
DecodeSlabSize/512                           65.70k ± 1%      65.67k ±  0%       ~ (p=0.589 n=6)
DecodeSlabSize/1024                          65.07k ± 0%      64.85k ±  0%       ~ (p=0.041 n=6)
DecodeSlabSize/4096                          64.62k ± 0%      64.67k ±  0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                       49.78k ± 0%      49.74k ±  0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/512                       49.45k ± 0%      49.46k ±  0%       ~ (p=0.065 n=6)
EncodeWriteBufSize/1024                      49.43k ± 0%      49.44k ±  0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                      49.42k ± 0%      49.41k ±  0%       ~ (p=0.589 n=6)
DecodeReadBufSize/128                        77.62k ± 1%      77.27k ±  1%       ~ (p=0.026 n=6)
DecodeReadBufSize/512                        69.51k ± 1%      69.63k ±  1%       ~ (p=0.310 n=6)
DecodeReadBufSize/1024                       68.14k ± 0%      67.99k ±  1%       ~ (p=0.485 n=6)
DecodeReadBufSize/4096                       67.84k ± 0%      68.10k ±  1%       ~ (p=0.093 n=6)
NullableUnionPtrDecode                        967.3 ± 5%       967.3 ±  3%       ~ (p=0.673 n=6)
NullableUnionSliceDecode                     1.126k ± 2%      1.128k ±  2%       ~ (p=0.699 n=6)
SkipUnionRecordDecode                        1.638k ± 2%      1.637k ±  2%       ~ (p=0.180 n=6)
SkipRecursiveUnionDecode                     5.213k ± 0%      5.196k ±  1%       ~ (p=0.394 n=6)
RecursiveRecordDecode                        75.79k ± 1%      75.64k ±  1%       ~ (p=0.589 n=6)
RecursiveArrayDecode                         243.7k ± 1%      243.3k ±  1%       ~ (p=0.699 n=6)
ResolvedRecordDecode                         1.870k ± 2%      1.882k ±  1%       ~ (p=0.784 n=6)
RecursiveReadNext                            2.483M ± 3%      2.463M ±  4%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array                  2.596M ± 0%      2.596M ±  1%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.015 n=6)
LargeBlockDecode/generic_array               83.32M ± 0%      83.35M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                         85.67M ± 0%      85.77M ±  0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/2                 85.26k ± 3%      85.38k ±  2%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32                85.42k ± 3%      85.15k ±  3%       ~ (p=1.000 n=6)
UnionGenericDecode                           16.59k ± 1%      16.61k ±  1%       ~ (p=0.937 n=6)
UnionGenericEncode                           10.13k ± 1%      10.25k ±  2%       ~ (p=0.093 n=6)
UnionMapStructDecode                         13.62k ± 1%      13.47k ±  2%       ~ (p=0.180 n=6)
UnionResolvedStructDecode/registered         3.882k ± 1%      3.857k ±  1%       ~ (p=0.180 n=6)
UnionResolvedStructDecode/unregistered       12.68k ± 2%      12.65k ±  1%       ~ (p=0.818 n=6)
CodecBuildDisableCaching                     50.56k ± 3%      50.58k ±  3%       ~ (p=0.589 n=6)
SchemaParse                                  538.4k ± 2%      538.9k ±  2%       ~ (p=0.937 n=6)
geomean                                      19.72k           19.72k        -0.01%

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
ArrayDecode_Int32_1B/n=1000                836.0 ±  0%       837.0 ±  0%       ~ (p=0.216 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                861.0 ±  0%       861.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              878.0 ±  0%       878.5 ±  0%       ~ (p=0.732 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                865.0 ±  0%       865.0 ±  0%       ~ (p=0.688 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                919.0 ±  0%       919.0 ±  0%       ~ (p=0.898 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       808.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.012Ki ±  0%     1.011Ki ±  1%       ~ (p=0.675 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 834.0 ±  0%       834.0 ±  0%       ~ (p=0.526 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 866.0 ±  0%       866.5 ±  0%       ~ (p=0.898 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.603Ki ±  2%     9.598Ki ±  1%       ~ (p=0.468 n=6)
UnionMapEncode/long                        2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 414.0 ±  0%       414.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.358Ki ±  0%     4.361Ki ±  0%       ~ (p=0.242 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.5 ±  0%       646.0 ±  0%       ~ (p=0.935 n=6)
MapTextUnmarshalerDecode/100             4.887Ki ±  0%     4.888Ki ±  0%       ~ (p=0.418 n=6)
MapTextUnmarshalerDecode/1000            96.82Ki ±  0%     96.79Ki ±  0%       ~ (p=0.242 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.58Ki ±  1%     15.69Ki ±  1%       ~ (p=0.242 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.636 n=6)
MapTimeKeyEncode/1000                    31.82Ki ±  1%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            51.00 ±  0%       50.50 ±  1%       ~ (p=0.182 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  4%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.014Ki ±  0%     2.013Ki ±  0%       ~ (p=0.900 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.626Ki ±  0%       ~ (p=0.636 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.738Ki ±  0%     2.740Ki ±  0%       ~ (p=0.221 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.788 n=6)
MapDecode/n=200                          54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=0.727 n=6)
MapGenericDecode/n=10                    7.767Ki ±  0%     7.766Ki ±  0%       ~ (p=0.582 n=6)
MapGenericDecode/n=50                    34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.470 n=6)
DecodeSlabSize/128                       3.184Ki ±  0%     3.183Ki ±  0%       ~ (p=0.219 n=6)
DecodeSlabSize/512                       2.683Ki ±  0%     2.682Ki ±  0%       ~ (p=0.576 n=6)
DecodeSlabSize/1024                      2.616Ki ±  0%     2.616Ki ±  0%       ~ (p=0.595 n=6)
DecodeSlabSize/4096                      2.618Ki ±  0%     2.622Ki ±  0%       ~ (p=0.212 n=6)
EncodeWriteBufSize/128                     67.50 ±  4%       67.00 ±  4%       ~ (p=0.738 n=6)
EncodeWriteBufSize/512                     54.00 ±  4%       54.00 ±  4%       ~ (p=0.634 n=6)
EncodeWriteBufSize/1024                    52.00 ±  2%       51.00 ±  4%       ~ (p=0.188 n=6)
EncodeWriteBufSize/4096                    13.00 ±  8%       13.00 ±  8%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.134Ki ±  0%     4.133Ki ±  0%       ~ (p=0.184 n=6)
DecodeReadBufSize/512                    3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=0.429 n=6)
DecodeReadBufSize/1024                   4.371Ki ±  0%     4.370Ki ±  0%       ~ (p=0.206 n=6)
DecodeReadBufSize/4096                   7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=0.974 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ± 50%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±  0%     11.43Ki ±  0%       ~ (p=0.556 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.5Ki ±  0%       ~ (p=0.054 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.177 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2             8.031Ki ±  1%     8.062Ki ±  1%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32            8.186Ki ±  0%     8.182Ki ±  0%       ~ (p=0.838 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=0.455 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  4%       ~ (p=1.000 n=6)
UnionMapStructDecode                       916.5 ±  0%       916.0 ±  0%       ~ (p=0.697 n=6)
UnionResolvedStructDecode/registered       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     900.0 ±  0%       899.5 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.779Ki ±  0%     3.779Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.93Ki ±  0%     39.93Ki ±  0%       ~ (p=0.329 n=6)
geomean                                                ²                  +0.17%               ²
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
DecodeSlabSize/128                        26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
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
RecursiveArrayDecode                      123.0 ± 1%      122.5 ± 0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ± 2%      53.00 ± 6%       ~ (p=0.177 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2              201.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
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
DeflateEncode                         1.508M ± 0%       1.512M ± 1%       ~ (p=0.093 n=6)
ZstdEncodeDecodeLowEntropyLong        104.1k ± 1%       103.6k ± 1%       ~ (p=0.041 n=6)
ZstdEncodeDecodeHighEntropyLong       67.61k ± 2%       67.69k ± 3%       ~ (p=0.818 n=6)
geomean                               219.7k            219.6k       -0.04%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 12%   122.8Ki ± 12%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    30.80Ki ±  4%   30.75Ki ±  5%       ~ (p=1.000 n=6)
ZstdEncodeDecodeHighEntropyLong   35.10Ki ±  2%   35.68Ki ±  3%       ~ (p=0.485 n=6)
geomean                           51.02Ki         51.27Ki        +0.49%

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
Crc64/64KB             853.1k ± 0%       853.0k ± 0%       ~ (p=0.310 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.513 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.900 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.34k ± 0%       53.35k ± 0%       ~ (p=0.738 n=6)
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
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
