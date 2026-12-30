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
ArrayEncode_Int32_1B/n=10                   1.695k ±  3%      1.680k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=100                  3.269k ±  0%      3.268k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=1000                 21.89k ±  0%      21.94k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_2B/n=10                   1.742k ±  1%      1.728k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=100                  3.931k ±  1%      3.916k ±  0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_2B/n=1000                 28.41k ±  0%      28.41k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.052k ±  1%      2.070k ±  1%       ~ (p=0.065 n=6)
ArrayEncode_Int32_Wide/n=100                7.050k ±  0%      7.047k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=1000               59.50k ±  0%      59.38k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=10                   1.693k ±  4%      1.716k ±  2%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=100                  3.274k ±  1%      3.265k ±  0%       ~ (p=0.558 n=6)
ArrayEncode_Int64_1B/n=1000                 21.91k ±  0%      21.88k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=10                   1.742k ±  2%      1.729k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=100                  3.919k ±  1%      3.923k ±  0%       ~ (p=0.513 n=6)
ArrayEncode_Int64_2B/n=1000                 28.36k ±  0%      28.37k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10                 2.494k ±  2%      2.505k ±  1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=100                11.27k ±  1%      11.26k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%      101.1k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                   3.163k ±  4%      3.134k ±  2%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=100                  5.513k ±  1%      5.537k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=1000                 35.19k ±  0%      35.17k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10                   3.199k ±  1%      3.191k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                  8.525k ±  1%      8.521k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=1000                 71.05k ±  1%      71.10k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=10                 3.474k ±  1%      3.492k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=100                12.12k ±  0%      12.13k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000               111.5k ±  0%      111.5k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10                   2.936k ±  1%      2.923k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_1B/n=100                  5.525k ±  1%      5.505k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_1B/n=1000                 34.69k ±  1%      34.60k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=10                   3.358k ±  1%      3.355k ±  1%       ~ (p=0.970 n=6)
ArrayDecode_Int64_2B/n=100                  8.694k ±  1%      8.714k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=1000                 73.43k ±  0%      73.54k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                 4.306k ±  1%      4.312k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100                20.62k ±  0%      20.60k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000               196.3k ±  0%      196.4k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                    2.664k ±  2%      2.667k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100                   4.479k ±  1%      4.492k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000                  26.37k ±  1%      26.33k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                    2.731k ±  2%      2.801k ±  3%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=100                   4.801k ±  1%      4.808k ±  2%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000                  29.07k ±  1%      29.04k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=10                       2.916k ±  1%      2.933k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                      6.813k ±  1%      6.830k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=1000                     48.90k ±  0%      48.80k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                     4.673k ±  2%      4.664k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=100                    20.11k ±  1%      20.16k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_String/n=1000                   182.9k ±  1%      183.7k ±  1%       ~ (p=0.132 n=6)
UnionMapEncode/long                         3.029k ± 11%      3.110k ±  5%       ~ (p=0.699 n=6)
UnionMapEncode/string                       2.727k ±  4%      2.734k ±  4%       ~ (p=0.937 n=6)
TypeConvertersDecode/hit                     575.4 ±  3%       574.1 ± 16%       ~ (p=0.589 n=6)
TypeConvertersDecode/miss                    429.0 ± 15%       429.0 ±  0%       ~ (p=0.602 n=6)
GenericDecodeWithConverter                  5.119k ±  1%      5.123k ±  1%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr            2.829k ±  2%      2.827k ±  2%       ~ (p=0.699 n=6)
NullableUnionConverterDecode/slice          2.777k ±  3%      2.730k ±  4%       ~ (p=0.310 n=6)
EmbeddedValDecode                           1.341k ±  2%      1.341k ±  2%       ~ (p=0.900 n=6)
EmbeddedPtrDecode                           1.351k ±  2%      1.352k ±  4%       ~ (p=0.515 n=6)
EmbeddedValEncode                           1.289k ±  8%      1.259k ±  2%       ~ (p=0.104 n=6)
EmbeddedPtrEncode                           1.261k ±  6%      1.238k ±  2%       ~ (p=0.015 n=6)
EnumArrayTextMarshalerEncode/10             5.138k ±  8%      5.109k ±  2%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/100            36.95k ±  0%      36.93k ±  0%       ~ (p=0.180 n=6)
EnumArrayTextMarshalerEncode/1000           359.4k ±  0%      358.4k ±  0%       ~ (p=0.093 n=6)
EnumEncode/symbols=3/index=0                1.232k ±  5%      1.187k ±  4%       ~ (p=0.093 n=6)
EnumEncode/symbols=3/index=2                1.266k ±  4%      1.260k ±  4%       ~ (p=0.981 n=6)
EnumEncode/symbols=100/index=0              1.151k ±  8%      1.147k ±  8%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99             5.430k ±  2%      5.420k ±  2%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/10                 20.12k ±  2%      20.12k ±  2%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100                174.3k ±  2%      174.2k ±  4%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000               2.164M ±  3%      2.174M ±  5%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/10                   9.321k ±  2%      9.350k ±  1%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.30k ±  1%      69.27k ±  1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000                 757.9k ±  0%      758.1k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         11.98k ±  1%      12.09k ±  2%       ~ (p=0.180 n=6)
MapTimeKeyEncode/100                        95.01k ±  0%      94.93k ±  0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                       947.7k ±  0%      947.6k ±  0%       ~ (p=0.937 n=6)
SuperheroDecode                             3.969k ±  1%      3.966k ±  1%       ~ (p=0.485 n=6)
SuperheroEncode                             3.268k ±  1%      3.291k ±  1%       ~ (p=0.310 n=6)
PartialSuperheroDecode                      1.722k ±  2%      1.700k ±  2%       ~ (p=0.331 n=6)
SuperheroGenericDecode                      41.48k ±  1%      41.82k ±  1%       ~ (p=0.589 n=6)
SuperheroReadNext                           15.58k ±  3%      16.04k ±  5%       ~ (p=0.394 n=6)
SuperheroGenericEncode                      30.71k ±  3%      30.53k ±  1%       ~ (p=0.589 n=6)
SuperheroWriteFlush                         2.851k ±  1%      2.864k ±  1%       ~ (p=0.132 n=6)
MapDecode/n=10                              42.34k ±  1%      42.20k ±  1%       ~ (p=0.394 n=6)
MapDecode/n=50                              182.8k ±  1%      181.5k ±  1%       ~ (p=0.310 n=6)
MapDecode/n=200                             814.9k ±  1%      811.8k ±  1%       ~ (p=0.818 n=6)
MapGenericDecode/n=10                       126.8k ±  2%      127.7k ±  2%       ~ (p=0.589 n=6)
MapGenericDecode/n=50                       571.7k ±  0%      571.1k ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                      2.371M ±  1%      2.356M ±  1%       ~ (p=0.065 n=6)
DecodeSlabSize/128                          70.59k ±  1%      70.38k ±  0%       ~ (p=0.093 n=6)
DecodeSlabSize/512                          66.03k ±  0%      65.73k ±  0%       ~ (p=0.132 n=6)
DecodeSlabSize/1024                         65.39k ±  0%      65.47k ±  1%       ~ (p=0.589 n=6)
DecodeSlabSize/4096                         65.02k ±  1%      64.97k ±  1%       ~ (p=0.485 n=6)
EncodeWriteBufSize/128                      49.99k ±  0%      50.01k ±  0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/512                      49.59k ±  0%      49.59k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                     49.57k ±  1%      49.57k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                     49.54k ±  0%      49.52k ±  0%       ~ (p=0.093 n=6)
DecodeReadBufSize/128                       78.01k ±  1%      77.88k ±  1%       ~ (p=0.394 n=6)
DecodeReadBufSize/512                       69.80k ±  0%      69.89k ±  1%       ~ (p=0.699 n=6)
DecodeReadBufSize/1024                      68.76k ±  1%      68.47k ±  0%       ~ (p=0.240 n=6)
DecodeReadBufSize/4096                      68.19k ±  0%      68.22k ±  1%       ~ (p=0.937 n=6)
NullableUnionPtrDecode                       968.4 ±  2%       991.7 ±  3%       ~ (p=0.329 n=6)
NullableUnionSliceDecode                    1.133k ±  2%      1.133k ±  1%       ~ (p=0.900 n=6)
SkipUnionRecordDecode                       1.643k ±  1%      1.643k ±  1%       ~ (p=0.455 n=6)
SkipRecursiveUnionDecode                    5.214k ±  1%      5.224k ±  1%       ~ (p=1.000 n=6)
RecursiveRecordDecode                       75.20k ±  4%      75.26k ±  1%       ~ (p=0.394 n=6)
RecursiveArrayDecode                        243.8k ±  1%      243.9k ±  2%       ~ (p=0.937 n=6)
ResolvedRecordDecode                        1.883k ±  1%      1.883k ±  1%       ~ (p=0.937 n=6)
RecursiveReadNext                           2.470M ±  8%      2.435M ±  8%       ~ (p=0.699 n=6)
LargeBlockDecode/long_array                 2.598M ±  0%      2.596M ±  0%       ~ (p=0.394 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.699 n=6)
LargeBlockDecode/generic_array              83.31M ±  0%      83.29M ±  0%       ~ (p=0.818 n=6)
LargeBlockDecode/map                        85.74M ±  0%      85.67M ±  0%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2                83.87k ±  3%      84.22k ±  1%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32               89.32k ±  1%      88.71k ±  2%       ~ (p=0.589 n=6)
UnionGenericDecode                          16.89k ±  2%      16.84k ±  1%       ~ (p=0.818 n=6)
UnionGenericEncode                          10.26k ±  2%      10.32k ±  3%       ~ (p=0.699 n=6)
UnionMapStructDecode                        13.63k ±  2%      13.58k ±  1%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/registered        3.943k ±  3%      3.939k ±  2%       ~ (p=0.589 n=6)
UnionResolvedStructDecode/unregistered      12.81k ±  2%      12.84k ±  2%       ~ (p=0.734 n=6)
CodecBuildDisableCaching                    50.83k ±  2%      50.72k ±  2%       ~ (p=0.589 n=6)
SchemaParse                                 540.6k ±  1%      542.6k ±  1%       ~ (p=0.132 n=6)
geomean                                     19.82k            19.81k        -0.03%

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
ArrayDecode_Int32_1B/n=1000                846.5 ±  0%       847.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                877.0 ±  0%       879.0 ±  0%       ~ (p=0.056 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              902.0 ±  1%       902.0 ±  0%       ~ (p=0.669 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                884.5 ±  0%       885.0 ±  0%       ~ (p=0.297 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                957.5 ±  2%       956.0 ±  2%       ~ (p=0.965 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000            1.087Ki ± 18%     1.087Ki ±  7%       ~ (p=0.803 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 843.0 ±  0%       844.0 ±  4%       ~ (p=0.275 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=1000                 887.0 ±  1%       886.5 ±  5%       ~ (p=0.922 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    824.0 ±  0%       824.0 ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±  0%     1.800Ki ±  0%       ~ (p=0.545 n=6)
ArrayDecode_String/n=1000                9.819Ki ±  0%     9.811Ki ±  0%       ~ (p=1.000 n=6)
UnionMapEncode/long                        3.000 ±  0%       3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                      8.000 ±  0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 416.0 ±  0%       415.5 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±  0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±  0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ± 17%       6.000 ± 17%       ~ (p=1.000 n=6)
EmbeddedValEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.50 ±  1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.390Ki ±  0%     4.390Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                649.5 ±  0%       648.5 ±  0%       ~ (p=0.407 n=6)
MapTextUnmarshalerDecode/100             4.881Ki ±  0%     4.878Ki ±  0%       ~ (p=0.799 n=6)
MapTextUnmarshalerDecode/1000            96.67Ki ±  0%     97.00Ki ±  0%       ~ (p=0.242 n=6)
MapTextMarshalerEncode/10                  345.0 ±  0%       345.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.431Ki ±  0%     1.431Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              16.36Ki ±  2%     16.36Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±  0%       442.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.531Ki ±  0%     2.530Ki ±  1%       ~ (p=0.669 n=6)
MapTimeKeyEncode/1000                    35.04Ki ±  2%     34.47Ki ±  3%       ~ (p=1.000 n=6)
SuperheroDecode                            53.00 ±  2%       53.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±  0%       114.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                     10.50 ±  5%       11.00 ±  9%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.024Ki ±  0%     2.021Ki ±  0%       ~ (p=0.084 n=6)
SuperheroReadNext                        1.626Ki ±  0%     1.625Ki ±  0%       ~ (p=0.719 n=6)
SuperheroGenericEncode                     112.0 ±  1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.748Ki ±  0%     2.748Ki ±  0%       ~ (p=0.472 n=6)
MapDecode/n=50                           11.25Ki ±  0%     11.23Ki ±  0%       ~ (p=0.223 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10                    7.788Ki ±  0%     7.787Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                    34.16Ki ±  0%     34.16Ki ±  0%       ~ (p=0.372 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.208Ki ±  0%     3.205Ki ±  0%       ~ (p=0.037 n=6)
DecodeSlabSize/512                       2.704Ki ±  0%     2.701Ki ±  0%       ~ (p=0.039 n=6)
DecodeSlabSize/1024                      2.634Ki ±  0%     2.635Ki ±  0%       ~ (p=0.600 n=6)
DecodeSlabSize/4096                      2.627Ki ±  1%     2.632Ki ±  1%       ~ (p=0.762 n=6)
EncodeWriteBufSize/128                     90.50 ±  2%       91.00 ±  2%       ~ (p=0.680 n=6)
EncodeWriteBufSize/512                     73.50 ±  2%       73.00 ±  5%       ~ (p=0.240 n=6)
EncodeWriteBufSize/1024                    69.50 ±  5%       69.00 ±  3%       ~ (p=0.738 n=6)
EncodeWriteBufSize/4096                    18.00 ±  6%       18.00 ±  6%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.158Ki ±  0%     4.158Ki ±  0%       ~ (p=0.541 n=6)
DecodeReadBufSize/512                    3.986Ki ±  0%     3.986Ki ±  0%       ~ (p=0.537 n=6)
DecodeReadBufSize/1024                   4.390Ki ±  0%     4.391Ki ±  0%       ~ (p=0.288 n=6)
DecodeReadBufSize/4096                   7.359Ki ±  0%     7.358Ki ±  0%       ~ (p=0.476 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   3.000 ± 33%       3.000 ±  0%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.45Ki ±  0%     11.45Ki ±  0%       ~ (p=0.121 n=6)
ResolvedRecordDecode                       4.000 ±  0%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.591 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.043 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.636 n=6)
UnionConverterEncoderBuild/2             8.027Ki ±  1%     8.059Ki ±  1%       ~ (p=0.045 n=6)
UnionConverterEncoderBuild/32            8.241Ki ±  0%     8.229Ki ±  1%       ~ (p=0.818 n=6)
UnionGenericDecode                       1.254Ki ±  0%     1.255Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         26.00 ±  0%       26.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       918.0 ±  0%       918.0 ±  0%       ~ (p=0.636 n=6)
UnionResolvedStructDecode/registered       114.0 ±  1%       114.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/unregistered     901.5 ±  0%       901.0 ±  0%       ~ (p=0.364 n=6)
CodecBuildDisableCaching                 3.785Ki ±  0%     3.785Ki ±  0%       ~ (p=0.511 n=6)
SchemaParse                              39.93Ki ±  0%     39.94Ki ±  0%       ~ (p=0.957 n=6)
geomean                                                ²                  +0.01%               ²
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
LargeBlockDecode/record_array             53.00 ± 4%      54.00 ± 4%       ~ (p=0.043 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ± 0%       ~ (p=0.636 n=6)
UnionConverterEncoderBuild/2              201.0 ± 0%      202.0 ± 0%       ~ (p=0.242 n=6)
UnionConverterEncoderBuild/32             203.0 ± 0%      202.5 ± 0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ± 0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.517M ± 1%       1.518M ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        103.8k ± 2%       104.2k ± 2%       ~ (p=0.699 n=6)
ZstdEncodeDecodeHighEntropyLong       67.86k ± 2%       67.16k ± 2%       ~ (p=0.240 n=6)
geomean                               220.2k            219.8k       -0.18%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     168.2Ki ± 0%   168.2Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    35.97Ki ± 4%   36.46Ki ± 2%       ~ (p=0.556 n=6)
ZstdEncodeDecodeHighEntropyLong   36.63Ki ± 1%   36.76Ki ± 2%       ~ (p=0.781 n=6)
geomean                           60.52Ki        60.87Ki       +0.57%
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
Crc64/64KB             853.3k ± 0%       853.3k ± 0%       ~ (p=0.734 n=6)
Crc64/4KB              53.37k ± 0%       53.37k ± 0%       ~ (p=0.937 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.054 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.132 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.420 n=6)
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
EncodeSmall              1.033k ± 0%       1.032k ± 0%       ~ (p=0.364 n=6)
EncodeRecord             1.310k ± 4%       1.305k ± 1%       ~ (p=0.937 n=6)
AppendEncodeSmall         864.8 ± 0%        864.6 ± 0%       ~ (p=0.667 n=6)
AppendEncodeRecord       1.106k ± 0%       1.106k ± 1%       ~ (p=1.000 n=6)
geomean                  1.067k            1.065k       -0.15%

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
