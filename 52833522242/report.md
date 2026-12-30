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
ArrayEncode_Int32_1B/n=10                   1.669k ±  3%      1.669k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100                  3.274k ±  0%      3.269k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                 21.87k ±  0%      21.90k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_2B/n=10                   1.732k ±  1%      1.742k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=100                  3.921k ±  0%      3.927k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000                 28.35k ±  1%      28.36k ±  1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                 2.050k ±  1%      2.060k ±  1%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=100                7.043k ±  0%      7.044k ±  0%       ~ (p=0.513 n=6)
ArrayEncode_Int32_Wide/n=1000               59.41k ±  0%      59.42k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=10                   1.671k ±  1%      1.694k ±  3%       ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=100                  3.264k ±  0%      3.266k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000                 21.90k ±  0%      21.91k ±  0%       ~ (p=0.965 n=6)
ArrayEncode_Int64_2B/n=10                   1.729k ±  2%      1.724k ±  2%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=100                  3.934k ±  1%      3.919k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_2B/n=1000                 28.35k ±  0%      28.38k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=10                 2.495k ±  1%      2.500k ±  0%       ~ (p=0.331 n=6)
ArrayEncode_Int64_Wide/n=100                11.24k ±  0%      11.24k ±  0%       ~ (p=0.554 n=6)
ArrayEncode_Int64_Wide/n=1000               101.2k ±  0%      101.2k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10                   3.109k ±  2%      3.066k ±  3%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=100                  5.540k ±  1%      5.518k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=1000                 35.18k ±  1%      35.22k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=10                   3.183k ±  1%      3.193k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100                  8.558k ±  0%      8.520k ±  1%       ~ (p=0.065 n=6)
ArrayDecode_Int32_2B/n=1000                 71.04k ±  0%      71.00k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=10                 3.458k ±  1%      3.452k ±  0%       ~ (p=0.370 n=6)
ArrayDecode_Int32_Wide/n=100                12.09k ±  0%      12.11k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=1000               111.4k ±  0%      111.5k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=10                   2.925k ±  1%      2.919k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=100                  5.512k ±  0%      5.538k ±  0%       ~ (p=0.026 n=6)
ArrayDecode_Int64_1B/n=1000                 34.66k ±  1%      34.58k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10                   3.349k ±  1%      3.344k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=100                  8.743k ±  1%      8.694k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_2B/n=1000                 73.37k ±  1%      73.40k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                 4.289k ±  1%      4.297k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=100                20.67k ±  0%      20.62k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=1000               196.4k ±  0%      196.2k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=10                    2.659k ±  1%      2.648k ±  1%       ~ (p=0.180 n=6)
ArrayDecode_Float32/n=100                   4.486k ±  1%      4.479k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000                  26.43k ±  0%      26.31k ±  1%       ~ (p=0.093 n=6)
ArrayDecode_Float64/n=10                    2.754k ±  1%      2.748k ±  1%       ~ (p=0.457 n=6)
ArrayDecode_Float64/n=100                   4.811k ±  1%      4.813k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000                  29.03k ±  1%      29.01k ±  1%       ~ (p=0.197 n=6)
ArrayDecode_Bool/n=10                       2.925k ±  1%      2.942k ±  2%       ~ (p=0.180 n=6)
ArrayDecode_Bool/n=100                      6.789k ±  1%      6.830k ±  0%  +0.60% (p=0.004 n=6)
ArrayDecode_Bool/n=1000                     48.77k ±  1%      48.74k ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                     4.678k ±  1%      4.628k ±  2%       ~ (p=0.145 n=6)
ArrayDecode_String/n=100                    20.19k ±  1%      20.12k ±  0%       ~ (p=0.485 n=6)
ArrayDecode_String/n=1000                   183.4k ±  0%      183.0k ±  1%       ~ (p=0.240 n=6)
UnionMapEncode/long                         3.073k ±  9%      3.021k ±  6%       ~ (p=0.485 n=6)
UnionMapEncode/string                       2.690k ±  5%      2.645k ±  6%       ~ (p=0.589 n=6)
TypeConvertersDecode/hit                     571.7 ±  1%       571.8 ±  1%       ~ (p=0.788 n=6)
TypeConvertersDecode/miss                    429.1 ± 15%       428.9 ± 15%       ~ (p=0.301 n=6)
GenericDecodeWithConverter                  5.090k ±  2%      5.114k ±  1%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr            2.775k ±  4%      2.774k ±  0%       ~ (p=0.937 n=6)
NullableUnionConverterDecode/slice          2.704k ±  4%      2.704k ±  1%       ~ (p=0.786 n=6)
EmbeddedValDecode                           1.337k ±  2%      1.349k ±  1%       ~ (p=0.558 n=6)
EmbeddedPtrDecode                           1.349k ±  2%      1.349k ±  2%       ~ (p=0.937 n=6)
EmbeddedValEncode                           1.234k ±  7%      1.244k ±  6%       ~ (p=0.818 n=6)
EmbeddedPtrEncode                           1.247k ±  1%      1.259k ±  2%       ~ (p=0.310 n=6)
EnumArrayTextMarshalerEncode/10             5.128k ±  1%      5.078k ±  1%  -0.97% (p=0.009 n=6)
EnumArrayTextMarshalerEncode/100            36.92k ±  0%      36.88k ±  0%       ~ (p=0.132 n=6)
EnumArrayTextMarshalerEncode/1000           358.3k ±  0%      358.0k ±  0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0                1.189k ±  7%      1.179k ±  4%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2                1.229k ±  6%      1.215k ±  2%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=0              1.135k ±  1%      1.141k ±  2%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=99             5.408k ±  0%      5.406k ±  0%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10                 19.75k ±  1%      19.80k ±  5%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100                172.6k ±  3%      172.5k ±  2%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/1000               2.121M ±  3%      2.096M ±  3%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                   9.317k ±  2%      9.335k ±  0%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100                  69.05k ±  0%      68.98k ±  0%       ~ (p=0.132 n=6)
MapTextMarshalerEncode/1000                 757.5k ±  0%      757.2k ±  0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                         11.99k ±  1%      12.01k ±  2%       ~ (p=0.937 n=6)
MapTimeKeyEncode/100                        94.84k ±  0%      94.73k ±  0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/1000                       946.8k ±  0%      946.1k ±  0%       ~ (p=0.589 n=6)
SuperheroDecode                             3.939k ±  1%      3.956k ±  1%       ~ (p=0.563 n=6)
SuperheroEncode                             3.269k ±  1%      3.272k ±  1%       ~ (p=0.818 n=6)
PartialSuperheroDecode                      1.705k ±  1%      1.716k ±  1%       ~ (p=1.000 n=6)
SuperheroGenericDecode                      41.12k ±  2%      41.39k ±  1%       ~ (p=0.818 n=6)
SuperheroReadNext                           15.74k ±  3%      15.46k ±  8%       ~ (p=0.180 n=6)
SuperheroGenericEncode                      30.23k ±  3%      30.64k ±  2%       ~ (p=0.240 n=6)
SuperheroWriteFlush                         2.854k ±  1%      2.841k ±  1%       ~ (p=0.786 n=6)
MapDecode/n=10                              41.83k ±  1%      41.91k ±  0%       ~ (p=0.699 n=6)
MapDecode/n=50                              182.4k ±  1%      182.7k ±  1%       ~ (p=0.132 n=6)
MapDecode/n=200                             812.2k ±  1%      810.6k ±  1%       ~ (p=0.485 n=6)
MapGenericDecode/n=10                       126.3k ±  1%      125.5k ±  2%       ~ (p=0.240 n=6)
MapGenericDecode/n=50                       571.4k ±  1%      571.7k ±  1%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                      2.373M ±  2%      2.369M ±  2%       ~ (p=0.589 n=6)
DecodeSlabSize/128                          70.34k ±  1%      69.94k ±  1%       ~ (p=0.310 n=6)
DecodeSlabSize/512                          65.53k ±  1%      65.82k ±  1%       ~ (p=0.093 n=6)
DecodeSlabSize/1024                         65.16k ±  0%      65.17k ±  0%       ~ (p=0.818 n=6)
DecodeSlabSize/4096                         64.75k ±  0%      64.71k ±  1%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                      49.83k ±  0%      49.91k ±  0%       ~ (p=0.132 n=6)
EncodeWriteBufSize/512                      49.48k ±  0%      49.48k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                     49.47k ±  0%      49.47k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/4096                     49.45k ±  0%      49.45k ±  0%       ~ (p=0.699 n=6)
DecodeReadBufSize/128                       77.76k ±  1%      77.51k ±  0%       ~ (p=0.026 n=6)
DecodeReadBufSize/512                       69.62k ±  0%      69.70k ±  1%       ~ (p=0.485 n=6)
DecodeReadBufSize/1024                      68.46k ±  1%      68.45k ±  0%       ~ (p=0.937 n=6)
DecodeReadBufSize/4096                      68.07k ±  1%      68.26k ±  1%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                       990.7 ±  2%       991.6 ±  2%       ~ (p=0.236 n=6)
NullableUnionSliceDecode                    1.126k ±  2%      1.122k ±  1%       ~ (p=0.420 n=6)
SkipUnionRecordDecode                       1.640k ±  2%      1.627k ±  2%       ~ (p=0.818 n=6)
SkipRecursiveUnionDecode                    5.217k ±  0%      5.204k ±  1%       ~ (p=0.846 n=6)
RecursiveRecordDecode                       75.20k ±  2%      75.08k ±  1%       ~ (p=0.818 n=6)
RecursiveArrayDecode                        245.2k ±  1%      243.9k ±  1%       ~ (p=0.240 n=6)
ResolvedRecordDecode                        1.882k ±  1%      1.870k ±  1%       ~ (p=0.165 n=6)
RecursiveReadNext                           2.458M ±  1%      2.496M ±  2%       ~ (p=0.093 n=6)
LargeBlockDecode/long_array                 2.603M ±  0%      2.596M ±  1%       ~ (p=0.132 n=6)
LargeBlockDecode/record_array               28.23M ±  0%      28.23M ±  0%       ~ (p=0.937 n=6)
LargeBlockDecode/generic_array              83.34M ±  0%      83.32M ±  0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                        85.72M ±  0%      85.72M ±  0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2                85.51k ±  1%      86.47k ±  2%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32               85.85k ±  4%      86.14k ±  2%       ~ (p=0.818 n=6)
UnionGenericDecode                          16.65k ±  1%      16.63k ±  1%       ~ (p=0.937 n=6)
UnionGenericEncode                          10.23k ±  2%      10.29k ±  2%       ~ (p=0.485 n=6)
UnionMapStructDecode                        13.45k ±  1%      13.48k ±  1%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered        3.888k ±  1%      3.909k ±  1%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/unregistered      12.66k ±  1%      12.65k ±  2%       ~ (p=0.699 n=6)
CodecBuildDisableCaching                    50.70k ±  3%      50.47k ±  2%       ~ (p=0.937 n=6)
SchemaParse                                 540.9k ±  2%      540.1k ±  2%       ~ (p=1.000 n=6)
geomean                                     19.74k            19.73k        -0.04%

                                       │     base.txt     │               head.txt                │
                                       │       B/op       │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10                  40.00 ±   0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                 136.0 ±   0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000              1.148Ki ±   0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                  48.00 ±   0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                 232.0 ±   0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000              2.023Ki ±   0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10                72.00 ±   0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100               440.0 ±   0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000            4.023Ki ±   0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                  40.00 ±   0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                 136.0 ±   0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000              1.148Ki ±   0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                  48.00 ±   0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                 232.0 ±   0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000              2.023Ki ±   0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10                120.0 ±   0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100               920.0 ±   0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000            8.023Ki ±   0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000                839.0 ±   0%       840.5 ±  0%       ~ (p=0.177 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                865.0 ±   0%       864.5 ±  1%       ~ (p=0.567 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              884.0 ±   0%       884.0 ±  0%       ~ (p=0.924 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                870.5 ±   0%       870.0 ±  0%       ~ (p=0.632 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                925.0 ±   1%       927.5 ±  0%       ~ (p=0.262 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               809.0 ±   0%       809.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000            1.031Ki ±   0%     1.030Ki ±  1%       ~ (p=0.584 n=6)
ArrayDecode_Float32/n=10                   808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 837.0 ±   0%       836.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 872.0 ±   0%       871.0 ±  0%       ~ (p=0.801 n=6)
ArrayDecode_Bool/n=10                      808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±   0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    821.0 ±   0%       821.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                  1.789Ki ±   0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.800Ki ±   0%     1.800Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.664Ki ±   0%     9.664Ki ±  0%       ~ (p=1.000 n=6)
UnionMapEncode/long                        2.000 ± 100%       2.000 ± 50%       ~ (p=1.000 n=6)
UnionMapEncode/string                      8.000 ±   0%       8.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                   0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                  0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                 415.0 ±   0%       415.0 ±  0%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr           24.00 ±   0%       24.00 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice         53.00 ±   0%       53.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                          6.000 ±   0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                          6.000 ±   0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                          16.00 ±   0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                          16.00 ±   0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10            73.00 ±   0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100           456.0 ±   0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.368Ki ±   0%     4.372Ki ±  0%       ~ (p=0.405 n=6)
EnumEncode/symbols=3/index=0               17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±   0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±   0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                647.0 ±   0%       646.0 ±  0%       ~ (p=0.123 n=6)
MapTextUnmarshalerDecode/100             4.880Ki ±   0%     4.881Ki ±  0%       ~ (p=0.790 n=6)
MapTextUnmarshalerDecode/1000            96.75Ki ±   0%     96.99Ki ±  0%       ~ (p=0.069 n=6)
MapTextMarshalerEncode/10                  344.0 ±   0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±   0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.76Ki ±   1%     15.76Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        442.0 ±   0%       442.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.514Ki ±   0%     2.514Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    32.76Ki ±   2%     32.76Ki ±  0%       ~ (p=0.455 n=6)
SuperheroDecode                            51.50 ±   1%       52.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            114.0 ±   0%       114.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±   0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.014Ki ±   0%     2.014Ki ±  0%       ~ (p=0.922 n=6)
SuperheroReadNext                        1.625Ki ±   0%     1.625Ki ±  0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                     112.0 ±   1%       112.0 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.743Ki ±   0%     2.743Ki ±  0%       ~ (p=0.903 n=6)
MapDecode/n=50                           11.23Ki ±   0%     11.25Ki ±  0%       ~ (p=0.158 n=6)
MapDecode/n=200                          54.66Ki ±   0%     54.58Ki ±  0%       ~ (p=0.242 n=6)
MapGenericDecode/n=10                    7.774Ki ±   0%     7.779Ki ±  0%       ~ (p=0.327 n=6)
MapGenericDecode/n=50                    34.14Ki ±   0%     34.11Ki ±  0%       ~ (p=0.145 n=6)
MapGenericDecode/n=200                   149.5Ki ±   0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                       3.188Ki ±   0%     3.189Ki ±  0%       ~ (p=0.654 n=6)
DecodeSlabSize/512                       2.688Ki ±   0%     2.688Ki ±  0%       ~ (p=0.766 n=6)
DecodeSlabSize/1024                      2.622Ki ±   0%     2.622Ki ±  0%       ~ (p=0.442 n=6)
DecodeSlabSize/4096                      2.621Ki ±   0%     2.615Ki ±  1%       ~ (p=0.396 n=6)
EncodeWriteBufSize/128                     73.00 ±   5%       75.00 ±  4%       ~ (p=0.275 n=6)
EncodeWriteBufSize/512                     59.00 ±   3%       58.00 ±  2%       ~ (p=0.294 n=6)
EncodeWriteBufSize/1024                    55.50 ±   3%       55.50 ±  1%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                    14.00 ±   7%       14.00 ±  7%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.140Ki ±   0%     4.139Ki ±  0%       ~ (p=0.106 n=6)
DecodeReadBufSize/512                    3.970Ki ±   0%     3.971Ki ±  0%       ~ (p=0.675 n=6)
DecodeReadBufSize/1024                   4.375Ki ±   0%     4.375Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                   7.345Ki ±   0%     7.345Ki ±  0%       ~ (p=0.608 n=6)
NullableUnionPtrDecode                     0.000 ±   0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±   0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±   0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  50%       2.000 ± 50%       ~ (p=1.000 n=6)
RecursiveRecordDecode                    1.562Ki ±   0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.43Ki ±   0%     11.43Ki ±  0%       ~ (p=0.219 n=6)
ResolvedRecordDecode                       4.000 ±  25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±   0%     721.6Ki ±  0%       ~ (p=0.478 n=6)
LargeBlockDecode/long_array              784.1Ki ±   0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±   0%     2.292Mi ±  0%       ~ (p=0.530 n=6)
LargeBlockDecode/generic_array           2.295Mi ±   0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±   0%     4.565Mi ±  0%       ~ (p=0.775 n=6)
UnionConverterEncoderBuild/2             8.061Ki ±   1%     8.051Ki ±  0%       ~ (p=0.331 n=6)
UnionConverterEncoderBuild/32            8.206Ki ±   1%     8.178Ki ±  1%       ~ (p=0.937 n=6)
UnionGenericDecode                       1.253Ki ±   0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         26.00 ±   4%       25.00 ±  4%       ~ (p=0.242 n=6)
UnionMapStructDecode                       916.0 ±   0%       916.0 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       113.0 ±   0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     900.0 ±   0%       900.0 ±  0%       ~ (p=0.636 n=6)
CodecBuildDisableCaching                 3.782Ki ±   0%     3.781Ki ±  0%       ~ (p=0.318 n=6)
SchemaParse                              39.92Ki ±   0%     39.92Ki ±  0%       ~ (p=0.946 n=6)
geomean                                                 ²                  -0.02%               ²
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
MapGenericDecode/n=10                     176.5 ±  0%      177.0 ±  1%       ~ (p=0.545 n=6)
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
DecodeReadBufSize/512                     12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 12%      8.000 ± 12%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                    8.000 ± 12%      8.000 ± 12%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      123.0 ±  0%      123.0 ±  0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.00 ±  8%      52.00 ±  2%       ~ (p=0.530 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ±  0%       ~ (p=0.775 n=6)
UnionConverterEncoderBuild/2              202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionGenericDecode                        24.00 ±  0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                 +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.518M ± 1%       1.510M ± 0%       ~ (p=0.310 n=6)
ZstdEncodeDecodeLowEntropyLong        104.3k ± 1%       103.5k ± 0%       ~ (p=0.065 n=6)
ZstdEncodeDecodeHighEntropyLong       67.51k ± 1%       67.78k ± 1%       ~ (p=0.093 n=6)
geomean                               220.3k            219.6k       -0.28%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     141.8Ki ± 19%   141.8Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    34.09Ki ±  8%   33.44Ki ± 2%       ~ (p=0.290 n=6)
ZstdEncodeDecodeHighEntropyLong   35.48Ki ±  1%   35.52Ki ± 1%       ~ (p=0.394 n=6)
geomean                           55.55Ki         55.22Ki       -0.61%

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
Crc64/64KB             853.1k ± 0%       853.1k ± 0%       ~ (p=0.589 n=6)
Crc64/4KB              53.37k ± 0%       53.36k ± 0%       ~ (p=0.848 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.732 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.197 n=6)
Sum/LittleEndian       53.36k ± 0%       53.36k ± 0%       ~ (p=0.485 n=6)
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
EncodeSmall              1.031k ± 0%       1.031k ± 0%       ~ (p=0.556 n=6)
EncodeRecord             1.322k ± 3%       1.301k ± 5%       ~ (p=0.937 n=6)
AppendEncodeSmall         863.8 ± 0%        863.9 ± 3%       ~ (p=0.416 n=6)
AppendEncodeRecord       1.107k ± 0%       1.106k ± 2%       ~ (p=0.786 n=6)
geomean                  1.068k            1.064k       -0.41%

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
