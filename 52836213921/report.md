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
ArrayEncode_Int32_1B/n=10                    1.656k ± 3%      1.655k ±  3%       ~ (p=0.660 n=6)
ArrayEncode_Int32_1B/n=100                   3.271k ± 0%      3.276k ±  1%       ~ (p=0.065 n=6)
ArrayEncode_Int32_1B/n=1000                  21.86k ± 0%      21.89k ±  0%       ~ (p=0.041 n=6)
ArrayEncode_Int32_2B/n=10                    1.726k ± 1%      1.728k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=100                   3.923k ± 0%      3.918k ±  0%       ~ (p=0.084 n=6)
ArrayEncode_Int32_2B/n=1000                  28.37k ± 0%      28.34k ±  0%       ~ (p=0.290 n=6)
ArrayEncode_Int32_Wide/n=10                  2.046k ± 1%      2.054k ±  1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100                 7.036k ± 0%      7.039k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=1000                59.48k ± 0%      59.40k ±  0%       ~ (p=0.065 n=6)
ArrayEncode_Int64_1B/n=10                    1.687k ± 3%      1.680k ±  3%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=100                   3.265k ± 0%      3.266k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000                  21.90k ± 0%      21.86k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=10                    1.729k ± 1%      1.726k ±  0%       ~ (p=0.370 n=6)
ArrayEncode_Int64_2B/n=100                   3.924k ± 0%      3.920k ±  0%       ~ (p=0.260 n=6)
ArrayEncode_Int64_2B/n=1000                  28.33k ± 0%      28.36k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=10                  2.487k ± 0%      2.495k ±  0%       ~ (p=0.100 n=6)
ArrayEncode_Int64_Wide/n=100                 11.23k ± 0%      11.24k ±  0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=1000                101.2k ± 0%      101.1k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10                    3.042k ± 3%      3.089k ±  2%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=100                   5.509k ± 1%      5.517k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=1000                  35.17k ± 0%      35.21k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10                    3.151k ± 1%      3.150k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=100                   8.542k ± 1%      8.542k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                  70.92k ± 0%      71.05k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=10                  3.448k ± 1%      3.447k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100                 12.12k ± 0%      12.15k ±  0%  +0.24% (p=0.006 n=6)
ArrayDecode_Int32_Wide/n=1000                111.4k ± 0%      111.3k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=10                    2.934k ± 0%      2.916k ±  0%  -0.64% (p=0.002 n=6)
ArrayDecode_Int64_1B/n=100                   5.524k ± 1%      5.516k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=1000                  34.54k ± 1%      34.66k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=10                    3.323k ± 0%      3.319k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=100                   8.723k ± 0%      8.726k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000                  73.30k ± 1%      73.43k ±  1%       ~ (p=0.310 n=6)
ArrayDecode_Int64_Wide/n=10                  4.288k ± 1%      4.286k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=100                 20.60k ± 0%      20.62k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000                195.7k ± 0%      196.1k ±  0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=10                     2.649k ± 1%      2.637k ±  0%       ~ (p=0.615 n=6)
ArrayDecode_Float32/n=100                    4.475k ± 1%      4.461k ±  1%       ~ (p=0.457 n=6)
ArrayDecode_Float32/n=1000                   26.40k ± 1%      26.37k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=10                     2.727k ± 1%      2.715k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=100                    4.812k ± 1%      4.816k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=1000                   28.96k ± 1%      29.05k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=10                        2.902k ± 2%      2.901k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                       6.829k ± 1%      6.827k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                      48.95k ± 1%      48.92k ±  1%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                      4.592k ± 2%      4.612k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100                     20.15k ± 0%      20.14k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000                    182.6k ± 1%      182.3k ±  1%       ~ (p=0.818 n=6)
UnionMapEncode/long                          3.013k ± 6%      2.975k ±  5%       ~ (p=0.699 n=6)
UnionMapEncode/string                        2.673k ± 4%      2.644k ±  4%       ~ (p=0.310 n=6)
TypeConvertersDecode/hit                      575.8 ± 1%       573.7 ±  2%       ~ (p=0.513 n=6)
TypeConvertersDecode/miss                     428.7 ± 0%       428.8 ± 15%       ~ (p=0.216 n=6)
GenericDecodeWithConverter                   5.071k ± 2%      5.074k ±  0%       ~ (p=0.818 n=6)
NullableUnionConverterDecode/ptr             2.770k ± 2%      2.769k ±  1%       ~ (p=0.853 n=6)
NullableUnionConverterDecode/slice           2.717k ± 1%      2.704k ±  2%       ~ (p=0.509 n=6)
EmbeddedValDecode                            1.335k ± 2%      1.335k ±  0%       ~ (p=0.621 n=6)
EmbeddedPtrDecode                            1.347k ± 2%      1.345k ±  2%       ~ (p=0.558 n=6)
EmbeddedValEncode                            1.255k ± 2%      1.230k ±  2%       ~ (p=0.026 n=6)
EmbeddedPtrEncode                            1.245k ± 1%      1.256k ±  2%       ~ (p=0.463 n=6)
EnumArrayTextMarshalerEncode/10              5.050k ± 1%      5.061k ±  2%       ~ (p=0.240 n=6)
EnumArrayTextMarshalerEncode/100             36.84k ± 0%      36.87k ±  0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000            357.8k ± 0%      358.2k ±  0%       ~ (p=0.132 n=6)
EnumEncode/symbols=3/index=0                 1.178k ± 4%      1.149k ±  6%       ~ (p=0.485 n=6)
EnumEncode/symbols=3/index=2                 1.242k ± 3%      1.222k ±  7%       ~ (p=0.240 n=6)
EnumEncode/symbols=100/index=0               1.139k ± 2%      1.156k ±  3%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=99              5.392k ± 0%      5.398k ±  0%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10                  19.68k ± 1%      19.60k ±  1%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100                 174.3k ± 1%      174.3k ±  3%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/1000                2.156M ± 2%      2.157M ±  3%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/10                    9.273k ± 0%      9.333k ±  1%       ~ (p=0.015 n=6)
MapTextMarshalerEncode/100                   68.94k ± 0%      69.03k ±  0%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000                  754.7k ± 0%      755.7k ±  0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                          11.95k ± 2%      11.96k ±  4%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                         94.67k ± 0%      94.60k ±  0%       ~ (p=0.240 n=6)
MapTimeKeyEncode/1000                        945.3k ± 0%      945.2k ±  0%       ~ (p=0.699 n=6)
SuperheroDecode                              3.921k ± 0%      3.935k ±  0%       ~ (p=0.394 n=6)
SuperheroEncode                              3.252k ± 1%      3.250k ±  1%       ~ (p=0.589 n=6)
PartialSuperheroDecode                       1.700k ± 1%      1.699k ±  2%       ~ (p=0.461 n=6)
SuperheroGenericDecode                       40.80k ± 2%      40.67k ±  2%       ~ (p=0.699 n=6)
SuperheroReadNext                            15.38k ± 3%      15.36k ±  2%       ~ (p=0.818 n=6)
SuperheroGenericEncode                       30.50k ± 1%      30.33k ±  2%       ~ (p=0.485 n=6)
SuperheroWriteFlush                          2.848k ± 1%      2.849k ±  1%       ~ (p=0.818 n=6)
MapDecode/n=10                               41.58k ± 0%      41.64k ±  0%       ~ (p=0.699 n=6)
MapDecode/n=50                               181.6k ± 1%      182.4k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=200                              808.9k ± 1%      810.1k ±  1%       ~ (p=0.818 n=6)
MapGenericDecode/n=10                        125.0k ± 1%      125.2k ±  1%       ~ (p=0.937 n=6)
MapGenericDecode/n=50                        571.5k ± 1%      573.5k ±  2%       ~ (p=0.818 n=6)
MapGenericDecode/n=200                       2.346M ± 1%      2.366M ±  1%       ~ (p=0.240 n=6)
DecodeSlabSize/128                           69.57k ± 1%      69.65k ±  1%       ~ (p=0.589 n=6)
DecodeSlabSize/512                           65.49k ± 0%      65.45k ±  1%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                          64.92k ± 0%      64.86k ±  0%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                          64.56k ± 0%      64.42k ±  1%       ~ (p=0.240 n=6)
EncodeWriteBufSize/128                       49.63k ± 0%      49.69k ±  0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/512                       49.37k ± 0%      49.36k ±  0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/1024                      49.35k ± 0%      49.36k ±  0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                      49.32k ± 0%      49.33k ±  0%       ~ (p=0.589 n=6)
DecodeReadBufSize/128                        77.19k ± 0%      77.44k ±  1%       ~ (p=0.240 n=6)
DecodeReadBufSize/512                        69.47k ± 1%      69.65k ±  0%       ~ (p=0.937 n=6)
DecodeReadBufSize/1024                       68.13k ± 1%      67.87k ±  0%       ~ (p=0.065 n=6)
DecodeReadBufSize/4096                       67.84k ± 1%      67.77k ±  1%       ~ (p=0.900 n=6)
NullableUnionPtrDecode                        990.5 ± 2%       990.9 ±  2%       ~ (p=0.526 n=6)
NullableUnionSliceDecode                     1.118k ± 1%      1.110k ±  2%       ~ (p=0.838 n=6)
SkipUnionRecordDecode                        1.637k ± 2%      1.637k ±  1%       ~ (p=0.621 n=6)
SkipRecursiveUnionDecode                     5.210k ± 1%      5.212k ±  0%       ~ (p=0.818 n=6)
RecursiveRecordDecode                        75.10k ± 4%      75.52k ±  0%       ~ (p=0.132 n=6)
RecursiveArrayDecode                         243.1k ± 1%      243.2k ±  0%       ~ (p=0.699 n=6)
ResolvedRecordDecode                         1.880k ± 1%      1.882k ±  1%       ~ (p=0.310 n=6)
RecursiveReadNext                            2.475M ± 4%      2.486M ±  4%       ~ (p=0.818 n=6)
LargeBlockDecode/long_array                  2.594M ± 0%      2.594M ±  0%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array               83.35M ± 0%      83.39M ±  0%       ~ (p=0.310 n=6)
LargeBlockDecode/map                         85.76M ± 0%      85.74M ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2                 84.99k ± 3%      85.40k ±  1%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32                84.13k ± 3%      85.24k ±  1%       ~ (p=0.310 n=6)
UnionGenericDecode                           16.63k ± 1%      16.63k ±  1%       ~ (p=0.937 n=6)
UnionGenericEncode                           10.18k ± 1%      10.23k ±  2%       ~ (p=0.699 n=6)
UnionMapStructDecode                         13.24k ± 2%      13.37k ±  2%       ~ (p=0.041 n=6)
UnionResolvedStructDecode/registered         3.843k ± 1%      3.892k ±  2%       ~ (p=0.310 n=6)
UnionResolvedStructDecode/unregistered       12.57k ± 1%      12.65k ±  2%       ~ (p=0.394 n=6)
CodecBuildDisableCaching                     50.16k ± 1%      50.68k ±  2%       ~ (p=0.240 n=6)
SchemaParse                                  536.5k ± 1%      537.7k ±  1%       ~ (p=0.818 n=6)
geomean                                      19.68k           19.69k        +0.03%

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
ArrayDecode_Int32_1B/n=1000                832.0 ±  0%       832.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                851.0 ±  0%       851.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              865.0 ±  0%       865.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                855.0 ±  0%       855.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                897.0 ±  0%       899.0 ±  1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              994.0 ±  1%       995.0 ±  1%       ~ (p=0.773 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 830.0 ±  0%       829.0 ±  0%       ~ (p=0.080 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 855.5 ±  0%       856.0 ±  0%       ~ (p=0.935 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    818.0 ±  0%       818.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                9.454Ki ±  0%     9.460Ki ±  0%       ~ (p=0.405 n=6)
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
EnumArrayTextMarshalerEncode/10            73.00 ±  1%       73.00 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100           456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        4.345Ki ±  0%     4.345Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.883Ki ±  0%     4.883Ki ±  0%       ~ (p=0.364 n=6)
MapTextUnmarshalerDecode/1000            96.84Ki ±  0%     96.82Ki ±  0%       ~ (p=0.242 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.25Ki ±  0%     15.25Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                     2.501Ki ±  0%     2.500Ki ±  0%       ~ (p=0.545 n=6)
MapTimeKeyEncode/1000                    30.62Ki ±  2%     30.62Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                            50.00 ±  0%       50.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                     10.00 ±  0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                   2.009Ki ±  0%     2.009Ki ±  0%       ~ (p=0.974 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.736Ki ±  0%     2.735Ki ±  0%       ~ (p=0.870 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.25Ki ±  0%       ~ (p=0.063 n=6)
MapDecode/n=200                          54.66Ki ±  0%     54.61Ki ±  0%       ~ (p=0.641 n=6)
MapGenericDecode/n=10                    7.762Ki ±  0%     7.760Ki ±  0%       ~ (p=0.838 n=6)
MapGenericDecode/n=50                    34.15Ki ±  0%     34.14Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.4Ki ±  0%       ~ (p=0.494 n=6)
DecodeSlabSize/128                       3.172Ki ±  0%     3.171Ki ±  0%       ~ (p=0.152 n=6)
DecodeSlabSize/512                       2.672Ki ±  0%     2.671Ki ±  0%       ~ (p=0.108 n=6)
DecodeSlabSize/1024                      2.606Ki ±  0%     2.605Ki ±  0%       ~ (p=0.407 n=6)
DecodeSlabSize/4096                      2.603Ki ±  0%     2.600Ki ±  0%       ~ (p=0.069 n=6)
EncodeWriteBufSize/128                     54.50 ±  3%       54.50 ±  3%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                     43.00 ±  2%       42.50 ±  4%       ~ (p=0.697 n=6)
EncodeWriteBufSize/1024                    41.00 ±  2%       40.50 ±  4%       ~ (p=0.494 n=6)
EncodeWriteBufSize/4096                    10.00 ± 10%       10.00 ± 10%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.121Ki ±  0%     4.121Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                    3.955Ki ±  0%     3.956Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.360Ki ±  0%     4.360Ki ±  0%       ~ (p=0.688 n=6)
DecodeReadBufSize/4096                   7.330Ki ±  0%     7.330Ki ±  0%       ~ (p=0.545 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.42Ki ±  0%     11.42Ki ±  0%       ~ (p=0.299 n=6)
ResolvedRecordDecode                       4.000 ± 25%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.779 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.472 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.407 n=6)
UnionConverterEncoderBuild/2             8.069Ki ±  1%     8.042Ki ±  0%       ~ (p=0.180 n=6)
UnionConverterEncoderBuild/32            8.155Ki ±  0%     8.169Ki ±  0%       ~ (p=0.623 n=6)
UnionGenericDecode                       1.253Ki ±  0%     1.253Ki ±  0%       ~ (p=1.000 n=6)
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       915.0 ±  0%       915.0 ±  0%       ~ (p=0.455 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     898.5 ±  0%       898.5 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.777Ki ±  0%     3.777Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.94Ki ±  0%     39.93Ki ±  0%       ~ (p=0.790 n=6)
geomean                                                ²                  -0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │    base.txt    │              head.txt               │
                                       │   allocs/op    │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ±  0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ±  0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ±  0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ±  0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ±  0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ±  0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ±  0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ±  0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ±  0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ±  0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ±  0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ±  0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ±  0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ±  0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ±  0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ±  0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ±  0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ±  0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ±  0%      176.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ±  0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ±  0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        25.00 ±  0%      25.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        5.000 ± 20%      5.000 ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                       3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     28.00 ±  0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ±  0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ±  0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ±  0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ±  0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      122.0 ±  0%      122.0 ± 0%       ~ (p=1.000 n=6) ¹
ResolvedRecordDecode                      0.000 ±  0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ±  0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ±  0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ±  3%      53.00 ± 4%       ~ (p=0.472 n=6)
LargeBlockDecode/generic_array           100.0k ±  0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                     100.8k ±  0%     100.8k ± 0%       ~ (p=0.407 n=6)
UnionConverterEncoderBuild/2              202.0 ±  0%      201.0 ± 0%       ~ (p=0.242 n=6)
UnionConverterEncoderBuild/32             202.0 ±  0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ±  0%      24.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ±  0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ±  0%      19.00 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ±  0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ±  0%      17.00 ± 0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ±  0%      70.00 ± 0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ±  0%      738.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                               ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 1%       1.509M ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        103.6k ± 1%       103.8k ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       67.25k ± 1%       66.42k ± 1%       ~ (p=0.041 n=6)
geomean                               219.0k            218.3k       -0.33%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     97.60Ki ± 11%   97.60Ki ± 0%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    29.76Ki ±  6%   28.63Ki ± 5%       ~ (p=0.803 n=6)
ZstdEncodeDecodeHighEntropyLong   34.59Ki ±  2%   34.13Ki ± 2%       ~ (p=0.132 n=6)
geomean                           46.49Ki         45.69Ki       -1.71%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.848 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.418 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.589 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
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
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
