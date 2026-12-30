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
ArrayEncode_Int32_1B/n=10                    1.676k ± 3%      1.658k ±  1%       ~ (p=0.093 n=6)
ArrayEncode_Int32_1B/n=100                   3.272k ± 0%      3.272k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000                  21.88k ± 1%      21.87k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=10                    1.741k ± 0%      1.740k ±  1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100                   3.923k ± 0%      3.926k ±  0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=1000                  28.35k ± 0%      28.34k ±  0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10                  2.055k ± 1%      2.061k ±  0%       ~ (p=0.093 n=6)
ArrayEncode_Int32_Wide/n=100                 7.039k ± 0%      7.034k ±  0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=1000                59.35k ± 0%      59.44k ±  0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_1B/n=10                    1.684k ± 1%      1.691k ±  1%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=100                   3.261k ± 0%      3.264k ±  0%       ~ (p=0.669 n=6)
ArrayEncode_Int64_1B/n=1000                  21.87k ± 0%      21.87k ±  0%       ~ (p=0.853 n=6)
ArrayEncode_Int64_2B/n=10                    1.724k ± 1%      1.732k ±  0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=100                   3.924k ± 0%      3.921k ±  0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000                  28.33k ± 0%      28.34k ±  0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=10                  2.493k ± 0%      2.492k ±  0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=100                 11.23k ± 0%      11.24k ±  0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=1000                101.0k ± 0%      101.0k ±  0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10                    3.033k ± 2%      3.100k ±  2%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=100                   5.535k ± 1%      5.517k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=1000                  35.11k ± 0%      35.15k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=10                    3.165k ± 1%      3.149k ±  2%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100                   8.546k ± 0%      8.544k ±  0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000                  70.97k ± 0%      70.78k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=10                  3.456k ± 1%      3.441k ±  0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=100                 12.13k ± 0%      12.12k ±  0%       ~ (p=0.093 n=6)
ArrayDecode_Int32_Wide/n=1000                111.3k ± 0%      111.3k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_1B/n=10                    2.921k ± 1%      2.916k ±  1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100                   5.521k ± 1%      5.527k ±  0%       ~ (p=0.457 n=6)
ArrayDecode_Int64_1B/n=1000                  34.63k ± 0%      34.48k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_2B/n=10                    3.334k ± 0%      3.313k ±  1%       ~ (p=0.026 n=6)
ArrayDecode_Int64_2B/n=100                   8.718k ± 0%      8.698k ±  0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_2B/n=1000                  73.13k ± 0%      73.08k ±  0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10                  4.290k ± 0%      4.292k ±  1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=100                 20.61k ± 0%      20.62k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000                195.8k ± 0%      196.0k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                     2.630k ± 0%      2.640k ±  0%       ~ (p=0.026 n=6)
ArrayDecode_Float32/n=100                    4.472k ± 1%      4.471k ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=1000                   26.28k ± 1%      26.36k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=10                     2.738k ± 2%      2.711k ±  1%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=100                    4.813k ± 1%      4.807k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=1000                   28.95k ± 1%      28.89k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                        2.901k ± 1%      2.900k ±  1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=100                       6.831k ± 1%      6.819k ±  1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                      48.85k ± 1%      48.74k ±  0%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                      4.634k ± 1%      4.647k ±  1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                     20.16k ± 0%      20.17k ±  0%       ~ (p=0.310 n=6)
ArrayDecode_String/n=1000                    183.0k ± 1%      182.5k ±  0%       ~ (p=0.093 n=6)
UnionMapEncode/long                          2.839k ± 6%      2.908k ±  5%       ~ (p=0.394 n=6)
UnionMapEncode/string                        2.555k ± 2%      2.605k ±  5%       ~ (p=0.310 n=6)
TypeConvertersDecode/hit                      571.0 ± 1%       569.4 ±  2%       ~ (p=0.240 n=6)
TypeConvertersDecode/miss                     428.7 ± 0%       428.8 ± 15%       ~ (p=0.619 n=6)
GenericDecodeWithConverter                   5.056k ± 1%      5.069k ±  1%       ~ (p=1.000 n=6)
NullableUnionConverterDecode/ptr             2.767k ± 0%      2.767k ±  0%       ~ (p=0.699 n=6)
NullableUnionConverterDecode/slice           2.706k ± 2%      2.701k ±  1%       ~ (p=0.589 n=6)
EmbeddedValDecode                            1.335k ± 4%      1.345k ±  1%       ~ (p=0.818 n=6)
EmbeddedPtrDecode                            1.355k ± 3%      1.343k ±  2%       ~ (p=0.240 n=6)
EmbeddedValEncode                            1.230k ± 2%      1.254k ±  4%       ~ (p=0.065 n=6)
EmbeddedPtrEncode                            1.233k ± 2%      1.232k ±  2%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/10              5.058k ± 2%      5.056k ±  2%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100             36.85k ± 0%      36.84k ±  0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000            357.6k ± 0%      358.1k ±  0%       ~ (p=0.240 n=6)
EnumEncode/symbols=3/index=0                 1.154k ± 2%      1.166k ±  6%       ~ (p=0.368 n=6)
EnumEncode/symbols=3/index=2                 1.225k ± 1%      1.218k ±  5%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0               1.143k ± 3%      1.126k ±  2%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99              5.377k ± 0%      5.380k ±  0%       ~ (p=0.732 n=6)
MapTextUnmarshalerDecode/10                  19.64k ± 1%      19.61k ±  1%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100                 166.7k ± 1%      173.5k ±  5%       ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/1000                2.090M ± 0%      2.092M ±  4%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/10                    9.310k ± 2%      9.309k ±  1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/100                   69.08k ± 0%      69.02k ±  0%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/1000                  754.3k ± 1%      755.0k ±  1%       ~ (p=0.310 n=6)
MapTimeKeyEncode/10                          11.91k ± 3%      11.91k ±  0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                         94.60k ± 0%      94.58k ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                        943.1k ± 0%      944.3k ±  0%       ~ (p=0.394 n=6)
SuperheroDecode                              3.925k ± 1%      3.924k ±  1%       ~ (p=0.981 n=6)
SuperheroEncode                              3.237k ± 1%      3.249k ±  1%       ~ (p=0.485 n=6)
PartialSuperheroDecode                       1.710k ± 1%      1.686k ±  1%       ~ (p=0.058 n=6)
SuperheroGenericDecode                       40.67k ± 2%      40.67k ±  2%       ~ (p=0.818 n=6)
SuperheroReadNext                            15.34k ± 3%      15.48k ±  3%       ~ (p=0.240 n=6)
SuperheroGenericEncode                       30.52k ± 1%      30.56k ±  1%       ~ (p=0.937 n=6)
SuperheroWriteFlush                          2.832k ± 1%      2.842k ±  1%       ~ (p=0.937 n=6)
MapDecode/n=10                               41.46k ± 1%      41.48k ±  0%       ~ (p=1.000 n=6)
MapDecode/n=50                               182.0k ± 1%      182.1k ±  1%       ~ (p=1.000 n=6)
MapDecode/n=200                              809.3k ± 0%      808.1k ±  1%       ~ (p=0.937 n=6)
MapGenericDecode/n=10                        123.3k ± 1%      124.1k ±  2%       ~ (p=0.310 n=6)
MapGenericDecode/n=50                        568.4k ± 1%      574.1k ±  1%       ~ (p=0.041 n=6)
MapGenericDecode/n=200                       2.347M ± 1%      2.353M ±  1%       ~ (p=0.240 n=6)
DecodeSlabSize/128                           69.50k ± 0%      69.59k ±  0%       ~ (p=0.132 n=6)
DecodeSlabSize/512                           65.30k ± 0%      65.41k ±  0%       ~ (p=0.394 n=6)
DecodeSlabSize/1024                          64.87k ± 0%      64.76k ±  0%       ~ (p=0.485 n=6)
DecodeSlabSize/4096                          64.37k ± 0%      64.43k ±  0%       ~ (p=0.180 n=6)
EncodeWriteBufSize/128                       49.59k ± 0%      49.58k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/512                       49.32k ± 0%      49.32k ±  0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                      49.32k ± 0%      49.32k ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096                      49.31k ± 0%      49.30k ±  0%       ~ (p=0.132 n=6)
DecodeReadBufSize/128                        77.09k ± 1%      77.23k ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                        69.41k ± 1%      69.62k ±  0%       ~ (p=0.394 n=6)
DecodeReadBufSize/1024                       67.93k ± 0%      67.87k ±  0%       ~ (p=0.485 n=6)
DecodeReadBufSize/4096                       67.75k ± 0%      67.69k ±  0%       ~ (p=0.818 n=6)
NullableUnionPtrDecode                        978.7 ± 1%       990.8 ±  2%       ~ (p=0.069 n=6)
NullableUnionSliceDecode                     1.110k ± 2%      1.132k ±  4%       ~ (p=0.394 n=6)
SkipUnionRecordDecode                        1.636k ± 1%      1.636k ±  1%       ~ (p=0.472 n=6)
SkipRecursiveUnionDecode                     5.209k ± 1%      5.211k ±  0%       ~ (p=0.119 n=6)
RecursiveRecordDecode                        75.81k ± 1%      75.16k ±  0%       ~ (p=0.394 n=6)
RecursiveArrayDecode                         245.0k ± 1%      243.6k ±  1%       ~ (p=0.310 n=6)
ResolvedRecordDecode                         1.881k ± 1%      1.881k ±  3%       ~ (p=0.853 n=6)
RecursiveReadNext                            2.500M ± 2%      2.466M ±  4%       ~ (p=0.310 n=6)
LargeBlockDecode/long_array                  2.590M ± 0%      2.594M ±  0%       ~ (p=0.589 n=6)
LargeBlockDecode/record_array                28.23M ± 0%      28.23M ±  0%       ~ (p=0.818 n=6)
LargeBlockDecode/generic_array               83.42M ± 0%      83.34M ±  0%       ~ (p=0.093 n=6)
LargeBlockDecode/map                         85.73M ± 0%      85.76M ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2                 85.74k ± 1%      85.16k ±  2%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32                84.79k ± 1%      84.71k ±  1%       ~ (p=0.818 n=6)
UnionGenericDecode                           16.57k ± 2%      16.66k ±  1%       ~ (p=0.818 n=6)
UnionGenericEncode                           10.15k ± 1%      10.11k ±  1%       ~ (p=0.093 n=6)
UnionMapStructDecode                         13.42k ± 2%      13.41k ±  2%       ~ (p=0.937 n=6)
UnionResolvedStructDecode/registered         3.826k ± 1%      3.827k ±  2%       ~ (p=0.699 n=6)
UnionResolvedStructDecode/unregistered       12.53k ± 1%      12.50k ±  1%       ~ (p=0.485 n=6)
CodecBuildDisableCaching                     50.24k ± 4%      50.28k ±  3%       ~ (p=0.937 n=6)
SchemaParse                                  539.5k ± 1%      538.9k ±  1%       ~ (p=0.818 n=6)
geomean                                      19.65k           19.66k        +0.08%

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
ArrayDecode_Int32_1B/n=1000                829.0 ±  0%       829.5 ±  0%       ~ (p=0.494 n=6)
ArrayDecode_Int32_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000                846.0 ±  0%       846.5 ±  0%       ~ (p=0.374 n=6)
ArrayDecode_Int32_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000              858.0 ±  2%       859.0 ±  0%       ~ (p=0.576 n=6)
ArrayDecode_Int64_1B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000                850.0 ±  0%       850.0 ±  0%       ~ (p=0.864 n=6)
ArrayDecode_Int64_2B/n=10                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000                886.5 ±  0%       888.5 ±  0%       ~ (p=0.288 n=6)
ArrayDecode_Int64_Wide/n=10                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100               808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000              972.0 ±  0%       974.5 ±  1%       ~ (p=0.455 n=6)
ArrayDecode_Float32/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                 827.5 ±  0%       827.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                   808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                  808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                 851.0 ±  0%       850.5 ±  0%       ~ (p=0.835 n=6)
ArrayDecode_Bool/n=10                      808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                     808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                    817.0 ±  0%       817.0 ±  0%       ~ (p=0.455 n=6)
ArrayDecode_String/n=10                  1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                 1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000                9.395Ki ±  0%     9.399Ki ±  0%       ~ (p=0.892 n=6)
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
EnumArrayTextMarshalerEncode/1000        4.334Ki ±  0%     4.336Ki ±  0%       ~ (p=0.236 n=6)
EnumEncode/symbols=3/index=0               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2               17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0             17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99            18.00 ±  6%       18.00 ±  6%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10                645.0 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100             4.880Ki ±  0%     4.883Ki ±  0%       ~ (p=0.816 n=6)
MapTextUnmarshalerDecode/1000            96.83Ki ±  0%     96.83Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10                  344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100               1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              15.19Ki ±  0%     15.19Ki ±  0%       ~ (p=0.636 n=6)
MapTimeKeyEncode/10                        441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                     2.497Ki ±  0%     2.497Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000                    29.76Ki ±  1%     29.91Ki ±  1%       ~ (p=0.545 n=6)
SuperheroDecode                            49.00 ±  2%       49.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                            113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    10.000 ± 10%       9.500 ±  5%       ~ (p=1.000 n=6)
SuperheroGenericDecode                   2.007Ki ±  0%     2.006Ki ±  0%       ~ (p=0.784 n=6)
SuperheroReadNext                        1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                     112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                        0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                           2.732Ki ±  0%     2.732Ki ±  0%       ~ (p=0.955 n=6)
MapDecode/n=50                           11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.825 n=6)
MapDecode/n=200                          54.63Ki ±  0%     54.62Ki ±  0%       ~ (p=0.242 n=6)
MapGenericDecode/n=10                    7.760Ki ±  0%     7.759Ki ±  0%       ~ (p=0.812 n=6)
MapGenericDecode/n=50                    34.12Ki ±  0%     34.11Ki ±  0%       ~ (p=0.515 n=6)
MapGenericDecode/n=200                   149.5Ki ±  0%     149.6Ki ±  0%       ~ (p=0.545 n=6)
DecodeSlabSize/128                       3.166Ki ±  0%     3.167Ki ±  0%       ~ (p=0.766 n=6)
DecodeSlabSize/512                       2.667Ki ±  0%     2.667Ki ±  0%       ~ (p=0.281 n=6)
DecodeSlabSize/1024                      2.601Ki ±  0%     2.601Ki ±  0%       ~ (p=0.693 n=6)
DecodeSlabSize/4096                      2.594Ki ±  0%     2.595Ki ±  0%       ~ (p=0.333 n=6)
EncodeWriteBufSize/128                     48.00 ±  4%       47.50 ±  3%       ~ (p=0.671 n=6)
EncodeWriteBufSize/512                     37.00 ±  5%       37.00 ±  5%       ~ (p=0.656 n=6)
EncodeWriteBufSize/1024                    35.50 ±  4%       35.50 ±  4%       ~ (p=0.535 n=6)
EncodeWriteBufSize/4096                    9.000 ± 11%       9.000 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                    4.114Ki ±  0%     4.114Ki ±  0%       ~ (p=0.758 n=6)
DecodeReadBufSize/512                    3.950Ki ±  0%     3.950Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                   4.355Ki ±  0%     4.355Ki ±  0%       ~ (p=0.636 n=6)
DecodeReadBufSize/4096                   7.325Ki ±  0%     7.324Ki ±  0%       ~ (p=0.470 n=6)
NullableUnionPtrDecode                     0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                   5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                      2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                   2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                    1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                     11.41Ki ±  0%     11.41Ki ±  0%       ~ (p=0.331 n=6)
ResolvedRecordDecode                       3.500 ± 14%       4.000 ± 25%       ~ (p=1.000 n=6)
RecursiveReadNext                        721.6Ki ±  0%     721.5Ki ±  0%       ~ (p=0.199 n=6)
LargeBlockDecode/long_array              784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array            2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.424 n=6)
LargeBlockDecode/map                     4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.864 n=6)
UnionConverterEncoderBuild/2             8.060Ki ±  0%     8.060Ki ±  0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32            8.150Ki ±  0%     8.144Ki ±  0%       ~ (p=0.913 n=6)
UnionGenericDecode                       1.252Ki ±  0%     1.252Ki ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                         25.00 ±  0%       25.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                       914.0 ±  0%       914.5 ±  0%       ~ (p=1.000 n=6)
UnionResolvedStructDecode/registered       112.0 ±  0%       112.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered     898.0 ±  0%       898.0 ±  0%       ~ (p=1.000 n=6)
CodecBuildDisableCaching                 3.775Ki ±  0%     3.775Ki ±  0%       ~ (p=1.000 n=6)
SchemaParse                              39.94Ki ±  0%     39.94Ki ±  0%       ~ (p=0.905 n=6)
geomean                                                ²                  +0.07%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                       │   base.txt    │               head.txt               │
                                       │   allocs/op   │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10                 2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100                2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000             2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                    4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000                   4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10                   5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100                  6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000                 27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/long                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapEncode/string                     1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/hit                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
TypeConvertersDecode/miss                 0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
GenericDecodeWithConverter                8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/ptr          3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionConverterDecode/slice        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                         0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                         1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10           12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100          102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000        1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2              2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10               36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100              306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000            3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10                 14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100                104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000              1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                       4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                      4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                     4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                           0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                           1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode                    60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                         28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                       0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                            56.00 ± 0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                            218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                           830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                     176.0 ± 0%      176.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                     778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200                   3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                        25.00 ± 0%      25.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                        5.000 ± 0%      5.000 ± 20%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                       3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                       1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096                   0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                     28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                     11.00 ± 0%      11.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024                    8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096                    7.000 ± 0%      7.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                     0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                     100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveArrayDecode                      122.0 ± 1%      122.0 ±  0%       ~ (p=1.000 n=6)
ResolvedRecordDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                        4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array               2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array             52.50 ± 3%      52.50 ±  3%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array           100.0k ± 0%     100.0k ±  0%       ~ (p=0.424 n=6)
LargeBlockDecode/map                     100.8k ± 0%     100.8k ±  0%       ~ (p=0.864 n=6)
UnionConverterEncoderBuild/2              202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32             202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericDecode                        24.00 ± 0%      24.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionGenericEncode                        1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionMapStructDecode                      19.00 ± 0%      19.00 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/registered      3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionResolvedStructDecode/unregistered    17.00 ± 0%      17.00 ±  0%       ~ (p=1.000 n=6) ¹
CodecBuildDisableCaching                  70.00 ± 0%      70.00 ±  0%       ~ (p=1.000 n=6) ¹
SchemaParse                               738.0 ± 0%      738.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                              ²                 +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.509M ± 1%       1.506M ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong        103.8k ± 1%       103.0k ± 1%       ~ (p=0.041 n=6)
ZstdEncodeDecodeHighEntropyLong       66.92k ± 1%       66.72k ± 1%       ~ (p=0.818 n=6)
geomean                               218.8k            217.9k       -0.40%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     88.77Ki ± 15%   88.77Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    26.89Ki ±  1%   26.45Ki ± 4%       ~ (p=0.281 n=6)
ZstdEncodeDecodeHighEntropyLong   34.18Ki ±  1%   34.01Ki ± 1%       ~ (p=0.180 n=6)
geomean                           43.37Ki         43.06Ki       -0.72%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
DeflateEncode                     3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.621        2.621       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       852.9k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.671 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.260 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.310 n=6)
geomean                70.44k            70.44k       +0.00%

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
EncodeSmall              1.030k ± 0%       1.029k ± 0%       ~ (p=0.407 n=6)
EncodeRecord             1.297k ± 1%       1.287k ± 1%       ~ (p=0.255 n=6)
AppendEncodeSmall         862.5 ± 0%        861.8 ± 0%       ~ (p=0.160 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 0%       ~ (p=0.909 n=6)
geomean                  1.062k            1.059k       -0.25%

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
