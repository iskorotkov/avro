## Benchmark report

**No change over 3%**

`9921cca` (base) vs `6c76a30` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                  │    base.txt     │               head.txt                │
                                  │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10               1.657k ± 1%       1.658k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100              3.275k ± 0%       3.270k ± 0%       ~ (p=0.288 n=6)
ArrayEncode_Int32_1B/n=1000             21.89k ± 0%       21.88k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=10               1.729k ± 0%       1.727k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=100              3.924k ± 0%       3.925k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000             28.36k ± 0%       28.36k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=10             2.047k ± 0%       2.048k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100            7.035k ± 0%       7.035k ± 0%       ~ (p=0.859 n=6)
ArrayEncode_Int32_Wide/n=1000           59.44k ± 0%       59.43k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10               1.681k ± 2%       1.688k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100              3.271k ± 0%       3.265k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=1000             21.87k ± 0%       21.88k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=10               1.724k ± 0%       1.726k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=100              3.920k ± 0%       3.924k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=1000             28.33k ± 0%       28.34k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=10             2.485k ± 0%       2.490k ± 0%       ~ (p=0.372 n=6)
ArrayEncode_Int64_Wide/n=100            11.23k ± 0%       11.24k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.1k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=10               3.043k ± 3%       3.072k ± 2%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=100              5.511k ± 0%       5.522k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=1000             35.20k ± 0%       35.17k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=10               3.154k ± 1%       3.139k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=100              8.521k ± 0%       8.540k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Int32_2B/n=1000             71.00k ± 0%       70.93k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_Wide/n=10             3.441k ± 1%       3.443k ± 0%       ~ (p=0.853 n=6)
ArrayDecode_Int32_Wide/n=100            12.09k ± 1%       12.11k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=1000           111.4k ± 0%       111.3k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=10               2.924k ± 1%       2.917k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=100              5.538k ± 1%       5.532k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000             34.63k ± 1%       34.66k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10               3.327k ± 1%       3.320k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=100              8.724k ± 1%       8.722k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000             73.46k ± 0%       73.24k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10             4.290k ± 1%       4.286k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=100            20.62k ± 0%       20.63k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000           196.5k ± 0%       196.2k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=10                2.629k ± 1%       2.639k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=100               4.472k ± 0%       4.491k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_Float32/n=1000              26.32k ± 1%       26.36k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                2.718k ± 1%       2.718k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=100               4.820k ± 1%       4.811k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=1000              28.99k ± 1%       28.99k ± 1%       ~ (p=0.732 n=6)
ArrayDecode_Bool/n=10                   2.921k ± 1%       2.895k ± 1%       ~ (p=0.024 n=6)
ArrayDecode_Bool/n=100                  6.834k ± 1%       6.823k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=1000                 48.96k ± 1%       48.78k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=10                 4.624k ± 0%       4.611k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=100                20.13k ± 0%       20.10k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_String/n=1000               183.2k ± 1%       182.9k ± 1%       ~ (p=0.093 n=6)
EmbeddedValDecode                       1.341k ± 0%       1.351k ± 1%       ~ (p=0.394 n=6)
EmbeddedPtrDecode                       1.358k ± 1%       1.347k ± 2%       ~ (p=0.485 n=6)
EmbeddedValEncode                       1.251k ± 6%       1.251k ± 6%       ~ (p=0.937 n=6)
EmbeddedPtrEncode                       1.234k ± 2%       1.255k ± 2%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/10         5.052k ± 1%       5.079k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100        36.86k ± 0%       36.88k ± 0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000       358.1k ± 0%       358.0k ± 0%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=0            1.196k ± 6%       1.169k ± 6%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2            1.239k ± 3%       1.217k ± 8%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0          1.150k ± 1%       1.151k ± 3%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99         5.399k ± 1%       5.385k ± 0%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10             19.69k ± 1%       19.76k ± 1%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100            172.9k ± 5%       171.6k ± 4%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000           2.091M ± 4%       2.098M ± 4%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/10               9.334k ± 1%       9.310k ± 3%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100              69.12k ± 0%       68.93k ± 0%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/1000             755.9k ± 0%       755.1k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                     11.98k ± 1%       11.95k ± 1%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                    94.69k ± 0%       94.75k ± 0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                   944.5k ± 0%       943.1k ± 0%       ~ (p=0.485 n=6)
SuperheroDecode                         3.931k ± 1%       3.925k ± 1%       ~ (p=1.000 n=6)
SuperheroEncode                         3.232k ± 1%       3.229k ± 2%       ~ (p=0.485 n=6)
PartialSuperheroDecode                  1.708k ± 1%       1.697k ± 1%       ~ (p=0.623 n=6)
SuperheroGenericDecode                  41.04k ± 3%       41.86k ± 3%       ~ (p=0.394 n=6)
SuperheroReadNext                       15.43k ± 4%       15.35k ± 1%       ~ (p=0.485 n=6)
SuperheroGenericEncode                  5.054k ± 2%       5.050k ± 3%       ~ (p=0.937 n=6)
SuperheroWriteFlush                     2.826k ± 1%       2.829k ± 2%       ~ (p=0.485 n=6)
MapDecode/n=10                          41.38k ± 1%       41.57k ± 1%       ~ (p=0.180 n=6)
MapDecode/n=50                          180.7k ± 1%       182.0k ± 1%       ~ (p=0.621 n=6)
MapDecode/n=200                         816.1k ± 1%       812.5k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=10                   124.0k ± 2%       124.3k ± 1%       ~ (p=1.000 n=6)
MapGenericDecode/n=50                   566.2k ± 1%       567.2k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=200                  2.340M ± 1%       2.337M ± 2%       ~ (p=0.818 n=6)
DecodeSlabSize/128                      69.54k ± 0%       69.80k ± 1%       ~ (p=0.132 n=6)
DecodeSlabSize/512                      65.47k ± 1%       65.41k ± 0%       ~ (p=0.937 n=6)
DecodeSlabSize/1024                     64.80k ± 0%       64.86k ± 0%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                     64.61k ± 0%       64.60k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/128                  49.69k ± 0%       49.65k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/512                  49.37k ± 0%       49.37k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/1024                 49.36k ± 0%       49.35k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                 49.33k ± 0%       49.34k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/128                   77.35k ± 0%       77.58k ± 0%       ~ (p=0.065 n=6)
DecodeReadBufSize/512                   69.34k ± 0%       69.53k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/1024                  68.23k ± 1%       67.92k ± 0%       ~ (p=0.132 n=6)
DecodeReadBufSize/4096                  67.95k ± 0%       67.66k ± 1%       ~ (p=0.394 n=6)
NullableUnionPtrDecode                   979.7 ± 1%        979.4 ± 1%       ~ (p=0.310 n=6)
NullableUnionSliceDecode                1.133k ± 2%       1.130k ± 1%       ~ (p=0.937 n=6)
SkipUnionRecordDecode                   1.624k ± 1%       1.625k ± 2%       ~ (p=0.818 n=6)
SkipRecursiveUnionDecode                5.211k ± 0%       5.208k ± 0%       ~ (p=0.699 n=6)
RecursiveRecordDecode                   74.82k ± 2%       75.37k ± 1%       ~ (p=0.240 n=6)
RecursiveReadNext                       2.478M ± 4%       2.502M ± 4%       ~ (p=0.818 n=6)
LargeBlockDecode/long_array             2.600M ± 1%       2.598M ± 1%       ~ (p=0.818 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array          83.44M ± 0%       83.37M ± 1%       ~ (p=0.310 n=6)
LargeBlockDecode/map                    85.75M ± 0%       85.74M ± 0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2            85.70k ± 1%       85.48k ± 1%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32           84.24k ± 2%       84.89k ± 4%       ~ (p=0.310 n=6)
geomean                                 22.41k            22.41k       -0.01%

                                  │    base.txt     │               head.txt               │
                                  │      B/op       │     B/op      vs base                │
ArrayEncode_Int32_1B/n=10             40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ±  0%       72.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ±  0%       440.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ±  0%     4.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ±  0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ±  0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ±  0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ±  0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ±  0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ±  0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ±  0%       120.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ±  0%       920.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ±  0%     8.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           832.0 ±  0%       832.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           851.0 ±  0%       851.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         865.0 ±  0%       865.0 ± 0%       ~ (p=0.636 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           855.0 ±  0%       855.0 ± 0%       ~ (p=0.273 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           896.0 ±  0%       897.5 ± 0%       ~ (p=0.212 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000         994.0 ±  1%      1003.5 ± 1%       ~ (p=0.015 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            830.0 ±  0%       829.5 ± 0%       ~ (p=0.740 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            857.0 ±  0%       854.5 ± 0%       ~ (p=0.416 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               818.0 ±  0%       818.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000           9.457Ki ±  0%     9.449Ki ± 0%       ~ (p=0.119 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       73.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.345Ki ±  0%     4.345Ki ± 0%       ~ (p=0.864 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10           645.0 ±  0%       645.0 ± 0%       ~ (p=0.152 n=6)
MapTextUnmarshalerDecode/100        4.885Ki ±  0%     4.883Ki ± 0%       ~ (p=0.065 n=6)
MapTextUnmarshalerDecode/1000       96.82Ki ±  0%     96.82Ki ± 0%       ~ (p=0.636 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.25Ki ±  0%     15.29Ki ± 0%       ~ (p=0.675 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                2.501Ki ±  0%     2.500Ki ± 0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000               30.62Ki ±  2%     30.62Ki ± 2%       ~ (p=1.000 n=6)
SuperheroDecode                       50.00 ±  0%       50.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                       113.0 ±  0%       113.0 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.000 ±  0%       9.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode              2.013Ki ±  0%     2.016Ki ± 0%       ~ (p=0.095 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ± 0%       ~ (p=0.545 n=6)
SuperheroGenericEncode                82.00 ±  1%       82.00 ± 0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.736Ki ±  0%     2.734Ki ± 0%       ~ (p=0.119 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ± 0%       ~ (p=0.515 n=6)
MapDecode/n=200                     54.61Ki ±  0%     54.63Ki ± 0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10               7.760Ki ±  0%     7.763Ki ± 0%       ~ (p=0.361 n=6)
MapGenericDecode/n=50               34.15Ki ±  0%     34.12Ki ± 0%       ~ (p=0.165 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.6Ki ± 0%       ~ (p=0.297 n=6)
DecodeSlabSize/128                  3.171Ki ±  0%     3.171Ki ± 0%       ~ (p=0.727 n=6)
DecodeSlabSize/512                  2.672Ki ±  0%     2.673Ki ± 0%       ~ (p=0.197 n=6)
DecodeSlabSize/1024                 2.605Ki ±  0%     2.605Ki ± 0%       ~ (p=0.675 n=6)
DecodeSlabSize/4096                 2.604Ki ±  0%     2.604Ki ± 0%       ~ (p=0.985 n=6)
EncodeWriteBufSize/128                54.00 ±  2%       53.50 ± 3%       ~ (p=0.729 n=6)
EncodeWriteBufSize/512                43.00 ±  2%       43.00 ± 2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024               41.00 ±  2%       41.00 ± 2%       ~ (p=0.636 n=6)
EncodeWriteBufSize/4096               10.00 ± 10%       10.50 ± 5%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.121Ki ±  0%     4.121Ki ± 0%       ~ (p=0.729 n=6)
DecodeReadBufSize/512               3.955Ki ±  0%     3.955Ki ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024              4.360Ki ±  0%     4.360Ki ± 0%       ~ (p=0.706 n=6)
DecodeReadBufSize/4096              7.330Ki ±  0%     7.330Ki ± 0%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ± 0%       ~ (p=0.433 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ± 0%       ~ (p=0.455 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ± 0%       ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2        8.056Ki ±  0%     8.053Ki ± 0%       ~ (p=0.970 n=6)
UnionConverterEncoderBuild/32       8.129Ki ±  0%     8.124Ki ± 0%       ~ (p=0.387 n=6)
geomean                                           ²                 +0.05%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                  │   base.txt    │              head.txt               │
                                  │   allocs/op   │  allocs/op   vs base                │
ArrayEncode_Int32_1B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10            2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100           2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000        2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100         4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000        4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10          4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100         4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10             4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100            4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000           4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100               4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000              4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10              5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100             6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000            27.00 ± 0%      27.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                    0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                    1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10      12.00 ± 0%      12.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100     102.0 ± 0%      102.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   1.002k ± 0%     1.002k ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2         2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0       2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99      2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10          36.00 ± 0%      36.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100         306.0 ± 0%      306.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000       3.020k ± 0%     3.020k ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10            14.00 ± 0%      14.00 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ± 0%      104.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.000 ± 0%      4.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                      0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ± 0%      60.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                    28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ± 0%      56.00 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ± 0%      218.0 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ± 0%      830.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ± 0%      176.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ± 0%      778.0 ± 0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.00 ± 0%      25.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                   5.000 ± 0%      5.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                28.00 ± 0%      28.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                11.00 ± 0%      11.00 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024               8.000 ± 0%      8.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ± 0%      7.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                100.0 ± 0%      100.0 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   4.398k ± 0%     4.398k ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array          2.000 ± 0%      2.000 ± 0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array        52.00 ± 4%      52.00 ± 2%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ± 0%       ~ (p=0.455 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ± 0%       ~ (p=0.732 n=6)
UnionConverterEncoderBuild/2         202.0 ± 0%      201.5 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                -0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.506M ± 1%       1.511M ± 1%       ~ (p=0.093 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 0%       104.2k ± 1%       ~ (p=0.310 n=6)
ZstdEncodeDecodeHighEntropyLong       67.19k ± 2%       66.79k ± 2%       ~ (p=0.485 n=6)
geomean                               218.8k            219.1k       +0.12%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     97.60Ki ± 0%   97.60Ki ± 11%       ~ (p=0.455 n=6)
ZstdEncodeDecodeLowEntropyLong    28.63Ki ± 5%   29.01Ki ±  5%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong   34.73Ki ± 2%   34.73Ki ±  1%       ~ (p=0.970 n=6)
geomean                           45.95Ki        46.16Ki        +0.45%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.786 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.981 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.121 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=1.000 n=6)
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
EncodeSmall              1.026k ± 0%       1.026k ± 0%       ~ (p=0.545 n=6)
EncodeRecord             1.295k ± 1%       1.291k ± 2%       ~ (p=0.418 n=6)
AppendEncodeSmall         860.3 ± 0%        860.3 ± 3%       ~ (p=0.745 n=6)
AppendEncodeRecord       1.105k ± 0%       1.106k ± 2%       ~ (p=0.368 n=6)
geomean                  1.060k            1.059k       -0.08%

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
