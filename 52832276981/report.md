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
ArrayEncode_Int32_1B/n=10               1.667k ± 1%       1.658k ± 2%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100              3.272k ± 0%       3.269k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=1000             21.86k ± 0%       21.85k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=10               1.733k ± 1%       1.741k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100              3.922k ± 0%       3.925k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000             28.32k ± 0%       28.33k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=10             2.058k ± 1%       2.062k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=100            7.039k ± 0%       7.041k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=1000           59.37k ± 0%       59.36k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=10               1.674k ± 1%       1.684k ± 2%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=100              3.268k ± 0%       3.263k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=1000             21.87k ± 0%       21.88k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=10               1.728k ± 1%       1.732k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=100              3.924k ± 0%       3.922k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=1000             28.34k ± 0%       28.31k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=10             2.492k ± 0%       2.495k ± 0%       ~ (p=0.515 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.25k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=1000           101.0k ± 0%       101.0k ± 0%       ~ (p=0.855 n=6)
ArrayDecode_Int32_1B/n=10               3.044k ± 3%       3.034k ± 3%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=100              5.516k ± 1%       5.513k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000             35.13k ± 0%       35.15k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10               3.167k ± 1%       3.163k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=100              8.558k ± 1%       8.530k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Int32_2B/n=1000             70.89k ± 0%       70.88k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10             3.458k ± 0%       3.452k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100            12.13k ± 1%       12.12k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=1000           111.3k ± 0%       111.1k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=10               2.912k ± 1%       2.921k ± 1%       ~ (p=0.331 n=6)
ArrayDecode_Int64_1B/n=100              5.535k ± 1%       5.519k ± 1%       ~ (p=0.563 n=6)
ArrayDecode_Int64_1B/n=1000             34.64k ± 0%       34.58k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int64_2B/n=10               3.322k ± 1%       3.320k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=100              8.741k ± 0%       8.716k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int64_2B/n=1000             73.29k ± 0%       73.29k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10             4.292k ± 1%       4.302k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=100            20.60k ± 0%       20.61k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=1000           196.0k ± 0%       195.6k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Float32/n=10                2.635k ± 1%       2.630k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100               4.475k ± 0%       4.464k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Float32/n=1000              26.27k ± 0%       26.36k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=10                2.708k ± 1%       2.717k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=100               4.803k ± 0%       4.811k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=1000              28.83k ± 1%       28.99k ± 0%       ~ (p=0.015 n=6)
ArrayDecode_Bool/n=10                   2.893k ± 1%       2.906k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=100                  6.824k ± 0%       6.819k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=1000                 48.69k ± 1%       48.84k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_String/n=10                 4.637k ± 2%       4.646k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100                20.17k ± 1%       20.12k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_String/n=1000               182.5k ± 1%       182.9k ± 0%       ~ (p=0.180 n=6)
EmbeddedValDecode                       1.350k ± 1%       1.354k ± 1%       ~ (p=0.310 n=6)
EmbeddedPtrDecode                       1.356k ± 3%       1.358k ± 3%       ~ (p=1.000 n=6)
EmbeddedValEncode                       1.260k ± 2%       1.267k ± 4%       ~ (p=0.818 n=6)
EmbeddedPtrEncode                       1.233k ± 2%       1.231k ± 4%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/10         5.039k ± 1%       5.057k ± 1%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100        36.85k ± 0%       36.89k ± 0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000       357.8k ± 0%       357.7k ± 0%       ~ (p=0.623 n=6)
EnumEncode/symbols=3/index=0            1.188k ± 7%       1.137k ± 6%       ~ (p=0.180 n=6)
EnumEncode/symbols=3/index=2            1.224k ± 5%       1.210k ± 7%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=0          1.139k ± 1%       1.137k ± 9%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99         5.376k ± 0%       5.374k ± 2%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/10             19.67k ± 2%       19.62k ± 3%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100            174.4k ± 1%       169.4k ± 3%  -2.85% (p=0.009 n=6)
MapTextUnmarshalerDecode/1000           2.155M ± 3%       2.086M ± 1%       ~ (p=0.026 n=6)
MapTextMarshalerEncode/10               9.237k ± 1%       9.317k ± 1%  +0.87% (p=0.009 n=6)
MapTextMarshalerEncode/100              69.02k ± 0%       68.99k ± 0%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/1000             754.3k ± 0%       754.3k ± 0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                     11.93k ± 2%       11.93k ± 1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                    94.47k ± 0%       94.68k ± 0%       ~ (p=0.026 n=6)
MapTimeKeyEncode/1000                   944.0k ± 0%       944.1k ± 0%       ~ (p=0.937 n=6)
SuperheroDecode                         3.923k ± 1%       3.924k ± 1%       ~ (p=0.937 n=6)
SuperheroEncode                         3.246k ± 1%       3.239k ± 0%       ~ (p=0.589 n=6)
PartialSuperheroDecode                  1.684k ± 2%       1.696k ± 1%       ~ (p=0.818 n=6)
SuperheroGenericDecode                  40.99k ± 1%       41.10k ± 2%       ~ (p=0.937 n=6)
SuperheroReadNext                       15.38k ± 1%       15.41k ± 2%       ~ (p=0.485 n=6)
SuperheroGenericEncode                  5.054k ± 1%       5.049k ± 1%       ~ (p=0.589 n=6)
SuperheroWriteFlush                     2.842k ± 1%       2.836k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=10                          41.50k ± 1%       41.38k ± 0%       ~ (p=0.310 n=6)
MapDecode/n=50                          182.4k ± 0%       181.9k ± 1%       ~ (p=0.394 n=6)
MapDecode/n=200                         809.4k ± 1%       810.4k ± 0%       ~ (p=0.818 n=6)
MapGenericDecode/n=10                   122.8k ± 0%       123.8k ± 2%  +0.84% (p=0.009 n=6)
MapGenericDecode/n=50                   567.2k ± 1%       568.0k ± 1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                  2.337M ± 1%       2.343M ± 1%       ~ (p=0.240 n=6)
DecodeSlabSize/128                      69.48k ± 0%       69.62k ± 0%  +0.20% (p=0.002 n=6)
DecodeSlabSize/512                      65.34k ± 0%       65.37k ± 0%       ~ (p=0.699 n=6)
DecodeSlabSize/1024                     64.86k ± 0%       64.74k ± 0%       ~ (p=0.310 n=6)
DecodeSlabSize/4096                     64.42k ± 0%       64.51k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                  49.59k ± 0%       49.59k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/512                  49.31k ± 0%       49.31k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/1024                 49.30k ± 0%       49.30k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                 49.30k ± 0%       49.29k ± 0%       ~ (p=0.818 n=6)
DecodeReadBufSize/128                   77.13k ± 0%       77.02k ± 1%       ~ (p=0.485 n=6)
DecodeReadBufSize/512                   69.40k ± 0%       69.29k ± 1%       ~ (p=0.485 n=6)
DecodeReadBufSize/1024                  67.94k ± 0%       67.91k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/4096                  67.70k ± 1%       67.68k ± 1%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                   979.5 ± 1%        979.0 ± 1%       ~ (p=0.894 n=6)
NullableUnionSliceDecode                1.130k ± 2%       1.108k ± 2%       ~ (p=0.310 n=6)
SkipUnionRecordDecode                   1.637k ± 2%       1.623k ± 1%       ~ (p=0.212 n=6)
SkipRecursiveUnionDecode                5.210k ± 0%       5.210k ± 0%       ~ (p=0.937 n=6)
RecursiveRecordDecode                   75.66k ± 1%       75.51k ± 1%       ~ (p=0.394 n=6)
RecursiveReadNext                       2.491M ± 3%       2.491M ± 4%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array             2.595M ± 0%       2.603M ± 1%       ~ (p=0.093 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.589 n=6)
LargeBlockDecode/generic_array          83.40M ± 0%       83.43M ± 0%       ~ (p=0.589 n=6)
LargeBlockDecode/map                    85.74M ± 0%       85.68M ± 0%       ~ (p=0.065 n=6)
UnionConverterEncoderBuild/2            85.23k ± 1%       85.76k ± 2%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/32           83.78k ± 2%       83.94k ± 1%       ~ (p=1.000 n=6)
geomean                                 22.40k            22.38k       -0.09%

                                  │    base.txt    │               head.txt               │
                                  │      B/op      │     B/op      vs base                │
ArrayEncode_Int32_1B/n=10             40.00 ± 0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ± 0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ± 0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ± 0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ± 0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ± 0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ± 0%       72.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ± 0%       440.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ± 0%     4.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ± 0%       40.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ± 0%       136.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ± 0%     1.148Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ± 0%       48.00 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ± 0%       232.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ± 0%     2.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ± 0%       120.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ± 0%       920.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ± 0%     8.023Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           828.5 ± 0%       829.0 ± 0%       ~ (p=0.892 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           845.0 ± 0%       845.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         858.0 ± 0%       857.5 ± 0%       ~ (p=0.288 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           849.0 ± 0%       848.5 ± 0%       ~ (p=0.426 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           887.5 ± 0%       887.0 ± 0%       ~ (p=0.725 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000         972.0 ± 1%       972.0 ± 1%       ~ (p=0.944 n=6)
ArrayDecode_Float32/n=10              808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            827.0 ± 0%       827.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10              808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            848.0 ± 0%       850.0 ± 0%       ~ (p=0.030 n=6)
ArrayDecode_Bool/n=10                 808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ± 0%       808.0 ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               816.0 ± 0%       816.0 ± 0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.789Ki ± 0%     1.789Ki ± 0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.798Ki ± 0%     1.799Ki ± 0%       ~ (p=0.080 n=6)
ArrayDecode_String/n=1000           9.368Ki ± 0%     9.375Ki ± 0%       ~ (p=0.147 n=6)
EmbeddedValDecode                     6.000 ± 0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ± 0%       6.000 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ± 0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ± 0%       16.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ± 0%       73.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100      456.0 ± 0%       456.0 ± 0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.330Ki ± 0%     4.333Ki ± 0%       ~ (p=0.595 n=6)
EnumEncode/symbols=3/index=0          17.00 ± 0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ± 0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ± 0%       17.00 ± 0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       18.00 ± 0%       18.00 ± 6%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10           644.0 ± 0%       644.5 ± 0%       ~ (p=0.697 n=6)
MapTextUnmarshalerDecode/100        4.883Ki ± 0%     4.879Ki ± 0%       ~ (p=0.727 n=6)
MapTextUnmarshalerDecode/1000       96.84Ki ± 0%     96.83Ki ± 0%       ~ (p=0.420 n=6)
MapTextMarshalerEncode/10             344.0 ± 0%       344.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ± 0%     1.430Ki ± 0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.19Ki ± 0%     15.16Ki ± 1%       ~ (p=0.489 n=6)
MapTimeKeyEncode/10                   441.0 ± 0%       441.0 ± 0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                2.495Ki ± 0%     2.495Ki ± 0%       ~ (p=0.719 n=6)
MapTimeKeyEncode/1000               29.61Ki ± 1%     29.61Ki ± 1%       ~ (p=0.706 n=6)
SuperheroDecode                       49.00 ± 2%       49.00 ± 2%       ~ (p=1.000 n=6)
SuperheroEncode                       113.0 ± 0%       113.0 ± 0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.000 ± 0%       9.000 ± 0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode              2.010Ki ± 0%     2.009Ki ± 0%       ~ (p=0.130 n=6)
SuperheroReadNext                   1.625Ki ± 0%     1.625Ki ± 0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                81.00 ± 0%       81.00 ± 1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                   0.000 ± 0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.732Ki ± 0%     2.731Ki ± 0%       ~ (p=0.896 n=6)
MapDecode/n=50                      11.24Ki ± 0%     11.24Ki ± 0%       ~ (p=0.565 n=6)
MapDecode/n=200                     54.63Ki ± 0%     54.64Ki ± 0%       ~ (p=0.439 n=6)
MapGenericDecode/n=10               7.755Ki ± 0%     7.760Ki ± 0%       ~ (p=0.019 n=6)
MapGenericDecode/n=50               34.15Ki ± 0%     34.11Ki ± 0%       ~ (p=0.149 n=6)
MapGenericDecode/n=200              149.4Ki ± 0%     149.6Ki ± 0%       ~ (p=0.372 n=6)
DecodeSlabSize/128                  3.165Ki ± 0%     3.165Ki ± 0%       ~ (p=0.766 n=6)
DecodeSlabSize/512                  2.666Ki ± 0%     2.666Ki ± 0%       ~ (p=0.351 n=6)
DecodeSlabSize/1024                 2.601Ki ± 0%     2.601Ki ± 0%       ~ (p=0.825 n=6)
DecodeSlabSize/4096                 2.597Ki ± 0%     2.596Ki ± 0%       ~ (p=0.846 n=6)
EncodeWriteBufSize/128                45.00 ± 2%       46.00 ± 9%       ~ (p=0.167 n=6)
EncodeWriteBufSize/512                36.00 ± 8%       36.00 ± 3%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024               35.00 ± 6%       35.00 ± 3%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096               9.000 ± 0%       9.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128               4.114Ki ± 0%     4.114Ki ± 0%       ~ (p=0.851 n=6)
DecodeReadBufSize/512               3.950Ki ± 0%     3.950Ki ± 0%       ~ (p=0.461 n=6)
DecodeReadBufSize/1024              4.355Ki ± 0%     4.354Ki ± 0%       ~ (p=0.545 n=6)
DecodeReadBufSize/4096              7.325Ki ± 0%     7.324Ki ± 0%       ~ (p=0.784 n=6)
NullableUnionPtrDecode                0.000 ± 0%       0.000 ± 0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ± 0%       5.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ± 0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ± 0%       2.000 ± 0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode               1.562Ki ± 0%     1.562Ki ± 0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ± 0%     721.6Ki ± 0%       ~ (p=0.188 n=6)
LargeBlockDecode/long_array         784.1Ki ± 0%     784.1Ki ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array       2.292Mi ± 0%     2.292Mi ± 0%       ~ (p=0.498 n=6)
LargeBlockDecode/generic_array      2.295Mi ± 0%     2.295Mi ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                4.565Mi ± 0%     4.565Mi ± 0%       ~ (p=0.108 n=6)
UnionConverterEncoderBuild/2        8.043Ki ± 1%     8.071Ki ± 1%       ~ (p=0.619 n=6)
UnionConverterEncoderBuild/32       8.093Ki ± 0%     8.126Ki ± 0%       ~ (p=0.015 n=6)
geomean                                          ²                 +0.03%               ²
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
LargeBlockDecode/record_array        53.00 ± 4%      52.00 ± 4%       ~ (p=0.498 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ± 0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ± 0%       ~ (p=0.108 n=6)
UnionConverterEncoderBuild/2         201.0 ± 0%      202.0 ± 0%       ~ (p=0.567 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
geomean                                         ²                -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 1%       1.505M ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 1%       103.4k ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeHighEntropyLong       66.84k ± 2%       66.66k ± 1%       ~ (p=0.310 n=6)
geomean                               218.5k            218.1k       -0.15%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     82.15Ki ± 8%   88.77Ki ± 15%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    27.00Ki ± 4%   26.72Ki ±  1%       ~ (p=0.329 n=6)
ZstdEncodeDecodeHighEntropyLong   33.74Ki ± 1%   33.95Ki ±  1%       ~ (p=0.310 n=6)
geomean                           42.14Ki        43.18Ki        +2.48%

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
Crc64/64KB             852.9k ± 0%       852.9k ± 0%       ~ (p=0.937 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.264 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.513 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.725 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.461 n=6)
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
EncodeSmall              1.028k ± 0%       1.026k ± 0%       ~ (p=0.143 n=6)
EncodeRecord             1.291k ± 1%       1.298k ± 2%       ~ (p=0.699 n=6)
AppendEncodeSmall         860.3 ± 3%        860.3 ± 3%       ~ (p=0.909 n=6)
AppendEncodeRecord       1.105k ± 2%       1.105k ± 3%       ~ (p=0.420 n=6)
geomean                  1.060k            1.061k       +0.12%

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
