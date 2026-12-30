## Benchmark report

**No change over 4%**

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
ArrayEncode_Int32_1B/n=10               1.654k ± 1%       1.661k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100              3.274k ± 0%       3.276k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=1000             21.87k ± 1%       21.85k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=10               1.734k ± 1%       1.740k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=100              3.923k ± 0%       3.928k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=1000             28.33k ± 0%       28.34k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10             2.057k ± 1%       2.053k ± 0%       ~ (p=0.613 n=6)
ArrayEncode_Int32_Wide/n=100            7.040k ± 0%       7.045k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=1000           59.47k ± 0%       59.34k ± 0%       ~ (p=0.026 n=6)
ArrayEncode_Int64_1B/n=10               1.688k ± 2%       1.671k ± 1%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=100              3.264k ± 1%       3.267k ± 0%       ~ (p=0.942 n=6)
ArrayEncode_Int64_1B/n=1000             21.88k ± 0%       21.87k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=10               1.733k ± 1%       1.729k ± 1%       ~ (p=0.619 n=6)
ArrayEncode_Int64_2B/n=100              3.922k ± 1%       3.919k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000             28.35k ± 0%       28.37k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=10             2.494k ± 1%       2.488k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.24k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.0k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10               3.047k ± 2%       3.073k ± 2%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=100              5.515k ± 0%       5.512k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000             35.17k ± 1%       35.17k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=10               3.158k ± 1%       3.167k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=100              8.545k ± 0%       8.548k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=1000             70.94k ± 0%       70.81k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=10             3.459k ± 1%       3.473k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=100            12.11k ± 0%       12.12k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=1000           111.4k ± 0%       111.4k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10               2.914k ± 1%       2.923k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100              5.527k ± 1%       5.527k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000             34.60k ± 0%       34.49k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10               3.329k ± 1%       3.326k ± 1%       ~ (p=0.102 n=6)
ArrayDecode_Int64_2B/n=100              8.708k ± 0%       8.720k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=1000             73.23k ± 0%       73.02k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10             4.287k ± 0%       4.279k ± 0%       ~ (p=0.084 n=6)
ArrayDecode_Int64_Wide/n=100            20.62k ± 0%       20.60k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int64_Wide/n=1000           196.2k ± 0%       195.8k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Float32/n=10                2.635k ± 1%       2.636k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100               4.471k ± 0%       4.465k ± 1%       ~ (p=0.623 n=6)
ArrayDecode_Float32/n=1000              26.21k ± 0%       26.26k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=10                2.726k ± 1%       2.729k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=100               4.800k ± 1%       4.813k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000              28.86k ± 1%       28.86k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                   2.891k ± 1%       2.895k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=100                  6.811k ± 0%       6.822k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                 48.52k ± 1%       48.70k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_String/n=10                 4.614k ± 1%       4.633k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100                20.12k ± 1%       20.19k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_String/n=1000               182.5k ± 1%       182.7k ± 0%       ~ (p=0.310 n=6)
EmbeddedValDecode                       1.352k ± 1%       1.343k ± 2%       ~ (p=0.589 n=6)
EmbeddedPtrDecode                       1.355k ± 1%       1.343k ± 2%       ~ (p=0.558 n=6)
EmbeddedValEncode                       1.279k ± 4%       1.257k ± 2%       ~ (p=0.394 n=6)
EmbeddedPtrEncode                       1.233k ± 2%       1.254k ± 2%       ~ (p=0.515 n=6)
EnumArrayTextMarshalerEncode/10         5.065k ± 1%       5.082k ± 1%       ~ (p=0.818 n=6)
EnumArrayTextMarshalerEncode/100        36.88k ± 0%       36.85k ± 0%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/1000       358.1k ± 0%       358.0k ± 0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0            1.198k ± 5%       1.162k ± 6%       ~ (p=0.699 n=6)
EnumEncode/symbols=3/index=2            1.232k ± 6%       1.222k ± 2%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0          1.133k ± 2%       1.138k ± 2%       ~ (p=0.937 n=6)
EnumEncode/symbols=100/index=99         5.373k ± 0%       5.378k ± 0%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10             19.53k ± 2%       19.57k ± 2%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100            166.4k ± 5%       171.5k ± 4%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/1000           2.091M ± 3%       2.100M ± 4%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/10               9.330k ± 1%       9.308k ± 2%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/100              69.01k ± 0%       69.07k ± 1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000             755.0k ± 1%       754.4k ± 0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/10                     11.94k ± 1%       11.99k ± 3%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                    94.67k ± 0%       94.54k ± 0%       ~ (p=0.093 n=6)
MapTimeKeyEncode/1000                   943.8k ± 0%       943.5k ± 0%       ~ (p=0.699 n=6)
SuperheroDecode                         3.904k ± 1%       3.909k ± 0%       ~ (p=0.290 n=6)
SuperheroEncode                         3.240k ± 1%       3.249k ± 1%       ~ (p=0.394 n=6)
PartialSuperheroDecode                  1.685k ± 2%       1.698k ± 1%       ~ (p=0.734 n=6)
SuperheroGenericDecode                  41.01k ± 2%       40.94k ± 2%       ~ (p=1.000 n=6)
SuperheroReadNext                       15.31k ± 3%       15.41k ± 3%       ~ (p=0.394 n=6)
SuperheroGenericEncode                  4.994k ± 2%       5.029k ± 2%       ~ (p=0.132 n=6)
SuperheroWriteFlush                     2.831k ± 1%       2.842k ± 1%       ~ (p=0.394 n=6)
MapDecode/n=10                          41.48k ± 1%       41.43k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=50                          181.6k ± 1%       181.5k ± 1%       ~ (p=1.000 n=6)
MapDecode/n=200                         809.3k ± 0%       810.5k ± 0%       ~ (p=0.180 n=6)
MapGenericDecode/n=10                   123.6k ± 2%       124.0k ± 2%       ~ (p=0.699 n=6)
MapGenericDecode/n=50                   567.0k ± 2%       570.6k ± 1%       ~ (p=0.093 n=6)
MapGenericDecode/n=200                  2.348M ± 1%       2.337M ± 2%       ~ (p=0.310 n=6)
DecodeSlabSize/128                      69.82k ± 1%       69.80k ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/512                      65.40k ± 1%       65.29k ± 0%       ~ (p=0.310 n=6)
DecodeSlabSize/1024                     64.81k ± 0%       64.75k ± 1%       ~ (p=0.699 n=6)
DecodeSlabSize/4096                     64.36k ± 0%       64.37k ± 1%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                  49.62k ± 0%       49.52k ± 1%       ~ (p=0.485 n=6)
EncodeWriteBufSize/512                  49.31k ± 0%       49.34k ± 0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/1024                 49.30k ± 0%       49.32k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/4096                 49.28k ± 0%       49.30k ± 0%       ~ (p=0.905 n=6)
DecodeReadBufSize/128                   77.11k ± 1%       77.14k ± 1%       ~ (p=0.937 n=6)
DecodeReadBufSize/512                   69.40k ± 0%       69.45k ± 1%       ~ (p=0.818 n=6)
DecodeReadBufSize/1024                  67.95k ± 1%       67.93k ± 1%       ~ (p=0.589 n=6)
DecodeReadBufSize/4096                  67.80k ± 0%       67.65k ± 0%       ~ (p=0.310 n=6)
NullableUnionPtrDecode                   990.7 ± 2%        991.8 ± 3%       ~ (p=0.223 n=6)
NullableUnionSliceDecode                1.131k ± 3%       1.107k ± 2%       ~ (p=0.299 n=6)
SkipUnionRecordDecode                   1.624k ± 1%       1.636k ± 1%       ~ (p=0.416 n=6)
SkipRecursiveUnionDecode                5.196k ± 1%       5.203k ± 0%       ~ (p=0.855 n=6)
RecursiveRecordDecode                   75.32k ± 1%       75.30k ± 0%       ~ (p=0.818 n=6)
RecursiveReadNext                       2.456M ± 5%       2.469M ± 3%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array             2.597M ± 0%       2.597M ± 1%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array           28.21M ± 0%       28.23M ± 0%       ~ (p=0.240 n=6)
LargeBlockDecode/generic_array          83.31M ± 0%       83.37M ± 0%       ~ (p=0.240 n=6)
LargeBlockDecode/map                    85.67M ± 0%       85.71M ± 0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/2            85.11k ± 2%       85.00k ± 1%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32           85.03k ± 2%       85.33k ± 2%       ~ (p=0.699 n=6)
geomean                                 22.39k            22.40k       +0.03%

                                  │    base.txt    │               head.txt                │
                                  │      B/op      │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10             40.00 ± 0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ± 0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ± 0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ± 0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ± 0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ± 0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ± 0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ± 0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ± 0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ± 0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ± 0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ± 0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ± 0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ± 0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ± 0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ± 0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ± 0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ± 0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           830.0 ± 0%       830.0 ±  1%       ~ (p=0.526 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           849.0 ± 0%       847.0 ±  2%       ~ (p=0.177 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         860.0 ± 0%       861.0 ±  3%       ~ (p=0.374 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           852.0 ± 0%       851.5 ±  3%       ~ (p=0.489 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           889.5 ± 0%       889.0 ±  5%       ~ (p=0.539 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000         978.5 ± 1%       978.0 ±  9%       ~ (p=0.450 n=6)
ArrayDecode_Float32/n=10              808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            828.0 ± 0%       827.0 ±  1%       ~ (p=0.262 n=6)
ArrayDecode_Float64/n=10              808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            850.5 ± 1%       851.0 ±  3%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                 808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ± 0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               817.0 ± 0%       817.0 ±  1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.789Ki ± 0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ± 0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000           9.399Ki ± 0%     9.406Ki ±  3%       ~ (p=0.861 n=6)
EmbeddedValDecode                     6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ± 0%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ± 0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.337Ki ± 0%     4.337Ki ±  1%       ~ (p=0.870 n=6)
EnumEncode/symbols=3/index=0          17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       18.00 ± 6%       18.50 ±  3%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10           645.5 ± 0%       644.0 ±  0%       ~ (p=0.139 n=6)
MapTextUnmarshalerDecode/100        4.882Ki ± 0%     4.885Ki ±  0%       ~ (p=0.266 n=6)
MapTextUnmarshalerDecode/1000       96.82Ki ± 0%     96.82Ki ±  0%       ~ (p=0.636 n=6)
MapTextMarshalerEncode/10             344.0 ± 0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ± 0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.22Ki ± 1%     15.22Ki ±  4%       ~ (p=0.870 n=6)
MapTimeKeyEncode/10                   441.0 ± 0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.498Ki ± 0%     2.497Ki ±  1%       ~ (p=0.335 n=6)
MapTimeKeyEncode/1000               29.91Ki ± 1%     29.91Ki ± 10%       ~ (p=1.000 n=6)
SuperheroDecode                       50.00 ± 2%       49.00 ±  2%       ~ (p=0.405 n=6)
SuperheroEncode                       113.0 ± 0%       113.0 ±  1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                9.000 ± 0%       9.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode              2.011Ki ± 0%     2.010Ki ±  0%       ~ (p=0.284 n=6)
SuperheroReadNext                   1.625Ki ± 0%     1.624Ki ±  0%       ~ (p=0.242 n=6)
SuperheroGenericEncode                81.00 ± 1%       81.00 ±  1%       ~ (p=0.545 n=6)
SuperheroWriteFlush                   0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.731Ki ± 0%     2.732Ki ±  0%       ~ (p=0.870 n=6)
MapDecode/n=50                      11.24Ki ± 0%     11.24Ki ±  0%       ~ (p=0.517 n=6)
MapDecode/n=200                     54.63Ki ± 0%     54.64Ki ±  0%       ~ (p=0.240 n=6)
MapGenericDecode/n=10               7.759Ki ± 0%     7.759Ki ±  0%       ~ (p=0.857 n=6)
MapGenericDecode/n=50               34.12Ki ± 0%     34.13Ki ±  0%       ~ (p=0.262 n=6)
MapGenericDecode/n=200              149.4Ki ± 0%     149.4Ki ±  0%       ~ (p=0.773 n=6)
DecodeSlabSize/128                  3.167Ki ± 0%     3.167Ki ±  1%       ~ (p=0.773 n=6)
DecodeSlabSize/512                  2.668Ki ± 0%     2.668Ki ±  1%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                 2.602Ki ± 0%     2.602Ki ±  1%       ~ (p=0.924 n=6)
DecodeSlabSize/4096                 2.603Ki ± 0%     2.601Ki ±  1%       ~ (p=0.727 n=6)
EncodeWriteBufSize/128                48.00 ± 8%       48.00 ± 50%       ~ (p=0.887 n=6)
EncodeWriteBufSize/512                38.00 ± 5%       39.50 ± 52%       ~ (p=0.275 n=6)
EncodeWriteBufSize/1024               37.00 ± 5%       37.50 ± 52%       ~ (p=0.567 n=6)
EncodeWriteBufSize/4096               9.500 ± 5%       9.500 ± 58%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.117Ki ± 0%     4.116Ki ±  1%       ~ (p=0.452 n=6)
DecodeReadBufSize/512               3.952Ki ± 0%     3.951Ki ±  0%       ~ (p=0.335 n=6)
DecodeReadBufSize/1024              4.356Ki ± 0%     4.356Ki ±  0%       ~ (p=0.669 n=6)
DecodeReadBufSize/4096              7.326Ki ± 0%     7.326Ki ±  0%       ~ (p=0.632 n=6)
NullableUnionPtrDecode                0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ± 0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode               1.562Ki ± 0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ± 0%     721.6Ki ±  0%       ~ (p=0.032 n=6)
LargeBlockDecode/long_array         784.1Ki ± 0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array       2.292Mi ± 0%     2.292Mi ±  0%       ~ (p=0.827 n=6)
LargeBlockDecode/generic_array      2.295Mi ± 0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                4.565Mi ± 0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2        8.057Ki ± 0%     8.071Ki ±  0%       ~ (p=0.619 n=6)
UnionConverterEncoderBuild/32       8.123Ki ± 0%     8.103Ki ±  0%       ~ (p=0.087 n=6)
geomean                                          ²                  +0.05%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                  │   base.txt    │               head.txt               │
                                  │   allocs/op   │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10            2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100           2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000        2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100         4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000        4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10          4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100         4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10             4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100            4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000           4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100               4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000              4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10              5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100             6.000 ± 0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000            27.00 ± 0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                    0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                    1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10      12.00 ± 0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100     102.0 ± 0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   1.002k ± 0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2         2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0       2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99      2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10          36.00 ± 0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100         306.0 ± 0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000       3.020k ± 0%     3.020k ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10            14.00 ± 0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ± 0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ± 0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.000 ± 0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                      0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ± 0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ± 0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                    28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ± 0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ± 0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ± 0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ± 0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ± 0%      176.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ± 0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ± 0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.00 ± 0%      25.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/512                   5.000 ± 0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ± 33%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ±   ?       ~ (p=1.000 n=6)
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                28.00 ± 0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                11.00 ± 0%      11.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024               8.000 ± 0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ± 0%      7.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ± 0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                100.0 ± 0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   4.398k ± 0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array          2.000 ± 0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array        52.50 ± 3%      53.00 ± 49%       ~ (p=0.827 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2         201.5 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                 +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.509M ± 1%       1.509M ± 0%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.4k ± 1%       103.6k ± 1%       ~ (p=0.394 n=6)
ZstdEncodeDecodeHighEntropyLong       67.06k ± 1%       67.26k ± 3%       ~ (p=0.818 n=6)
geomean                               218.7k            219.1k       +0.18%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     93.19Ki ± 5%   88.77Ki ± 49%       ~ (p=0.364 n=6)
ZstdEncodeDecodeLowEntropyLong    27.33Ki ± 2%   26.89Ki ± 16%       ~ (p=0.063 n=6)
ZstdEncodeDecodeHighEntropyLong   34.06Ki ± 1%   34.19Ki ±  6%       ~ (p=0.788 n=6)
geomean                           44.27Ki        43.38Ki        -2.01%

                                │  base.txt   │              head.txt               │
                                │  allocs/op  │  allocs/op   vs base                │
DeflateEncode                     3.500 ± 14%   3.000 ± 33%       ~ (p=0.364 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.759         2.621        -5.01%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       852.9k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.974 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.937 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.848 n=6)
Sum/LittleEndian       53.34k ± 0%       53.35k ± 0%       ~ (p=0.818 n=6)
geomean                70.44k            70.44k       +0.01%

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
