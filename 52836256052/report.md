## Benchmark report

**No change over 4%**

`9921cca` (base) vs `780f81a` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                  │    base.txt     │               head.txt                │
                                  │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10               1.662k ± 1%       1.659k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100              3.272k ± 0%       3.272k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=1000             21.87k ± 0%       21.87k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10               1.726k ± 1%       1.745k ± 1%       ~ (p=0.037 n=6)
ArrayEncode_Int32_2B/n=100              3.921k ± 0%       3.930k ± 0%       ~ (p=0.058 n=6)
ArrayEncode_Int32_2B/n=1000             28.36k ± 0%       28.34k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=10             2.048k ± 0%       2.054k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int32_Wide/n=100            7.043k ± 0%       7.037k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=1000           59.40k ± 0%       59.41k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=10               1.680k ± 3%       1.674k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=100              3.270k ± 0%       3.268k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000             21.89k ± 0%       21.85k ± 0%  -0.19% (p=0.002 n=6)
ArrayEncode_Int64_2B/n=10               1.726k ± 1%       1.731k ± 0%       ~ (p=0.457 n=6)
ArrayEncode_Int64_2B/n=100              3.924k ± 0%       3.920k ± 0%       ~ (p=0.457 n=6)
ArrayEncode_Int64_2B/n=1000             28.35k ± 0%       28.32k ± 0%       ~ (p=0.065 n=6)
ArrayEncode_Int64_Wide/n=10             2.485k ± 1%       2.487k ± 0%       ~ (p=0.563 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.25k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_Wide/n=1000           101.0k ± 0%       101.2k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10               3.048k ± 2%       3.040k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100              5.531k ± 0%       5.529k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=1000             35.14k ± 0%       35.14k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=10               3.165k ± 1%       3.168k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_2B/n=100              8.545k ± 0%       8.544k ± 1%       ~ (p=0.974 n=6)
ArrayDecode_Int32_2B/n=1000             70.95k ± 0%       70.86k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=10             3.464k ± 1%       3.461k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=100            12.10k ± 0%       12.14k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=1000           111.3k ± 0%       111.1k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10               2.921k ± 1%       2.916k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=100              5.520k ± 1%       5.521k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=1000             34.64k ± 1%       34.57k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10               3.334k ± 0%       3.330k ± 1%       ~ (p=0.974 n=6)
ArrayDecode_Int64_2B/n=100              8.711k ± 0%       8.705k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000             73.33k ± 1%       73.27k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10             4.289k ± 1%       4.293k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100            20.63k ± 0%       20.60k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_Wide/n=1000           195.9k ± 0%       195.9k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                2.642k ± 1%       2.640k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100               4.471k ± 0%       4.459k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=1000              26.29k ± 1%       26.30k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                2.748k ± 2%       2.731k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=100               4.822k ± 0%       4.818k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=1000              28.97k ± 1%       28.93k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                   2.919k ± 2%       2.897k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Bool/n=100                  6.806k ± 1%       6.819k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=1000                 48.78k ± 1%       48.71k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                 4.610k ± 1%       4.639k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_String/n=100                20.14k ± 1%       20.19k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_String/n=1000               182.6k ± 0%       182.5k ± 1%       ~ (p=0.589 n=6)
EmbeddedValDecode                       1.341k ± 2%       1.362k ± 2%       ~ (p=0.485 n=6)
EmbeddedPtrDecode                       1.348k ± 3%       1.347k ± 2%       ~ (p=0.937 n=6)
EmbeddedValEncode                       1.242k ± 3%       1.264k ± 2%       ~ (p=0.132 n=6)
EmbeddedPtrEncode                       1.232k ± 2%       1.233k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/10         5.003k ± 1%       5.010k ± 1%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/100        36.81k ± 0%       36.84k ± 0%       ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/1000       357.9k ± 0%       357.8k ± 0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0            1.190k ± 6%       1.180k ± 4%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=2            1.220k ± 4%       1.222k ± 4%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0          1.142k ± 3%       1.132k ± 2%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99         5.381k ± 0%       5.382k ± 0%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10             19.52k ± 3%       19.60k ± 1%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100            167.7k ± 3%       174.0k ± 1%  +3.74% (p=0.004 n=6)
MapTextUnmarshalerDecode/1000           2.091M ± 2%       2.110M ± 3%       ~ (p=0.132 n=6)
MapTextMarshalerEncode/10               9.284k ± 1%       9.347k ± 1%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/100              68.99k ± 0%       68.86k ± 0%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/1000             755.7k ± 0%       754.3k ± 1%       ~ (p=0.310 n=6)
MapTimeKeyEncode/10                     11.98k ± 2%       12.01k ± 1%       ~ (p=0.394 n=6)
MapTimeKeyEncode/100                    94.66k ± 0%       94.57k ± 0%       ~ (p=0.394 n=6)
MapTimeKeyEncode/1000                   944.2k ± 0%       943.4k ± 0%       ~ (p=0.310 n=6)
SuperheroDecode                         3.920k ± 0%       3.918k ± 0%       ~ (p=0.699 n=6)
SuperheroEncode                         3.250k ± 1%       3.232k ± 2%       ~ (p=0.619 n=6)
PartialSuperheroDecode                  1.708k ± 1%       1.685k ± 1%       ~ (p=0.093 n=6)
SuperheroGenericDecode                  41.22k ± 2%       40.66k ± 5%       ~ (p=0.310 n=6)
SuperheroReadNext                       15.24k ± 5%       15.38k ± 2%       ~ (p=0.699 n=6)
SuperheroGenericEncode                  5.052k ± 4%       5.047k ± 2%       ~ (p=1.000 n=6)
SuperheroWriteFlush                     2.847k ± 1%       2.837k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=10                          41.53k ± 0%       41.45k ± 0%       ~ (p=0.180 n=6)
MapDecode/n=50                          181.5k ± 1%       182.7k ± 1%       ~ (p=0.041 n=6)
MapDecode/n=200                         812.0k ± 0%       809.3k ± 0%       ~ (p=0.041 n=6)
MapGenericDecode/n=10                   124.2k ± 2%       123.2k ± 1%       ~ (p=0.026 n=6)
MapGenericDecode/n=50                   572.3k ± 1%       568.1k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=200                  2.346M ± 0%       2.350M ± 1%       ~ (p=0.699 n=6)
DecodeSlabSize/128                      69.74k ± 1%       69.51k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/512                      65.32k ± 0%       65.37k ± 0%       ~ (p=0.485 n=6)
DecodeSlabSize/1024                     64.78k ± 0%       64.76k ± 0%       ~ (p=0.937 n=6)
DecodeSlabSize/4096                     64.55k ± 0%       64.49k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/128                  49.63k ± 0%       49.61k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/512                  49.34k ± 0%       49.33k ± 0%       ~ (p=0.485 n=6)
EncodeWriteBufSize/1024                 49.34k ± 0%       49.33k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                 49.32k ± 0%       49.31k ± 0%       ~ (p=0.699 n=6)
DecodeReadBufSize/128                   77.16k ± 0%       77.09k ± 1%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                   69.37k ± 0%       69.43k ± 0%       ~ (p=0.623 n=6)
DecodeReadBufSize/1024                  67.90k ± 0%       67.95k ± 0%       ~ (p=0.394 n=6)
DecodeReadBufSize/4096                  67.80k ± 0%       67.84k ± 1%       ~ (p=0.937 n=6)
NullableUnionPtrDecode                   979.4 ± 1%        967.8 ± 2%       ~ (p=0.251 n=6)
NullableUnionSliceDecode                1.128k ± 2%       1.119k ± 2%       ~ (p=0.621 n=6)
SkipUnionRecordDecode                   1.627k ± 2%       1.625k ± 2%       ~ (p=0.699 n=6)
SkipRecursiveUnionDecode                5.208k ± 0%       5.210k ± 0%       ~ (p=0.589 n=6)
RecursiveRecordDecode                   75.33k ± 1%       75.43k ± 1%       ~ (p=0.937 n=6)
RecursiveReadNext                       2.491M ± 5%       2.460M ± 5%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array             2.597M ± 0%       2.594M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.394 n=6)
LargeBlockDecode/generic_array          83.45M ± 0%       83.44M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/map                    85.72M ± 0%       85.71M ± 0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2            85.21k ± 1%       85.03k ± 2%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32           84.44k ± 1%       83.73k ± 4%       ~ (p=0.589 n=6)
geomean                                 22.40k            22.39k       -0.02%

                                  │    base.txt     │               head.txt                │
                                  │      B/op       │     B/op       vs base                │
ArrayEncode_Int32_1B/n=10             40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100            136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000         1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10             48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100            232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000         2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10           72.00 ±  0%       72.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100          440.0 ±  0%       440.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000       4.023Ki ±  0%     4.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10             40.00 ±  0%       40.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100            136.0 ±  0%       136.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000         1.148Ki ±  0%     1.148Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10             48.00 ±  0%       48.00 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100            232.0 ±  0%       232.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000         2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10           120.0 ±  0%       120.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100          920.0 ±  0%       920.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000       8.023Ki ±  0%     8.023Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           830.0 ±  0%       830.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           847.5 ±  0%       847.0 ±  0%       ~ (p=0.656 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         860.0 ±  0%       859.5 ±  0%       ~ (p=0.892 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           853.0 ±  1%       851.0 ±  1%       ~ (p=0.188 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           889.0 ±  0%       890.5 ±  0%       ~ (p=0.387 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000         979.0 ±  3%       977.0 ±  0%       ~ (p=0.366 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            827.5 ±  0%       828.0 ±  0%       ~ (p=0.232 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            852.0 ±  0%       851.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               817.0 ±  0%       817.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000           9.401Ki ±  0%     9.396Ki ±  0%       ~ (p=0.478 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.336Ki ±  0%     4.335Ki ±  0%       ~ (p=0.853 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       18.00 ±  6%       18.50 ±  3%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10           644.0 ±  0%       644.5 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100        4.887Ki ±  0%     4.884Ki ±  0%       ~ (p=0.190 n=6)
MapTextUnmarshalerDecode/1000       96.82Ki ±  0%     96.83Ki ±  0%       ~ (p=0.364 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.19Ki ±  0%     15.22Ki ±  1%       ~ (p=0.494 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                2.498Ki ±  0%     2.498Ki ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/1000               29.76Ki ±  1%     29.91Ki ±  1%       ~ (p=1.000 n=6)
SuperheroDecode                       50.00 ±  2%       50.00 ±  2%       ~ (p=1.000 n=6)
SuperheroEncode                       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.000 ±  0%       9.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode              2.011Ki ±  0%     2.013Ki ±  0%       ~ (p=0.171 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                81.00 ±  1%       82.00 ±  1%       ~ (p=0.567 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.733Ki ±  0%     2.732Ki ±  0%       ~ (p=0.491 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.372 n=6)
MapDecode/n=200                     54.63Ki ±  0%     54.63Ki ±  0%       ~ (p=0.688 n=6)
MapGenericDecode/n=10               7.757Ki ±  0%     7.758Ki ±  0%       ~ (p=0.976 n=6)
MapGenericDecode/n=50               34.14Ki ±  0%     34.16Ki ±  0%       ~ (p=0.517 n=6)
MapGenericDecode/n=200              149.4Ki ±  0%     149.4Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                  3.169Ki ±  0%     3.169Ki ±  0%       ~ (p=0.758 n=6)
DecodeSlabSize/512                  2.670Ki ±  0%     2.669Ki ±  0%       ~ (p=0.335 n=6)
DecodeSlabSize/1024                 2.601Ki ±  0%     2.602Ki ±  0%       ~ (p=0.437 n=6)
DecodeSlabSize/4096                 2.601Ki ±  0%     2.604Ki ±  0%       ~ (p=0.216 n=6)
EncodeWriteBufSize/128                49.00 ±  8%       47.50 ±  7%       ~ (p=0.260 n=6)
EncodeWriteBufSize/512                39.00 ±  3%       38.00 ±  3%       ~ (p=0.197 n=6)
EncodeWriteBufSize/1024               37.00 ±  5%       37.00 ±  5%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096               9.000 ± 11%       9.000 ± 11%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.116Ki ±  0%     4.116Ki ±  0%       ~ (p=0.636 n=6)
DecodeReadBufSize/512               3.952Ki ±  0%     3.953Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024              4.357Ki ±  0%     4.358Ki ±  0%       ~ (p=0.407 n=6)
DecodeReadBufSize/4096              7.327Ki ±  0%     7.327Ki ±  0%       ~ (p=0.764 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.511 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.426 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.182 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2        8.053Ki ±  0%     8.057Ki ±  1%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/32       8.106Ki ±  0%     8.101Ki ±  0%       ~ (p=0.513 n=6)
geomean                                           ²                  -0.01%               ²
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
LargeBlockDecode/record_array        52.50 ± 3%      53.00 ± 6%       ~ (p=0.426 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ± 0%       ~ (p=0.182 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/2         201.5 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                +0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 1%       1.508M ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong        103.2k ± 1%       103.6k ± 2%       ~ (p=0.132 n=6)
ZstdEncodeDecodeHighEntropyLong       67.26k ± 1%       66.96k ± 2%       ~ (p=0.065 n=6)
geomean                               218.7k            218.7k       +0.01%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     88.77Ki ± 22%   97.60Ki ± 72%       ~ (p=0.043 n=6)
ZstdEncodeDecodeLowEntropyLong    26.62Ki ±  3%   26.87Ki ±  9%       ~ (p=0.517 n=6)
ZstdEncodeDecodeHighEntropyLong   33.74Ki ±  2%   33.83Ki ±  2%       ~ (p=0.589 n=6)
geomean                           43.04Ki         44.60Ki        +3.63%

                                │  base.txt   │               head.txt               │
                                │  allocs/op  │  allocs/op   vs base                 │
DeflateEncode                     3.000 ± 33%   4.000 ± 25%        ~ (p=0.045 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ±  0%        ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ±  0%        ~ (p=1.000 n=6) ¹
geomean                           2.621         2.884        +10.06%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       852.9k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.699 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.310 n=6)
Sum/LittleEndian       53.35k ± 0%       53.33k ± 0%       ~ (p=0.394 n=6)
geomean                70.44k            70.44k       -0.01%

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
