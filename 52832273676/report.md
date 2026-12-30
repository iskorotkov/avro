## Benchmark report

**No change over 3%**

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
ArrayEncode_Int32_1B/n=10               1.665k ± 1%       1.655k ± 2%       ~ (p=0.132 n=6)
ArrayEncode_Int32_1B/n=100              3.276k ± 0%       3.274k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_1B/n=1000             21.87k ± 0%       21.88k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=10               1.729k ± 2%       1.729k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100              3.926k ± 0%       3.927k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=1000             28.36k ± 0%       28.36k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=10             2.049k ± 1%       2.046k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=100            7.042k ± 0%       7.039k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=1000           59.40k ± 0%       59.43k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=10               1.683k ± 5%       1.690k ± 2%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=100              3.268k ± 1%       3.269k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=1000             21.89k ± 0%       21.87k ± 0%       ~ (p=0.041 n=6)
ArrayEncode_Int64_2B/n=10               1.729k ± 1%       1.729k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=100              3.918k ± 0%       3.924k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_2B/n=1000             28.34k ± 0%       28.36k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=10             2.487k ± 1%       2.492k ± 0%       ~ (p=0.331 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.23k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.0k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_1B/n=10               3.046k ± 2%       3.071k ± 2%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=100              5.517k ± 1%       5.544k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=1000             35.22k ± 0%       35.16k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10               3.174k ± 1%       3.166k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Int32_2B/n=100              8.546k ± 0%       8.543k ± 0%       ~ (p=0.667 n=6)
ArrayDecode_Int32_2B/n=1000             70.97k ± 0%       70.97k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_Wide/n=10             3.459k ± 1%       3.454k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=100            12.12k ± 0%       12.11k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_Wide/n=1000           111.4k ± 0%       111.2k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=10               2.916k ± 1%       2.922k ± 1%       ~ (p=0.331 n=6)
ArrayDecode_Int64_1B/n=100              5.522k ± 1%       5.532k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000             34.57k ± 1%       34.51k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=10               3.339k ± 1%       3.322k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_Int64_2B/n=100              8.710k ± 0%       8.712k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_2B/n=1000             73.08k ± 1%       72.98k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10             4.283k ± 1%       4.289k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100            20.64k ± 0%       20.63k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000           196.3k ± 0%       196.0k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                2.642k ± 1%       2.642k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=100               4.471k ± 1%       4.480k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float32/n=1000              26.39k ± 1%       26.22k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=10                2.729k ± 1%       2.741k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=100               4.803k ± 0%       4.798k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Float64/n=1000              29.05k ± 1%       28.82k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Bool/n=10                   2.903k ± 0%       2.913k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Bool/n=100                  6.832k ± 0%       6.797k ± 0%  -0.50% (p=0.009 n=6)
ArrayDecode_Bool/n=1000                 48.89k ± 1%       48.76k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=10                 4.613k ± 2%       4.664k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=100                20.14k ± 1%       20.10k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=1000               182.9k ± 1%       182.6k ± 0%       ~ (p=0.485 n=6)
EmbeddedValDecode                       1.358k ± 2%       1.365k ± 2%       ~ (p=0.937 n=6)
EmbeddedPtrDecode                       1.361k ± 1%       1.348k ± 2%       ~ (p=0.589 n=6)
EmbeddedValEncode                       1.256k ± 2%       1.263k ± 3%       ~ (p=0.589 n=6)
EmbeddedPtrEncode                       1.232k ± 2%       1.235k ± 2%       ~ (p=0.900 n=6)
EnumArrayTextMarshalerEncode/10         5.064k ± 1%       5.033k ± 1%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/100        36.88k ± 0%       36.92k ± 0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000       358.2k ± 1%       358.2k ± 0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0            1.165k ± 5%       1.222k ± 2%       ~ (p=0.026 n=6)
EnumEncode/symbols=3/index=2            1.213k ± 4%       1.245k ± 5%       ~ (p=0.028 n=6)
EnumEncode/symbols=100/index=0          1.128k ± 3%       1.140k ± 8%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=99         5.379k ± 0%       5.391k ± 0%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/10             19.52k ± 3%       19.65k ± 1%       ~ (p=0.240 n=6)
MapTextUnmarshalerDecode/100            171.4k ± 4%       173.4k ± 5%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/1000           2.089M ± 5%       2.151M ± 3%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/10               9.338k ± 2%       9.341k ± 1%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100              69.13k ± 0%       69.09k ± 0%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000             755.7k ± 0%       755.1k ± 0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                     12.01k ± 2%       11.98k ± 1%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                    94.66k ± 0%       94.59k ± 0%       ~ (p=0.589 n=6)
MapTimeKeyEncode/1000                   944.9k ± 1%       945.0k ± 0%       ~ (p=0.818 n=6)
SuperheroDecode                         3.926k ± 1%       3.929k ± 1%       ~ (p=0.485 n=6)
SuperheroEncode                         3.259k ± 0%       3.248k ± 1%       ~ (p=0.240 n=6)
PartialSuperheroDecode                  1.712k ± 2%       1.685k ± 1%       ~ (p=0.084 n=6)
SuperheroGenericDecode                  41.27k ± 2%       41.20k ± 1%       ~ (p=1.000 n=6)
SuperheroReadNext                       15.25k ± 4%       15.46k ± 2%       ~ (p=0.310 n=6)
SuperheroGenericEncode                  5.062k ± 1%       5.095k ± 2%       ~ (p=0.310 n=6)
SuperheroWriteFlush                     2.849k ± 0%       2.842k ± 1%       ~ (p=0.310 n=6)
MapDecode/n=10                          41.76k ± 1%       41.66k ± 0%       ~ (p=0.394 n=6)
MapDecode/n=50                          182.1k ± 1%       182.1k ± 1%       ~ (p=0.853 n=6)
MapDecode/n=200                         810.7k ± 1%       812.3k ± 1%       ~ (p=0.937 n=6)
MapGenericDecode/n=10                   124.8k ± 1%       124.7k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                   567.8k ± 2%       569.2k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=200                  2.349M ± 1%       2.339M ± 1%       ~ (p=0.310 n=6)
DecodeSlabSize/128                      69.61k ± 1%       69.83k ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/512                      65.52k ± 0%       65.60k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/1024                     64.98k ± 1%       64.93k ± 0%       ~ (p=0.699 n=6)
DecodeSlabSize/4096                     64.63k ± 0%       64.62k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                  49.74k ± 0%       49.71k ± 0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/512                  49.39k ± 0%       49.40k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/1024                 49.38k ± 0%       49.38k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                 49.35k ± 0%       49.35k ± 0%       ~ (p=0.699 n=6)
DecodeReadBufSize/128                   77.33k ± 0%       77.29k ± 0%       ~ (p=0.589 n=6)
DecodeReadBufSize/512                   69.26k ± 0%       69.39k ± 1%       ~ (p=0.180 n=6)
DecodeReadBufSize/1024                  68.12k ± 1%       68.14k ± 1%       ~ (p=0.699 n=6)
DecodeReadBufSize/4096                  67.99k ± 1%       67.93k ± 0%       ~ (p=0.589 n=6)
NullableUnionPtrDecode                   991.8 ± 2%        992.0 ± 2%       ~ (p=0.593 n=6)
NullableUnionSliceDecode                1.122k ± 1%       1.132k ± 0%       ~ (p=0.485 n=6)
SkipUnionRecordDecode                   1.637k ± 1%       1.613k ± 2%       ~ (p=0.041 n=6)
SkipRecursiveUnionDecode                5.212k ± 0%       5.214k ± 0%       ~ (p=0.699 n=6)
RecursiveRecordDecode                   75.29k ± 2%       75.89k ± 1%       ~ (p=0.589 n=6)
RecursiveReadNext                       2.515M ± 3%       2.480M ± 3%       ~ (p=0.394 n=6)
LargeBlockDecode/long_array             2.601M ± 0%       2.594M ± 0%       ~ (p=0.240 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/generic_array          83.38M ± 0%       83.41M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/map                    85.68M ± 0%       85.72M ± 0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/2            85.71k ± 1%       85.08k ± 2%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/32           84.69k ± 2%       85.49k ± 3%       ~ (p=0.065 n=6)
geomean                                 22.42k            22.44k       +0.10%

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
ArrayDecode_Int32_1B/n=1000           833.0 ±  0%       832.0 ±  0%       ~ (p=0.565 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           854.0 ±  0%       853.5 ±  0%       ~ (p=0.396 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         868.5 ±  1%       869.0 ±  1%       ~ (p=0.851 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           857.5 ±  1%       857.0 ±  0%       ~ (p=0.574 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           904.0 ±  1%       903.0 ±  1%       ~ (p=0.626 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        1010.5 ±  8%      1008.0 ±  5%       ~ (p=0.853 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            831.0 ±  0%       831.0 ±  0%       ~ (p=0.662 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            858.0 ±  1%       857.5 ±  1%       ~ (p=0.476 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               818.5 ±  0%       818.0 ±  0%       ~ (p=0.773 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000           9.531Ki ±  2%     9.502Ki ±  2%       ~ (p=0.509 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  1%       73.00 ±  0%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.350Ki ±  0%     4.349Ki ±  0%       ~ (p=0.957 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10           645.5 ±  0%       645.0 ±  0%       ~ (p=0.675 n=6)
MapTextUnmarshalerDecode/100        4.889Ki ±  0%     4.883Ki ±  0%       ~ (p=0.786 n=6)
MapTextUnmarshalerDecode/1000       96.82Ki ±  0%     96.80Ki ±  0%       ~ (p=0.323 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.32Ki ±  1%     15.32Ki ±  2%       ~ (p=0.775 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                2.504Ki ±  0%     2.503Ki ±  0%       ~ (p=0.660 n=6)
MapTimeKeyEncode/1000               30.62Ki ±  1%     30.62Ki ±  1%       ~ (p=1.000 n=6)
SuperheroDecode                       50.00 ±  2%       50.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.000 ±  0%       9.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode              2.016Ki ±  0%     2.017Ki ±  0%       ~ (p=0.472 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.735Ki ±  0%     2.736Ki ±  0%       ~ (p=0.307 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.279 n=6)
MapDecode/n=200                     54.63Ki ±  0%     54.67Ki ±  0%       ~ (p=0.145 n=6)
MapGenericDecode/n=10               7.764Ki ±  0%     7.761Ki ±  0%       ~ (p=0.082 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.15Ki ±  0%       ~ (p=0.284 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.848 n=6)
DecodeSlabSize/128                  3.174Ki ±  0%     3.176Ki ±  0%       ~ (p=0.206 n=6)
DecodeSlabSize/512                  2.676Ki ±  0%     2.675Ki ±  0%       ~ (p=0.851 n=6)
DecodeSlabSize/1024                 2.607Ki ±  0%     2.609Ki ±  0%       ~ (p=0.403 n=6)
DecodeSlabSize/4096                 2.605Ki ±  0%     2.612Ki ±  1%       ~ (p=0.483 n=6)
EncodeWriteBufSize/128                58.00 ±  5%       59.00 ±  2%       ~ (p=0.805 n=6)
EncodeWriteBufSize/512                46.00 ±  4%       46.50 ± 10%       ~ (p=0.898 n=6)
EncodeWriteBufSize/1024               43.00 ±  5%       43.50 ±  8%       ~ (p=0.784 n=6)
EncodeWriteBufSize/4096               11.00 ±  9%       11.00 ±  9%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.125Ki ±  0%     4.125Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512               3.958Ki ±  0%     3.960Ki ±  0%       ~ (p=0.104 n=6)
DecodeReadBufSize/1024              4.364Ki ±  0%     4.366Ki ±  0%       ~ (p=0.370 n=6)
DecodeReadBufSize/4096              7.333Ki ±  0%     7.333Ki ±  0%       ~ (p=0.621 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ± 50%       2.000 ± 50%       ~ (p=1.000 n=6)
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.424 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=0.242 n=6)
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.061 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.775 n=6)
UnionConverterEncoderBuild/2        8.062Ki ±  0%     8.051Ki ±  0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32       8.104Ki ±  1%     8.137Ki ±  1%       ~ (p=0.310 n=6)
geomean                                           ²                  +0.03%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

                                  │    base.txt    │               head.txt               │
                                  │   allocs/op    │  allocs/op    vs base                │
ArrayEncode_Int32_1B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_1B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_2B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=10          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=100         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int32_Wide/n=1000        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_1B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=10            2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=100           2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_2B/n=1000          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=10          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=100         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayEncode_Int64_Wide/n=1000        2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=10          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100         4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000        4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=10            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=10          4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100         4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000        4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=10             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=10             4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100            4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000           4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=10                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100               4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000              4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=10              5.000 ±  0%      5.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100             6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000            27.00 ±  0%      27.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                    0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                    1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10      12.00 ±  0%      12.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100     102.0 ±  0%      102.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   1.002k ±  0%     1.002k ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=0         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2         2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0       2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99      2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10          36.00 ±  0%      36.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/100         306.0 ±  0%      306.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/1000       3.020k ±  0%     3.020k ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/10            14.00 ±  0%      14.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100           104.0 ±  0%      104.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         1.004k ±  0%     1.004k ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/10                  4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                 4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/1000                4.000 ±  0%      4.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroDecode                      0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                      1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode               60.00 ±  0%      60.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroReadNext                    28.00 ±  0%      28.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericEncode               3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                  0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                       56.00 ±  0%      56.00 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=50                       218.0 ±  0%      218.0 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=200                      830.0 ±  0%      830.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=10                176.0 ±  0%      176.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=50                778.0 ±  0%      778.0 ±  0%       ~ (p=1.000 n=6) ¹
MapGenericDecode/n=200              3.040k ±  0%     3.040k ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/128                   25.00 ±  0%      25.00 ±  4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ± 17%      6.000 ± 17%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                  3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                28.50 ±  2%      28.00 ±  4%       ~ (p=1.000 n=6)
DecodeReadBufSize/512                11.00 ±  0%      11.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024               8.000 ±  0%      8.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/4096               7.000 ±  0%      7.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionPtrDecode               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array        52.50 ±  5%      52.50 ±  3%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array      100.0k ±  0%     100.0k ±  0%       ~ (p=0.061 n=6)
LargeBlockDecode/map                100.8k ±  0%     100.8k ±  0%       ~ (p=0.775 n=6)
UnionConverterEncoderBuild/2         202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6) ¹
geomean                                          ²                 -0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.512M ± 1%       1.512M ± 1%       ~ (p=0.589 n=6)
ZstdEncodeDecodeLowEntropyLong        103.7k ± 2%       103.5k ± 1%       ~ (p=0.818 n=6)
ZstdEncodeDecodeHighEntropyLong       67.41k ± 1%       67.12k ± 1%       ~ (p=0.093 n=6)
geomean                               219.5k            219.0k       -0.23%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     108.6Ki ± 13%   108.6Ki ± 13%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    29.05Ki ±  8%   29.45Ki ±  4%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong   34.55Ki ±  2%   34.58Ki ±  1%       ~ (p=0.900 n=6)
geomean                           47.77Ki         48.01Ki        +0.48%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=1.000 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.855 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.193 n=6)
Sum/BigEndian          53.36k ± 0%       53.35k ± 0%       ~ (p=0.394 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.818 n=6)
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
EncodeSmall              1.027k ± 0%       1.027k ± 2%       ~ (p=0.411 n=6)
EncodeRecord             1.293k ± 0%       1.293k ± 5%       ~ (p=0.699 n=6)
AppendEncodeSmall         860.3 ± 0%        860.4 ± 3%       ~ (p=0.784 n=6)
AppendEncodeRecord       1.105k ± 0%       1.105k ± 2%       ~ (p=0.970 n=6)
geomean                  1.060k            1.060k       +0.00%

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
