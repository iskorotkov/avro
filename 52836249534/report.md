## Benchmark report

**No change over 4%**

`9fc1c41` (base) vs `f509924` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                  │    base.txt     │               head.txt                │
                                  │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10               1.660k ± 1%       1.664k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_1B/n=100              3.274k ± 0%       3.272k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000             21.91k ± 0%       21.89k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_2B/n=10               1.734k ± 1%       1.732k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=100              3.921k ± 0%       3.929k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000             28.37k ± 0%       28.43k ± 0%       ~ (p=0.041 n=6)
ArrayEncode_Int32_Wide/n=10             2.055k ± 0%       2.061k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100            7.039k ± 0%       7.038k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=1000           59.45k ± 0%       59.42k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_1B/n=10               1.673k ± 1%       1.682k ± 2%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=100              3.266k ± 1%       3.269k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=1000             21.90k ± 0%       21.89k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=10               1.736k ± 1%       1.730k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=100              3.935k ± 0%       3.924k ± 0%       ~ (p=0.041 n=6)
ArrayEncode_Int64_2B/n=1000             28.39k ± 0%       28.38k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_Wide/n=10             2.494k ± 1%       2.493k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.23k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.0k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10               2.680k ± 1%       2.685k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_1B/n=100              5.128k ± 1%       5.124k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000             32.50k ± 0%       32.51k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_2B/n=10               2.826k ± 1%       2.840k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_2B/n=100              8.135k ± 0%       8.162k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_2B/n=1000             68.18k ± 0%       68.30k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=10             3.121k ± 1%       3.131k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=100            11.72k ± 0%       11.73k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000           108.4k ± 0%       108.5k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10               2.916k ± 2%       2.916k ± 2%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=100              5.446k ± 1%       5.439k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_1B/n=1000             33.22k ± 1%       33.17k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10               2.973k ± 1%       2.965k ± 1%       ~ (p=0.513 n=6)
ArrayDecode_Int64_2B/n=100              8.272k ± 0%       8.281k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000             68.55k ± 0%       68.56k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=10             3.918k ± 1%       3.914k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=100            19.89k ± 0%       19.89k ± 0%       ~ (p=0.738 n=6)
ArrayDecode_Int64_Wide/n=1000           187.2k ± 0%       187.1k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Float32/n=10                2.387k ± 3%       2.342k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Float32/n=100               4.070k ± 1%       4.075k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000              23.58k ± 0%       23.54k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_Float64/n=10                2.449k ± 3%       2.457k ± 2%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=100               4.453k ± 1%       4.499k ± 2%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=1000              26.22k ± 1%       26.34k ± 0%       ~ (p=0.165 n=6)
ArrayDecode_Bool/n=10                   2.646k ± 2%       2.638k ± 3%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                  6.469k ± 2%       6.467k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                 46.07k ± 0%       45.94k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                 4.579k ± 0%       4.576k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_String/n=100                21.51k ± 1%       21.54k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=1000               196.4k ± 0%       196.1k ± 0%       ~ (p=1.000 n=6)
EmbeddedValDecode                       1.430k ± 5%       1.423k ± 3%       ~ (p=0.937 n=6)
EmbeddedPtrDecode                       1.406k ± 4%       1.344k ± 3%       ~ (p=0.041 n=6)
EmbeddedValEncode                       1.244k ± 2%       1.237k ± 4%       ~ (p=1.000 n=6)
EmbeddedPtrEncode                       1.224k ± 2%       1.248k ± 2%  +1.94% (p=0.009 n=6)
EnumArrayTextMarshalerEncode/10         5.030k ± 1%       5.034k ± 2%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100        36.85k ± 0%       36.80k ± 0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000       357.7k ± 0%       357.9k ± 0%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=0            1.175k ± 5%       1.174k ± 5%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2            1.211k ± 4%       1.213k ± 2%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=0          1.135k ± 2%       1.148k ± 3%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99         5.384k ± 0%       5.382k ± 1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/10             17.77k ± 2%       17.55k ± 3%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/100            151.2k ± 2%       151.7k ± 2%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000           1.926M ± 1%       1.937M ± 2%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/10               8.808k ± 0%       8.787k ± 1%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100              64.50k ± 0%       64.52k ± 0%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/1000             709.0k ± 0%       709.3k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                     11.29k ± 1%       11.29k ± 1%       ~ (p=0.699 n=6)
MapTimeKeyEncode/100                    88.82k ± 0%       88.80k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/1000                   884.6k ± 0%       885.4k ± 0%       ~ (p=0.394 n=6)
SuperheroDecode                         3.621k ± 2%       3.608k ± 1%       ~ (p=0.515 n=6)
SuperheroEncode                         3.208k ± 1%       3.204k ± 1%       ~ (p=1.000 n=6)
PartialSuperheroDecode                  1.690k ± 3%       1.671k ± 1%       ~ (p=0.132 n=6)
SuperheroGenericDecode                  40.61k ± 2%       40.39k ± 1%       ~ (p=0.818 n=6)
SuperheroGenericEncode                  5.093k ± 1%       5.005k ± 3%       ~ (p=0.065 n=6)
SuperheroWriteFlush                     2.793k ± 1%       2.793k ± 1%       ~ (p=0.937 n=6)
MapDecode/n=10                          40.22k ± 1%       40.26k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=50                          178.0k ± 1%       177.7k ± 0%       ~ (p=0.818 n=6)
MapDecode/n=200                         789.9k ± 0%       791.1k ± 0%       ~ (p=0.394 n=6)
MapGenericDecode/n=10                   122.0k ± 1%       122.7k ± 2%       ~ (p=0.394 n=6)
MapGenericDecode/n=50                   564.1k ± 1%       563.9k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=200                  2.314M ± 1%       2.313M ± 1%       ~ (p=0.937 n=6)
DecodeSlabSize/128                      69.41k ± 0%       69.43k ± 0%       ~ (p=0.485 n=6)
DecodeSlabSize/512                      65.14k ± 0%       65.19k ± 0%       ~ (p=0.818 n=6)
DecodeSlabSize/1024                     64.61k ± 0%       64.49k ± 0%       ~ (p=0.132 n=6)
DecodeSlabSize/4096                     64.19k ± 0%       64.20k ± 0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                  48.44k ± 0%       48.56k ± 0%       ~ (p=0.132 n=6)
EncodeWriteBufSize/512                  48.22k ± 0%       48.21k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/1024                 48.21k ± 0%       48.21k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                 48.19k ± 0%       48.19k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/128                   76.04k ± 0%       76.03k ± 0%       ~ (p=0.937 n=6)
DecodeReadBufSize/512                   68.81k ± 0%       68.76k ± 1%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024                  67.60k ± 0%       67.53k ± 0%       ~ (p=0.485 n=6)
DecodeReadBufSize/4096                  67.37k ± 1%       67.30k ± 0%       ~ (p=0.699 n=6)
NullableUnionPtrDecode                  1.019k ± 7%       1.004k ± 7%       ~ (p=0.589 n=6)
NullableUnionSliceDecode                1.079k ± 7%       1.066k ± 6%       ~ (p=0.818 n=6)
SkipUnionRecordDecode                   1.600k ± 1%       1.587k ± 2%       ~ (p=0.515 n=6)
SkipRecursiveUnionDecode                3.952k ± 1%       3.951k ± 1%       ~ (p=0.920 n=6)
UnionConverterEncoderBuild/2            80.09k ± 1%       80.00k ± 1%       ~ (p=0.589 n=6)
UnionConverterEncoderBuild/32           82.66k ± 1%       82.18k ± 2%       ~ (p=0.240 n=6)
geomean                                 15.35k            15.34k       -0.10%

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
ArrayDecode_Int32_1B/n=10             696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           714.0 ±  0%       714.0 ±  0%       ~ (p=0.727 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           730.0 ±  0%       731.0 ±  0%       ~ (p=0.838 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         743.5 ±  0%       744.0 ±  1%       ~ (p=0.820 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           733.5 ±  0%       733.5 ±  0%       ~ (p=0.773 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           765.0 ±  1%       767.0 ±  0%       ~ (p=0.431 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=1000         840.0 ±  1%       840.0 ±  1%       ~ (p=0.831 n=6)
ArrayDecode_Float32/n=10              696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            712.0 ±  0%       713.0 ±  0%       ~ (p=0.242 n=6)
ArrayDecode_Float64/n=10              696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            732.5 ±  0%       733.0 ±  0%       ~ (p=0.411 n=6)
ArrayDecode_Bool/n=10                 696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                696.0 ±  0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               704.0 ±  0%       704.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.680Ki ±  0%     1.680Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.688Ki ±  0%     1.689Ki ±  0%       ~ (p=0.080 n=6)
ArrayDecode_String/n=1000           9.273Ki ±  0%     9.267Ki ±  0%       ~ (p=0.474 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.333Ki ±  0%     4.336Ki ±  0%       ~ (p=0.190 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        19.00 ±  0%       19.00 ±  5%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=99       29.50 ±  5%       29.50 ± 12%       ~ (p=0.978 n=6)
MapTextUnmarshalerDecode/10           643.0 ±  0%       643.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100        4.885Ki ±  0%     4.880Ki ±  0%       ~ (p=0.167 n=6)
MapTextUnmarshalerDecode/1000       96.84Ki ±  0%     96.84Ki ±  0%       ~ (p=0.688 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.09Ki ±  1%     15.09Ki ±  1%       ~ (p=0.974 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.492Ki ±  0%     2.492Ki ±  0%       ~ (p=0.706 n=6)
MapTimeKeyEncode/1000               29.10Ki ±  1%     29.10Ki ±  2%       ~ (p=0.803 n=6)
SuperheroDecode                       49.00 ±  2%       49.50 ±  1%       ~ (p=0.545 n=6)
SuperheroEncode                       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.000 ± 11%       9.000 ± 11%       ~ (p=1.000 n=6)
SuperheroGenericDecode              2.023Ki ±  0%     2.023Ki ±  0%       ~ (p=0.784 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.729Ki ±  0%     2.730Ki ±  0%       ~ (p=0.719 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.502 n=6)
MapDecode/n=200                     54.62Ki ±  0%     54.62Ki ±  0%       ~ (p=0.987 n=6)
MapGenericDecode/n=10               7.758Ki ±  0%     7.758Ki ±  0%       ~ (p=0.775 n=6)
MapGenericDecode/n=50               34.11Ki ±  0%     34.11Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.784 n=6)
DecodeSlabSize/128                  3.167Ki ±  0%     3.166Ki ±  0%       ~ (p=0.764 n=6)
DecodeSlabSize/512                  2.664Ki ±  0%     2.665Ki ±  0%       ~ (p=0.420 n=6)
DecodeSlabSize/1024                 2.597Ki ±  0%     2.597Ki ±  0%       ~ (p=0.810 n=6)
DecodeSlabSize/4096                 2.595Ki ±  0%     2.594Ki ±  0%       ~ (p=0.569 n=6)
EncodeWriteBufSize/128                53.50 ±  3%       52.00 ±  6%       ~ (p=0.535 n=6)
EncodeWriteBufSize/512                37.50 ±  4%       37.00 ±  5%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024               35.00 ±  6%       35.50 ±  1%       ~ (p=0.675 n=6)
EncodeWriteBufSize/4096               9.000 ± 11%       9.000 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.004Ki ±  0%     4.005Ki ±  0%       ~ (p=0.671 n=6)
DecodeReadBufSize/512               3.838Ki ±  0%     3.838Ki ±  0%       ~ (p=0.420 n=6)
DecodeReadBufSize/1024              4.243Ki ±  0%     4.243Ki ±  0%       ~ (p=0.485 n=6)
DecodeReadBufSize/4096              7.212Ki ±  0%     7.212Ki ±  0%       ~ (p=0.987 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2        7.844Ki ±  0%     7.835Ki ±  0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32       8.001Ki ±  0%     7.977Ki ±  1%       ~ (p=0.132 n=6)
geomean                                           ²                  -0.02%               ²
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
UnionConverterEncoderBuild/2         200.0 ± 1%      200.0 ± 1%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        200.0 ± 0%      200.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        100.3k ± 0%       103.7k ± 1%  +3.37% (p=0.002 n=6)
ZstdEncodeDecodeHighEntropyLong       66.90k ± 1%       66.85k ± 2%       ~ (p=0.699 n=6)
geomean                               81.94k            83.27k       +1.63%

                                │   base.txt   │              head.txt              │
                                │     B/op     │     B/op      vs base              │
ZstdEncodeDecodeLowEntropyLong    27.14Ki ± 3%   27.26Ki ± 3%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong   33.93Ki ± 1%   33.93Ki ± 1%       ~ (p=0.818 n=6)
geomean                           30.34Ki        30.41Ki       +0.22%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             852.9k ± 0%       852.9k ± 0%       ~ (p=0.699 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.457 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.619 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.455 n=6)
Sum/LittleEndian       53.35k ± 0%       53.33k ± 0%       ~ (p=0.589 n=6)
geomean                70.44k            70.43k       -0.01%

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
