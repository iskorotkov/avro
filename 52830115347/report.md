## Benchmark report

**No change over 3%**

`9921cca` (base) vs `c5f1b1f` (head)

<details>
<summary><code>benchstat</code> output</summary>

```
goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2
cpu: Intel(R) Core(TM) i7-4910MQ CPU @ 2.90GHz
                                  │    base.txt     │               head.txt                │
                                  │ instructions/op │ instructions/op  vs base              │
ArrayEncode_Int32_1B/n=10              1.660k ±  1%       1.663k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_1B/n=100             3.276k ±  0%       3.268k ± 0%       ~ (p=0.169 n=6)
ArrayEncode_Int32_1B/n=1000            21.90k ±  0%       21.90k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=10              1.733k ±  2%       1.730k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100             3.922k ±  0%       3.918k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000            28.38k ±  0%       28.36k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=10            2.057k ±  1%       2.057k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=100           7.033k ±  0%       7.050k ± 0%       ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=1000          59.45k ±  0%       59.47k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=10              1.700k ±  3%       1.692k ± 2%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=100             3.266k ±  1%       3.269k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int64_1B/n=1000            21.90k ±  0%       21.87k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=10              1.730k ±  0%       1.730k ± 3%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=100             3.929k ±  0%       3.919k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=1000            28.35k ±  0%       28.36k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int64_Wide/n=10            2.496k ±  1%       2.491k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100           11.23k ±  0%       11.24k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=1000          101.2k ±  0%       101.1k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=10              3.113k ±  2%       3.081k ± 2%       ~ (p=0.015 n=6)
ArrayDecode_Int32_1B/n=100             5.501k ±  1%       5.521k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_1B/n=1000            35.16k ±  1%       35.13k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=10              3.166k ±  2%       3.182k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100             8.533k ±  0%       8.561k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_2B/n=1000            71.02k ±  1%       71.02k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_Wide/n=10            3.444k ±  0%       3.457k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Int32_Wide/n=100           12.12k ±  0%       12.11k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000          111.4k ±  0%       111.4k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=10              2.925k ±  1%       2.929k ± 1%       ~ (p=0.615 n=6)
ArrayDecode_Int64_1B/n=100             5.550k ±  1%       5.534k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=1000            34.60k ±  1%       34.64k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=10              3.348k ±  2%       3.345k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_2B/n=100             8.708k ±  1%       8.725k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_2B/n=1000            73.33k ±  1%       73.36k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10            4.293k ±  1%       4.301k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100           20.63k ±  0%       20.63k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=1000          196.4k ±  0%       195.9k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Float32/n=10               2.641k ±  0%       2.646k ± 2%       ~ (p=0.589 n=6)
ArrayDecode_Float32/n=100              4.453k ±  1%       4.472k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=1000             26.38k ±  1%       26.26k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Float64/n=10               2.740k ±  2%       2.733k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=100              4.826k ±  0%       4.788k ± 1%       ~ (p=0.015 n=6)
ArrayDecode_Float64/n=1000             29.04k ±  1%       28.95k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Bool/n=10                  2.915k ±  2%       2.922k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                 6.809k ±  1%       6.829k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_Bool/n=1000                48.91k ±  1%       48.58k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_String/n=10                4.644k ±  1%       4.654k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=100               20.18k ±  1%       20.13k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=1000              182.8k ±  1%       183.5k ± 1%       ~ (p=0.485 n=6)
EmbeddedValDecode                      1.343k ±  1%       1.344k ± 2%       ~ (p=0.667 n=6)
EmbeddedPtrDecode                      1.350k ±  2%       1.367k ± 1%       ~ (p=0.368 n=6)
EmbeddedValEncode                      1.268k ±  5%       1.308k ± 5%       ~ (p=0.180 n=6)
EmbeddedPtrEncode                      1.235k ±  4%       1.234k ± 4%       ~ (p=0.855 n=6)
EnumArrayTextMarshalerEncode/10        5.057k ±  1%       5.029k ± 1%       ~ (p=0.093 n=6)
EnumArrayTextMarshalerEncode/100       36.89k ±  0%       36.87k ± 0%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/1000      358.4k ±  0%       358.5k ± 0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0           1.202k ±  7%       1.146k ± 6%       ~ (p=0.310 n=6)
EnumEncode/symbols=3/index=2           1.231k ±  5%       1.214k ± 2%       ~ (p=0.394 n=6)
EnumEncode/symbols=100/index=0         1.140k ±  2%       1.147k ± 3%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99        5.405k ±  0%       5.397k ± 0%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/10            19.87k ±  3%       19.76k ± 5%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100           174.6k ±  1%       173.4k ± 3%       ~ (p=0.041 n=6)
MapTextUnmarshalerDecode/1000          2.102M ±  3%       2.179M ± 4%       ~ (p=0.041 n=6)
MapTextMarshalerEncode/10              9.336k ±  1%       9.325k ± 0%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/100             69.10k ±  1%       69.00k ± 1%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/1000            755.0k ±  0%       754.8k ± 0%       ~ (p=0.699 n=6)
MapTimeKeyEncode/10                    12.02k ±  1%       12.02k ± 1%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                   94.65k ±  0%       94.74k ± 0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/1000                  945.8k ±  0%       945.3k ± 0%       ~ (p=0.485 n=6)
SuperheroDecode                        3.945k ±  1%       3.927k ± 1%       ~ (p=0.937 n=6)
SuperheroEncode                        3.256k ±  1%       3.253k ± 1%       ~ (p=0.937 n=6)
PartialSuperheroDecode                 1.703k ±  3%       1.690k ± 2%       ~ (p=0.258 n=6)
SuperheroGenericDecode                 41.70k ±  2%       41.73k ± 3%       ~ (p=0.937 n=6)
SuperheroReadNext                      15.52k ±  6%       15.51k ± 3%       ~ (p=0.699 n=6)
SuperheroGenericEncode                 5.068k ±  2%       5.097k ± 2%       ~ (p=0.818 n=6)
SuperheroWriteFlush                    2.840k ±  1%       2.837k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=10                         41.92k ±  1%       42.01k ± 1%       ~ (p=0.485 n=6)
MapDecode/n=50                         182.7k ±  2%       182.5k ± 1%       ~ (p=1.000 n=6)
MapDecode/n=200                        811.2k ±  1%       811.0k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=10                  126.2k ±  3%       125.3k ± 2%       ~ (p=0.485 n=6)
MapGenericDecode/n=50                  573.0k ±  1%       571.7k ± 1%       ~ (p=0.937 n=6)
MapGenericDecode/n=200                 2.346M ±  1%       2.357M ± 1%       ~ (p=0.589 n=6)
DecodeSlabSize/128                     69.82k ±  1%       70.01k ± 0%       ~ (p=0.310 n=6)
DecodeSlabSize/512                     65.59k ±  1%       65.66k ± 1%       ~ (p=1.000 n=6)
DecodeSlabSize/1024                    65.11k ±  0%       64.97k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/4096                    64.63k ±  1%       64.82k ± 1%       ~ (p=0.818 n=6)
EncodeWriteBufSize/128                 49.82k ±  0%       49.82k ± 0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                 49.45k ±  0%       49.45k ± 0%       ~ (p=0.513 n=6)
EncodeWriteBufSize/1024                49.43k ±  0%       49.43k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/4096                49.40k ±  0%       49.42k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/128                  77.54k ±  0%       77.64k ± 0%       ~ (p=0.394 n=6)
DecodeReadBufSize/512                  69.55k ±  1%       69.62k ± 0%       ~ (p=0.699 n=6)
DecodeReadBufSize/1024                 68.40k ±  1%       68.34k ± 1%       ~ (p=0.699 n=6)
DecodeReadBufSize/4096                 68.05k ±  1%       68.08k ± 0%       ~ (p=0.818 n=6)
NullableUnionPtrDecode                  993.0 ±  2%        980.7 ± 6%       ~ (p=0.229 n=6)
NullableUnionSliceDecode               1.130k ±  2%       1.133k ± 2%       ~ (p=0.619 n=6)
SkipUnionRecordDecode                  1.639k ±  2%       1.638k ± 0%       ~ (p=0.331 n=6)
SkipRecursiveUnionDecode               5.218k ±  0%       5.217k ± 1%       ~ (p=0.937 n=6)
RecursiveRecordDecode                  75.56k ±  1%       75.84k ± 1%       ~ (p=0.589 n=6)
RecursiveReadNext                      2.504M ± 11%       2.487M ± 3%       ~ (p=0.589 n=6)
LargeBlockDecode/long_array            2.596M ±  0%       2.598M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array          28.23M ±  0%       28.23M ± 0%       ~ (p=0.180 n=6)
LargeBlockDecode/generic_array         83.32M ±  0%       83.32M ± 1%       ~ (p=0.699 n=6)
LargeBlockDecode/map                   85.72M ±  0%       85.79M ± 0%       ~ (p=0.485 n=6)
UnionConverterEncoderBuild/2           85.43k ±  2%       85.22k ± 2%       ~ (p=0.394 n=6)
UnionConverterEncoderBuild/32          85.40k ±  3%       85.55k ± 2%       ~ (p=0.818 n=6)
geomean                                22.47k             22.46k       -0.03%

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
ArrayDecode_Int32_1B/n=1000           836.0 ±  0%       836.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           861.0 ±  0%       861.0 ±  0%       ~ (p=0.803 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         878.0 ±  3%       878.5 ±  1%       ~ (p=0.978 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           865.0 ±  0%       866.0 ±  0%       ~ (p=0.329 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           918.5 ±  0%       916.0 ±  1%       ~ (p=0.210 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.5 ±  0%       808.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000       1.013Ki ±  3%     1.028Ki ±  4%       ~ (p=0.615 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            834.5 ±  0%       834.0 ±  0%       ~ (p=0.232 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            865.0 ±  0%       864.5 ±  1%       ~ (p=0.524 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               820.0 ±  0%       820.0 ±  0%       ~ (p=0.152 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000           9.594Ki ±  0%     9.603Ki ±  1%       ~ (p=0.167 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       74.00 ±  1%       ~ (p=0.061 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.360Ki ±  0%     4.361Ki ±  0%       ~ (p=0.288 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10           645.0 ±  0%       645.0 ±  0%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/100        4.892Ki ±  0%     4.892Ki ±  0%       ~ (p=0.788 n=6)
MapTextUnmarshalerDecode/1000       96.80Ki ±  0%     96.76Ki ±  0%       ~ (p=0.087 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.58Ki ±  1%     15.58Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/100                2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.879 n=6)
MapTimeKeyEncode/1000               32.11Ki ±  2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                       51.00 ±  2%       51.00 ±  4%       ~ (p=1.000 n=6)
SuperheroEncode                       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
PartialSuperheroDecode                10.00 ± 10%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode              2.019Ki ±  0%     2.020Ki ±  0%       ~ (p=0.225 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                82.00 ±  1%       82.00 ±  0%       ~ (p=1.000 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.740Ki ±  0%     2.740Ki ±  0%       ~ (p=0.665 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.25Ki ±  0%       ~ (p=0.017 n=6)
MapDecode/n=200                     54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=0.879 n=6)
MapGenericDecode/n=10               7.767Ki ±  0%     7.767Ki ±  0%       ~ (p=0.909 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.232 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.061 n=6)
DecodeSlabSize/128                  3.183Ki ±  0%     3.184Ki ±  0%       ~ (p=0.515 n=6)
DecodeSlabSize/512                  2.683Ki ±  0%     2.684Ki ±  0%       ~ (p=0.526 n=6)
DecodeSlabSize/1024                 2.616Ki ±  0%     2.616Ki ±  0%       ~ (p=0.429 n=6)
DecodeSlabSize/4096                 2.618Ki ±  0%     2.624Ki ±  0%       ~ (p=0.188 n=6)
EncodeWriteBufSize/128                68.00 ±  1%       68.00 ±  4%       ~ (p=0.701 n=6)
EncodeWriteBufSize/512                55.00 ± 20%       55.00 ±  4%       ~ (p=0.197 n=6)
EncodeWriteBufSize/1024               51.50 ±  5%       51.00 ± 45%       ~ (p=0.864 n=6)
EncodeWriteBufSize/4096               13.00 ±  8%       13.00 ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.133Ki ±  0%     4.134Ki ±  0%       ~ (p=0.245 n=6)
DecodeReadBufSize/512               3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024              4.370Ki ±  0%     4.370Ki ±  0%       ~ (p=0.810 n=6)
DecodeReadBufSize/4096              7.339Ki ±  0%     7.341Ki ±  0%       ~ (p=0.842 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              3.000 ±  0%       2.500 ± 20%       ~ (p=0.182 n=6)
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.924 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.219 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.232 n=6)
UnionConverterEncoderBuild/2        8.064Ki ±  1%     8.044Ki ±  0%       ~ (p=0.180 n=6)
UnionConverterEncoderBuild/32       8.108Ki ±  1%     8.156Ki ±  0%       ~ (p=0.061 n=6)
geomean                                           ²                  -0.15%               ²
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
DecodeSlabSize/128                   26.00 ± 4%      26.00 ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ± 0%      6.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ± 0%      3.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ± 0%      1.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ± 0%      0.000 ± 0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ± 0%      29.00 ± 0%       ~ (p=1.000 n=6) ¹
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
LargeBlockDecode/record_array        52.00 ± 2%      53.00 ± 4%       ~ (p=0.206 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ± 0%       ~ (p=0.675 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ± 0%       ~ (p=0.232 n=6)
UnionConverterEncoderBuild/2         202.0 ± 0%      201.5 ± 0%       ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.505M ± 0%       1.505M ± 1%       ~ (p=0.937 n=6)
ZstdEncodeDecodeLowEntropyLong        103.5k ± 3%       104.1k ± 1%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong       67.06k ± 2%       67.22k ± 1%       ~ (p=0.589 n=6)
geomean                               218.5k            219.2k       +0.28%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     122.8Ki ± 12%   122.8Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    30.48Ki ±  4%   31.60Ki ± 5%       ~ (p=0.080 n=6)
ZstdEncodeDecodeHighEntropyLong   35.11Ki ±  2%   35.02Ki ± 3%       ~ (p=0.197 n=6)
geomean                           50.85Ki         51.42Ki       +1.12%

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
Crc64/64KB             853.0k ± 0%       853.1k ± 0%       ~ (p=0.310 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.818 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.903 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.426 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.937 n=6)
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
EncodeSmall              1.027k ± 1%       1.028k ± 0%       ~ (p=0.792 n=6)
EncodeRecord             1.293k ± 2%       1.293k ± 0%       ~ (p=1.000 n=6)
AppendEncodeSmall         860.8 ± 3%        860.4 ± 0%       ~ (p=0.093 n=6)
AppendEncodeRecord       1.106k ± 2%       1.105k ± 0%       ~ (p=0.041 n=6)
geomean                  1.060k            1.060k       -0.02%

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
