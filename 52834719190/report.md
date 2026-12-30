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
ArrayEncode_Int32_1B/n=10               1.659k ± 1%       1.660k ± 2%       ~ (p=0.461 n=6)
ArrayEncode_Int32_1B/n=100              3.275k ± 1%       3.266k ± 0%       ~ (p=0.017 n=6)
ArrayEncode_Int32_1B/n=1000             21.85k ± 0%       21.88k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=10               1.739k ± 1%       1.731k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=100              3.930k ± 1%       3.920k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=1000             28.35k ± 0%       28.35k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=10             2.066k ± 0%       2.064k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=100            7.046k ± 0%       7.044k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_Wide/n=1000           59.38k ± 0%       59.41k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=10               1.691k ± 5%       1.679k ± 2%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=100              3.269k ± 1%       3.267k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int64_1B/n=1000             21.89k ± 0%       21.87k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int64_2B/n=10               1.729k ± 1%       1.731k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int64_2B/n=100              3.920k ± 0%       3.925k ± 1%       ~ (p=0.065 n=6)
ArrayEncode_Int64_2B/n=1000             28.38k ± 0%       28.32k ± 1%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=10             2.495k ± 1%       2.498k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.24k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.1k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int32_1B/n=10               3.064k ± 3%       3.125k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Int32_1B/n=100              5.524k ± 0%       5.527k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=1000             35.15k ± 0%       35.10k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10               3.170k ± 0%       3.186k ± 1%       ~ (p=0.372 n=6)
ArrayDecode_Int32_2B/n=100              8.559k ± 0%       8.535k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=1000             71.01k ± 1%       70.94k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=10             3.475k ± 1%       3.455k ± 1%       ~ (p=0.041 n=6)
ArrayDecode_Int32_Wide/n=100            12.12k ± 0%       12.12k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=1000           111.4k ± 0%       111.2k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=10               2.918k ± 2%       2.914k ± 1%       ~ (p=0.290 n=6)
ArrayDecode_Int64_1B/n=100              5.534k ± 1%       5.519k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000             34.66k ± 0%       34.55k ± 0%       ~ (p=0.026 n=6)
ArrayDecode_Int64_2B/n=10               3.341k ± 1%       3.339k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=100              8.697k ± 1%       8.719k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=1000             73.42k ± 1%       73.33k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=10             4.310k ± 1%       4.293k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_Wide/n=100            20.58k ± 0%       20.64k ± 0%       ~ (p=0.041 n=6)
ArrayDecode_Int64_Wide/n=1000           196.2k ± 0%       196.2k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10                2.645k ± 1%       2.640k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=100               4.464k ± 1%       4.468k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000              26.28k ± 1%       26.36k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                2.734k ± 1%       2.720k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=100               4.809k ± 1%       4.803k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=1000              28.96k ± 1%       29.05k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                   2.927k ± 1%       2.917k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Bool/n=100                  6.813k ± 1%       6.820k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Bool/n=1000                 48.74k ± 1%       48.75k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_String/n=10                 4.689k ± 2%       4.638k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_String/n=100                20.08k ± 0%       20.15k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000               182.9k ± 1%       182.0k ± 1%       ~ (p=0.485 n=6)
EmbeddedValDecode                       1.344k ± 1%       1.346k ± 1%       ~ (p=0.699 n=6)
EmbeddedPtrDecode                       1.363k ± 2%       1.356k ± 1%       ~ (p=0.418 n=6)
EmbeddedValEncode                       1.273k ± 3%       1.320k ± 5%       ~ (p=0.132 n=6)
EmbeddedPtrEncode                       1.236k ± 4%       1.245k ± 5%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10         5.063k ± 2%       5.066k ± 3%       ~ (p=0.699 n=6)
EnumArrayTextMarshalerEncode/100        36.89k ± 0%       36.88k ± 0%       ~ (p=0.394 n=6)
EnumArrayTextMarshalerEncode/1000       358.1k ± 0%       357.8k ± 0%       ~ (p=0.937 n=6)
EnumEncode/symbols=3/index=0            1.200k ± 7%       1.195k ± 5%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2            1.249k ± 5%       1.228k ± 4%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0          1.142k ± 3%       1.139k ± 2%       ~ (p=0.818 n=6)
EnumEncode/symbols=100/index=99         5.398k ± 1%       5.384k ± 0%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/10             19.67k ± 1%       19.65k ± 1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100            174.3k ± 1%       173.1k ± 4%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/1000           2.154M ± 2%       2.118M ± 3%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/10               9.344k ± 1%       9.316k ± 1%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/100              69.19k ± 0%       69.04k ± 0%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/1000             755.6k ± 0%       756.1k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/10                     12.00k ± 3%       11.96k ± 1%       ~ (p=0.485 n=6)
MapTimeKeyEncode/100                    94.71k ± 0%       94.84k ± 0%       ~ (p=0.240 n=6)
MapTimeKeyEncode/1000                   946.8k ± 0%       944.3k ± 0%       ~ (p=0.065 n=6)
SuperheroDecode                         3.924k ± 1%       3.934k ± 1%       ~ (p=0.818 n=6)
SuperheroEncode                         3.264k ± 1%       3.233k ± 1%       ~ (p=0.041 n=6)
PartialSuperheroDecode                  1.700k ± 2%       1.712k ± 2%       ~ (p=0.699 n=6)
SuperheroGenericDecode                  41.69k ± 1%       41.27k ± 3%       ~ (p=0.093 n=6)
SuperheroReadNext                       15.46k ± 4%       15.49k ± 2%       ~ (p=0.818 n=6)
SuperheroGenericEncode                  5.088k ± 2%       5.068k ± 3%       ~ (p=0.699 n=6)
SuperheroWriteFlush                     2.844k ± 1%       2.834k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=10                          41.90k ± 1%       41.72k ± 1%       ~ (p=0.180 n=6)
MapDecode/n=50                          182.7k ± 1%       182.4k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=200                         811.9k ± 1%       810.4k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=10                   125.7k ± 2%       125.1k ± 2%       ~ (p=0.394 n=6)
MapGenericDecode/n=50                   569.8k ± 2%       567.3k ± 1%       ~ (p=0.310 n=6)
MapGenericDecode/n=200                  2.351M ± 1%       2.338M ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/128                      69.87k ± 0%       70.20k ± 1%       ~ (p=0.093 n=6)
DecodeSlabSize/512                      65.74k ± 2%       65.66k ± 1%       ~ (p=0.240 n=6)
DecodeSlabSize/1024                     65.20k ± 1%       64.96k ± 1%       ~ (p=0.310 n=6)
DecodeSlabSize/4096                     64.66k ± 1%       64.63k ± 1%       ~ (p=0.937 n=6)
EncodeWriteBufSize/128                  49.86k ± 0%       49.83k ± 1%       ~ (p=0.699 n=6)
EncodeWriteBufSize/512                  49.43k ± 0%       49.47k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                 49.44k ± 0%       49.45k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                 49.41k ± 0%       49.43k ± 0%       ~ (p=0.065 n=6)
DecodeReadBufSize/128                   77.50k ± 1%       77.58k ± 1%       ~ (p=0.699 n=6)
DecodeReadBufSize/512                   69.81k ± 1%       69.46k ± 1%       ~ (p=0.180 n=6)
DecodeReadBufSize/1024                  67.96k ± 1%       68.43k ± 1%       ~ (p=0.132 n=6)
DecodeReadBufSize/4096                  68.06k ± 0%       67.85k ± 1%       ~ (p=0.240 n=6)
NullableUnionPtrDecode                   968.7 ± 3%        969.0 ± 2%       ~ (p=0.937 n=6)
NullableUnionSliceDecode                1.120k ± 2%       1.109k ± 2%       ~ (p=0.784 n=6)
SkipUnionRecordDecode                   1.638k ± 4%       1.636k ± 2%       ~ (p=1.000 n=6)
SkipRecursiveUnionDecode                5.214k ± 0%       5.208k ± 1%       ~ (p=0.699 n=6)
RecursiveRecordDecode                   75.50k ± 1%       75.48k ± 1%       ~ (p=0.818 n=6)
RecursiveReadNext                       2.432M ± 5%       2.445M ± 4%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array             2.597M ± 1%       2.601M ± 1%       ~ (p=0.180 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/generic_array          83.34M ± 1%       83.38M ± 0%       ~ (p=0.818 n=6)
LargeBlockDecode/map                    85.77M ± 0%       85.71M ± 0%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/2            85.99k ± 1%       85.64k ± 3%       ~ (p=0.310 n=6)
UnionConverterEncoderBuild/32           85.47k ± 1%       85.62k ± 3%       ~ (p=0.937 n=6)
geomean                                 22.47k            22.45k       -0.09%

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
ArrayDecode_Int32_1B/n=1000           836.5 ±  0%       836.0 ±  1%       ~ (p=0.364 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           861.5 ±  0%       860.0 ±  3%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         878.0 ±  0%       877.0 ±  3%       ~ (p=0.145 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           864.0 ±  0%       863.5 ±  3%       ~ (p=0.387 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           917.5 ±  0%       916.5 ±  5%       ~ (p=0.790 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000       1.011Ki ±  3%     1.011Ki ± 10%       ~ (p=0.602 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            834.0 ±  1%       833.5 ±  1%       ~ (p=0.188 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            865.0 ±  2%       864.0 ±  3%       ~ (p=0.396 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               820.0 ±  0%       820.0 ±  1%       ~ (p=0.879 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000           9.603Ki ±  0%     9.607Ki ±  3%       ~ (p=0.766 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       74.00 ±  1%       ~ (p=0.061 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.361Ki ±  0%     4.357Ki ±  1%       ~ (p=0.188 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ±  5%       ~ (p=1.000 n=6)
MapTextUnmarshalerDecode/10           645.0 ±  0%       645.5 ±  0%       ~ (p=0.455 n=6)
MapTextUnmarshalerDecode/100        4.892Ki ±  0%     4.887Ki ±  0%       ~ (p=0.472 n=6)
MapTextUnmarshalerDecode/1000       96.79Ki ±  0%     96.79Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.64Ki ±  1%     15.69Ki ±  5%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=0.455 n=6)
MapTimeKeyEncode/100                2.511Ki ±  0%     2.510Ki ±  1%       ~ (p=0.385 n=6)
MapTimeKeyEncode/1000               32.11Ki ±  2%     31.82Ki ±  9%       ~ (p=0.424 n=6)
SuperheroDecode                       51.00 ±  2%       51.00 ±  4%       ~ (p=0.545 n=6)
SuperheroEncode                       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                10.00 ± 10%       10.00 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode              2.019Ki ±  0%     2.020Ki ±  1%       ~ (p=0.632 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.455 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.739Ki ±  0%     2.738Ki ±  0%       ~ (p=0.271 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.25Ki ±  0%       ~ (p=0.253 n=6)
MapDecode/n=200                     54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10               7.766Ki ±  0%     7.765Ki ±  0%       ~ (p=0.452 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.14Ki ±  0%       ~ (p=0.788 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=0.652 n=6)
DecodeSlabSize/128                  3.185Ki ±  0%     3.184Ki ±  1%       ~ (p=0.680 n=6)
DecodeSlabSize/512                  2.685Ki ±  2%     2.684Ki ±  1%       ~ (p=0.461 n=6)
DecodeSlabSize/1024                 2.617Ki ±  0%     2.616Ki ±  1%       ~ (p=1.000 n=6)
DecodeSlabSize/4096                 2.617Ki ±  0%     2.616Ki ±  1%       ~ (p=0.909 n=6)
EncodeWriteBufSize/128                68.50 ± 17%       68.50 ± 47%       ~ (p=0.567 n=6)
EncodeWriteBufSize/512                52.50 ±  9%       54.50 ± 45%       ~ (p=0.504 n=6)
EncodeWriteBufSize/1024               51.50 ±  7%       53.00 ± 47%       ~ (p=0.600 n=6)
EncodeWriteBufSize/4096               13.00 ±  8%       14.00 ± 50%       ~ (p=0.242 n=6)
DecodeReadBufSize/128               4.134Ki ±  0%     4.135Ki ±  1%       ~ (p=0.842 n=6)
DecodeReadBufSize/512               3.966Ki ±  0%     3.967Ki ±  1%       ~ (p=0.825 n=6)
DecodeReadBufSize/1024              4.372Ki ±  0%     4.372Ki ±  1%       ~ (p=0.591 n=6)
DecodeReadBufSize/4096              7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=0.989 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ± 50%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.433 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=0.455 n=6)
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.314 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.167 n=6)
UnionConverterEncoderBuild/2        8.049Ki ±  1%     8.038Ki ±  0%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32       8.141Ki ±  1%     8.126Ki ±  0%       ~ (p=0.513 n=6)
geomean                                           ²                  +0.34%               ²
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
MapGenericDecode/n=200              3.040k ±  0%     3.040k ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                   26.00 ±  4%      26.00 ±  4%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ± 17%      6.000 ± 17%       ~ (p=0.545 n=6)
DecodeSlabSize/1024                  3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ±  0%      29.00 ±  3%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array        52.00 ±  2%      53.00 ±  8%       ~ (p=0.314 n=6)
LargeBlockDecode/generic_array      100.0k ±  0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                100.8k ±  0%     100.8k ±  0%       ~ (p=0.167 n=6)
UnionConverterEncoderBuild/2         201.5 ±  0%      201.5 ±  0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
geomean                                          ²                 +0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.510M ± 0%       1.509M ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 2%       103.7k ± 2%       ~ (p=0.589 n=6)
ZstdEncodeDecodeHighEntropyLong       67.27k ± 1%       67.40k ± 2%       ~ (p=1.000 n=6)
geomean                               219.3k            219.3k       -0.00%

                                │   base.txt   │              head.txt               │
                                │     B/op     │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 46%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    31.04Ki ± 6%   30.17Ki ± 19%       ~ (p=0.294 n=6)
ZstdEncodeDecodeHighEntropyLong   35.33Ki ± 2%   34.82Ki ±  5%       ~ (p=0.180 n=6)
geomean                           51.26Ki        50.53Ki        -1.41%

                                │  base.txt  │              head.txt               │
                                │ allocs/op  │  allocs/op   vs base                │
DeflateEncode                     4.000 ± 0%   4.000 ± 25%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ±  0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ±  0%       ~ (p=1.000 n=6) ¹
geomean                           2.884        2.884        +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.2k ± 0%       853.0k ± 0%  -0.03% (p=0.004 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.669 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.180 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Sum/LittleEndian       53.34k ± 0%       53.35k ± 0%       ~ (p=0.818 n=6)
geomean                70.44k            70.45k       +0.01%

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
