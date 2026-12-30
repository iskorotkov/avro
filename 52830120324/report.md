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
ArrayEncode_Int32_1B/n=10               1.659k ± 1%       1.669k ± 2%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=100              3.273k ± 0%       3.265k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=1000             21.88k ± 0%       21.90k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_2B/n=10               1.736k ± 1%       1.731k ± 1%       ~ (p=0.699 n=6)
ArrayEncode_Int32_2B/n=100              3.924k ± 0%       3.924k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=1000             28.36k ± 0%       28.37k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=10             2.053k ± 1%       2.046k ± 1%       ~ (p=0.132 n=6)
ArrayEncode_Int32_Wide/n=100            7.037k ± 0%       7.040k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int32_Wide/n=1000           59.34k ± 1%       59.48k ± 0%       ~ (p=0.093 n=6)
ArrayEncode_Int64_1B/n=10               1.685k ± 5%       1.679k ± 4%       ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=100              3.268k ± 0%       3.265k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_1B/n=1000             21.89k ± 0%       21.87k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_2B/n=10               1.729k ± 1%       1.730k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=100              3.928k ± 0%       3.928k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_2B/n=1000             28.36k ± 0%       28.34k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int64_Wide/n=10             2.495k ± 1%       2.486k ± 1%       ~ (p=0.258 n=6)
ArrayEncode_Int64_Wide/n=100            11.25k ± 0%       11.25k ± 0%       ~ (p=0.985 n=6)
ArrayEncode_Int64_Wide/n=1000           101.0k ± 0%       101.2k ± 0%  +0.18% (p=0.002 n=6)
ArrayDecode_Int32_1B/n=10               3.083k ± 2%       3.120k ± 2%       ~ (p=0.132 n=6)
ArrayDecode_Int32_1B/n=100              5.535k ± 0%       5.544k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=1000             35.04k ± 1%       35.10k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=10               3.178k ± 1%       3.170k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int32_2B/n=100              8.550k ± 0%       8.517k ± 0%       ~ (p=0.030 n=6)
ArrayDecode_Int32_2B/n=1000             70.79k ± 1%       70.77k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_Wide/n=10             3.446k ± 1%       3.453k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=100            12.10k ± 0%       12.10k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int32_Wide/n=1000           111.4k ± 0%       111.2k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=10               2.925k ± 1%       2.922k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100              5.507k ± 0%       5.514k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=1000             34.66k ± 0%       34.56k ± 0%       ~ (p=0.026 n=6)
ArrayDecode_Int64_2B/n=10               3.349k ± 1%       3.336k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_2B/n=100              8.713k ± 0%       8.725k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_2B/n=1000             73.35k ± 0%       73.21k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int64_Wide/n=10             4.287k ± 1%       4.287k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=100            20.61k ± 0%       20.64k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int64_Wide/n=1000           196.5k ± 1%       196.4k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Float32/n=10                2.646k ± 1%       2.653k ± 1%       ~ (p=0.667 n=6)
ArrayDecode_Float32/n=100               4.478k ± 1%       4.470k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=1000              26.34k ± 1%       26.40k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=10                2.724k ± 1%       2.754k ± 1%       ~ (p=0.026 n=6)
ArrayDecode_Float64/n=100               4.818k ± 1%       4.811k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Float64/n=1000              29.00k ± 1%       29.05k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Bool/n=10                   2.924k ± 2%       2.930k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                  6.837k ± 0%       6.841k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                 48.74k ± 0%       48.91k ± 0%       ~ (p=0.024 n=6)
ArrayDecode_String/n=10                 4.656k ± 1%       4.638k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_String/n=100                20.17k ± 0%       20.16k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_String/n=1000               183.0k ± 1%       183.1k ± 0%       ~ (p=0.818 n=6)
EmbeddedValDecode                       1.343k ± 1%       1.346k ± 2%       ~ (p=0.290 n=6)
EmbeddedPtrDecode                       1.349k ± 2%       1.363k ± 1%       ~ (p=0.216 n=6)
EmbeddedValEncode                       1.289k ± 4%       1.276k ± 3%       ~ (p=0.937 n=6)
EmbeddedPtrEncode                       1.243k ± 1%       1.235k ± 0%       ~ (p=0.472 n=6)
EnumArrayTextMarshalerEncode/10         5.063k ± 1%       5.071k ± 2%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/100        36.89k ± 0%       36.89k ± 0%       ~ (p=0.589 n=6)
EnumArrayTextMarshalerEncode/1000       358.4k ± 0%       359.3k ± 0%       ~ (p=0.132 n=6)
EnumEncode/symbols=3/index=0            1.202k ± 4%       1.197k ± 7%       ~ (p=0.818 n=6)
EnumEncode/symbols=3/index=2            1.213k ± 4%       1.240k ± 3%       ~ (p=0.240 n=6)
EnumEncode/symbols=100/index=0          1.145k ± 3%       1.142k ± 4%       ~ (p=0.699 n=6)
EnumEncode/symbols=100/index=99         5.398k ± 0%       5.408k ± 0%       ~ (p=0.394 n=6)
MapTextUnmarshalerDecode/10             19.85k ± 2%       19.84k ± 2%       ~ (p=0.818 n=6)
MapTextUnmarshalerDecode/100            174.1k ± 1%       173.5k ± 1%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/1000           2.160M ± 3%       2.139M ± 3%       ~ (p=0.937 n=6)
MapTextMarshalerEncode/10               9.351k ± 1%       9.332k ± 1%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/100              69.11k ± 0%       69.16k ± 0%       ~ (p=0.485 n=6)
MapTextMarshalerEncode/1000             757.6k ± 0%       757.5k ± 0%       ~ (p=0.818 n=6)
MapTimeKeyEncode/10                     11.94k ± 1%       12.07k ± 1%  +1.09% (p=0.009 n=6)
MapTimeKeyEncode/100                    94.81k ± 0%       94.70k ± 0%       ~ (p=0.180 n=6)
MapTimeKeyEncode/1000                   945.5k ± 0%       946.2k ± 0%       ~ (p=0.589 n=6)
SuperheroDecode                         3.934k ± 1%       3.954k ± 1%       ~ (p=0.485 n=6)
SuperheroEncode                         3.248k ± 1%       3.240k ± 1%       ~ (p=0.420 n=6)
PartialSuperheroDecode                  1.711k ± 1%       1.700k ± 3%       ~ (p=0.974 n=6)
SuperheroGenericDecode                  41.27k ± 3%       42.47k ± 3%       ~ (p=0.065 n=6)
SuperheroReadNext                       15.41k ± 4%       15.31k ± 1%       ~ (p=0.310 n=6)
SuperheroGenericEncode                  5.085k ± 1%       5.106k ± 1%       ~ (p=0.699 n=6)
SuperheroWriteFlush                     2.847k ± 1%       2.827k ± 1%       ~ (p=0.180 n=6)
MapDecode/n=10                          41.77k ± 1%       41.85k ± 0%       ~ (p=0.310 n=6)
MapDecode/n=50                          182.2k ± 1%       182.1k ± 1%       ~ (p=1.000 n=6)
MapDecode/n=200                         810.9k ± 1%       809.9k ± 1%       ~ (p=0.589 n=6)
MapGenericDecode/n=10                   124.9k ± 2%       126.1k ± 2%       ~ (p=0.699 n=6)
MapGenericDecode/n=50                   570.2k ± 1%       567.9k ± 2%       ~ (p=0.485 n=6)
MapGenericDecode/n=200                  2.333M ± 1%       2.342M ± 2%       ~ (p=0.818 n=6)
DecodeSlabSize/128                      70.00k ± 0%       69.78k ± 1%       ~ (p=0.394 n=6)
DecodeSlabSize/512                      65.62k ± 1%       65.72k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/1024                     65.21k ± 0%       65.05k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/4096                     64.71k ± 0%       64.66k ± 1%       ~ (p=0.699 n=6)
EncodeWriteBufSize/128                  49.81k ± 0%       49.83k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/512                  49.46k ± 0%       49.45k ± 0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024                 49.44k ± 0%       49.45k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/4096                 49.40k ± 0%       49.42k ± 0%       ~ (p=0.240 n=6)
DecodeReadBufSize/128                   77.35k ± 0%       77.59k ± 1%  +0.31% (p=0.004 n=6)
DecodeReadBufSize/512                   69.80k ± 1%       69.43k ± 0%       ~ (p=0.132 n=6)
DecodeReadBufSize/1024                  68.13k ± 1%       68.17k ± 1%       ~ (p=0.937 n=6)
DecodeReadBufSize/4096                  68.04k ± 0%       67.89k ± 0%       ~ (p=0.485 n=6)
NullableUnionPtrDecode                   980.5 ± 4%        992.4 ± 2%       ~ (p=0.582 n=6)
NullableUnionSliceDecode                1.109k ± 2%       1.132k ± 2%       ~ (p=0.167 n=6)
SkipUnionRecordDecode                   1.626k ± 2%       1.626k ± 1%       ~ (p=0.732 n=6)
SkipRecursiveUnionDecode                5.215k ± 1%       5.193k ± 0%       ~ (p=0.420 n=6)
RecursiveRecordDecode                   75.15k ± 1%       75.62k ± 1%       ~ (p=0.394 n=6)
RecursiveReadNext                       2.551M ± 5%       2.449M ± 6%       ~ (p=0.180 n=6)
LargeBlockDecode/long_array             2.599M ± 0%       2.596M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.485 n=6)
LargeBlockDecode/generic_array          83.35M ± 0%       83.34M ± 1%       ~ (p=1.000 n=6)
LargeBlockDecode/map                    85.71M ± 0%       85.80M ± 0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2            85.35k ± 1%       84.82k ± 2%       ~ (p=0.699 n=6)
UnionConverterEncoderBuild/32           85.43k ± 2%       85.22k ± 4%       ~ (p=1.000 n=6)
geomean                                 22.46k            22.47k       +0.03%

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
ArrayDecode_Int32_2B/n=1000           861.0 ±  0%       860.0 ±  0%       ~ (p=0.249 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         878.0 ±  0%       878.0 ±  0%       ~ (p=0.623 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           863.5 ±  1%       864.5 ±  0%       ~ (p=0.600 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           917.0 ±  0%       918.5 ±  0%       ~ (p=0.457 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.5 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000       1.012Ki ±  0%     1.013Ki ±  1%       ~ (p=0.632 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            835.0 ±  0%       834.0 ±  0%       ~ (p=0.288 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            865.0 ±  0%       866.0 ±  0%       ~ (p=0.394 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000           9.594Ki ±  0%     9.603Ki ±  0%       ~ (p=0.470 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  1%       73.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.360Ki ±  0%     4.361Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10           645.5 ±  0%       645.5 ±  0%       ~ (p=0.729 n=6)
MapTextUnmarshalerDecode/100        4.889Ki ±  0%     4.894Ki ±  0%       ~ (p=0.221 n=6)
MapTextUnmarshalerDecode/1000       96.79Ki ±  0%     96.80Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.69Ki ±  1%     15.69Ki ±  4%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.526 n=6)
MapTimeKeyEncode/1000               32.11Ki ±  2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                       51.00 ±  2%       51.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.500 ±  5%      10.000 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode              2.018Ki ±  0%     2.021Ki ±  0%       ~ (p=0.039 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.738Ki ±  0%     2.739Ki ±  0%       ~ (p=0.790 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.972 n=6)
MapDecode/n=200                     54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10               7.769Ki ±  0%     7.768Ki ±  0%       ~ (p=0.426 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.149 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                  3.183Ki ±  0%     3.183Ki ±  0%       ~ (p=0.472 n=6)
DecodeSlabSize/512                  2.684Ki ±  0%     2.685Ki ±  0%       ~ (p=0.801 n=6)
DecodeSlabSize/1024                 2.615Ki ±  0%     2.617Ki ±  0%       ~ (p=0.721 n=6)
DecodeSlabSize/4096                 2.618Ki ±  0%     2.617Ki ±  0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/128                69.00 ±  4%       70.00 ±  7%       ~ (p=0.667 n=6)
EncodeWriteBufSize/512                54.50 ±  6%       55.00 ±  4%       ~ (p=0.299 n=6)
EncodeWriteBufSize/1024               51.00 ±  4%       53.00 ±  6%       ~ (p=0.242 n=6)
EncodeWriteBufSize/4096               13.00 ±  8%       14.00 ±  7%       ~ (p=0.405 n=6)
DecodeReadBufSize/128               4.134Ki ±  0%     4.135Ki ±  0%       ~ (p=0.297 n=6)
DecodeReadBufSize/512               3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024              4.370Ki ±  0%     4.371Ki ±  0%       ~ (p=0.468 n=6)
DecodeReadBufSize/4096              7.339Ki ±  0%     7.340Ki ±  0%       ~ (p=0.374 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.500 ± 20%       2.500 ± 20%       ~ (p=1.000 n=6)
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.448 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  1%       ~ (p=0.203 n=6)
UnionConverterEncoderBuild/2        8.027Ki ±  0%     8.040Ki ±  0%       ~ (p=0.669 n=6)
UnionConverterEncoderBuild/32       8.116Ki ±  1%     8.113Ki ±  1%       ~ (p=0.368 n=6)
geomean                                           ²                  +0.19%               ²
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
DecodeSlabSize/128                   26.00 ± 4%      26.00 ± 4%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array        52.50 ± 3%      52.50 ± 1%       ~ (p=1.000 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ± 0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ± 0%       ~ (p=0.203 n=6)
UnionConverterEncoderBuild/2         201.0 ± 0%      201.5 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.508M ± 1%       1.509M ± 2%       ~ (p=0.818 n=6)
ZstdEncodeDecodeLowEntropyLong        103.9k ± 2%       103.9k ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeHighEntropyLong       67.49k ± 2%       67.19k ± 1%       ~ (p=0.240 n=6)
geomean                               219.5k            219.2k       -0.13%

                                │   base.txt    │              head.txt              │
                                │     B/op      │     B/op      vs base              │
DeflateEncode                     122.8Ki ± 37%   122.8Ki ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    31.06Ki ±  8%   30.65Ki ± 3%       ~ (p=0.615 n=6)
ZstdEncodeDecodeHighEntropyLong   35.06Ki ±  3%   35.24Ki ± 2%       ~ (p=0.974 n=6)
geomean                           51.14Ki         51.00Ki       -0.27%

                                │  base.txt   │              head.txt              │
                                │  allocs/op  │ allocs/op   vs base                │
DeflateEncode                     4.000 ± 25%   4.000 ± 0%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong    2.000 ±  0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ±  0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.884         2.884       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=1.000 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.459 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.732 n=6)
Sum/LittleEndian       53.36k ± 0%       53.35k ± 0%       ~ (p=0.589 n=6)
geomean                70.45k            70.45k       -0.00%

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
EncodeSmall              1.028k ± 0%       1.028k ± 3%       ~ (p=0.485 n=6)
EncodeRecord             1.298k ± 7%       1.294k ± 1%       ~ (p=0.197 n=6)
AppendEncodeSmall         860.6 ± 6%        860.6 ± 0%       ~ (p=0.671 n=6)
AppendEncodeRecord       1.105k ± 4%       1.105k ± 0%       ~ (p=0.738 n=6)
geomean                  1.061k            1.061k       -0.07%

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
