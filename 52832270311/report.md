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
ArrayEncode_Int32_1B/n=10               1.674k ± 0%       1.663k ± 2%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=100              3.266k ± 1%       3.276k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_1B/n=1000             21.88k ± 0%       21.95k ± 0%       ~ (p=0.026 n=6)
ArrayEncode_Int32_2B/n=10               1.727k ± 1%       1.729k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int32_2B/n=100              3.926k ± 0%       3.920k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_2B/n=1000             28.36k ± 0%       28.35k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int32_Wide/n=10             2.049k ± 1%       2.057k ± 1%       ~ (p=0.589 n=6)
ArrayEncode_Int32_Wide/n=100            7.039k ± 0%       7.050k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=1000           59.47k ± 0%       59.41k ± 0%       ~ (p=0.699 n=6)
ArrayEncode_Int64_1B/n=10               1.670k ± 3%       1.701k ± 1%       ~ (p=0.132 n=6)
ArrayEncode_Int64_1B/n=100              3.269k ± 0%       3.270k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=1000             21.90k ± 0%       21.91k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_2B/n=10               1.727k ± 0%       1.727k ± 1%       ~ (p=1.000 n=6)
ArrayEncode_Int64_2B/n=100              3.919k ± 0%       3.918k ± 0%       ~ (p=0.965 n=6)
ArrayEncode_Int64_2B/n=1000             28.36k ± 0%       28.36k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=10             2.489k ± 1%       2.490k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100            11.24k ± 0%       11.24k ± 0%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.1k ± 0%       ~ (p=0.589 n=6)
ArrayDecode_Int32_1B/n=10               3.104k ± 1%       3.151k ± 3%       ~ (p=0.240 n=6)
ArrayDecode_Int32_1B/n=100              5.527k ± 1%       5.515k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=1000             35.17k ± 0%       35.15k ± 0%       ~ (p=0.310 n=6)
ArrayDecode_Int32_2B/n=10               3.176k ± 0%       3.179k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=100              8.528k ± 0%       8.526k ± 0%       ~ (p=0.729 n=6)
ArrayDecode_Int32_2B/n=1000             70.76k ± 0%       71.05k ± 0%  +0.41% (p=0.009 n=6)
ArrayDecode_Int32_Wide/n=10             3.453k ± 0%       3.446k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Int32_Wide/n=100            12.10k ± 0%       12.13k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_Int32_Wide/n=1000           111.0k ± 0%       111.1k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=10               2.919k ± 1%       2.906k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_1B/n=100              5.518k ± 1%       5.528k ± 1%       ~ (p=0.240 n=6)
ArrayDecode_Int64_1B/n=1000             34.54k ± 0%       34.58k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=10               3.340k ± 1%       3.349k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=100              8.716k ± 1%       8.720k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_2B/n=1000             73.35k ± 1%       73.36k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int64_Wide/n=10             4.288k ± 0%       4.292k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Int64_Wide/n=100            20.64k ± 0%       20.62k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000           196.4k ± 0%       195.9k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Float32/n=10                2.641k ± 2%       2.633k ± 1%       ~ (p=0.457 n=6)
ArrayDecode_Float32/n=100               4.483k ± 2%       4.454k ± 1%       ~ (p=0.065 n=6)
ArrayDecode_Float32/n=1000              26.39k ± 0%       26.40k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Float64/n=10                2.740k ± 0%       2.732k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_Float64/n=100               4.814k ± 1%       4.809k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=1000              29.01k ± 0%       29.01k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=10                   2.921k ± 1%       2.918k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=100                  6.833k ± 1%       6.838k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                 48.92k ± 1%       48.87k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_String/n=10                 4.651k ± 2%       4.643k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_String/n=100                20.12k ± 1%       20.15k ± 0%       ~ (p=0.485 n=6)
ArrayDecode_String/n=1000               182.9k ± 1%       183.6k ± 0%       ~ (p=0.180 n=6)
EmbeddedValDecode                       1.353k ± 1%       1.343k ± 0%       ~ (p=0.485 n=6)
EmbeddedPtrDecode                       1.352k ± 2%       1.353k ± 1%       ~ (p=0.669 n=6)
EmbeddedValEncode                       1.260k ± 3%       1.288k ± 4%       ~ (p=0.394 n=6)
EmbeddedPtrEncode                       1.234k ± 2%       1.233k ± 2%       ~ (p=0.673 n=6)
EnumArrayTextMarshalerEncode/10         5.053k ± 1%       5.046k ± 2%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/100        36.90k ± 0%       36.92k ± 0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000       358.2k ± 0%       358.4k ± 0%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=0            1.157k ± 6%       1.153k ± 4%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=2            1.236k ± 4%       1.211k ± 6%       ~ (p=0.485 n=6)
EnumEncode/symbols=100/index=0          1.148k ± 1%       1.137k ± 2%       ~ (p=0.509 n=6)
EnumEncode/symbols=100/index=99         5.395k ± 0%       5.409k ± 1%       ~ (p=0.310 n=6)
MapTextUnmarshalerDecode/10             19.68k ± 1%       19.73k ± 1%       ~ (p=0.699 n=6)
MapTextUnmarshalerDecode/100            172.6k ± 4%       173.6k ± 4%       ~ (p=0.093 n=6)
MapTextUnmarshalerDecode/1000           2.101M ± 4%       2.160M ± 3%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/10               9.346k ± 1%       9.339k ± 2%       ~ (p=0.699 n=6)
MapTextMarshalerEncode/100              69.10k ± 1%       69.01k ± 1%       ~ (p=0.589 n=6)
MapTextMarshalerEncode/1000             755.7k ± 1%       755.0k ± 0%       ~ (p=0.310 n=6)
MapTimeKeyEncode/10                     11.92k ± 1%       12.00k ± 1%       ~ (p=0.093 n=6)
MapTimeKeyEncode/100                    94.76k ± 0%       94.77k ± 0%       ~ (p=0.937 n=6)
MapTimeKeyEncode/1000                   944.9k ± 0%       945.5k ± 0%       ~ (p=0.589 n=6)
SuperheroDecode                         3.932k ± 0%       3.924k ± 1%       ~ (p=0.485 n=6)
SuperheroEncode                         3.264k ± 1%       3.254k ± 0%       ~ (p=0.394 n=6)
PartialSuperheroDecode                  1.688k ± 2%       1.710k ± 1%       ~ (p=0.455 n=6)
SuperheroGenericDecode                  41.43k ± 2%       41.38k ± 1%       ~ (p=0.699 n=6)
SuperheroReadNext                       15.24k ± 2%       15.47k ± 3%       ~ (p=0.240 n=6)
SuperheroGenericEncode                  5.107k ± 3%       5.047k ± 3%       ~ (p=0.180 n=6)
SuperheroWriteFlush                     2.844k ± 1%       2.845k ± 1%       ~ (p=0.699 n=6)
MapDecode/n=10                          41.68k ± 1%       41.77k ± 1%       ~ (p=0.240 n=6)
MapDecode/n=50                          180.9k ± 1%       181.1k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=200                         810.3k ± 0%       810.9k ± 1%       ~ (p=0.394 n=6)
MapGenericDecode/n=10                   124.2k ± 2%       125.4k ± 2%       ~ (p=0.589 n=6)
MapGenericDecode/n=50                   568.1k ± 1%       570.8k ± 2%       ~ (p=0.240 n=6)
MapGenericDecode/n=200                  2.343M ± 1%       2.346M ± 1%       ~ (p=0.818 n=6)
DecodeSlabSize/128                      70.03k ± 0%       69.82k ± 1%       ~ (p=0.310 n=6)
DecodeSlabSize/512                      65.47k ± 0%       65.58k ± 0%       ~ (p=0.394 n=6)
DecodeSlabSize/1024                     65.09k ± 0%       65.07k ± 0%       ~ (p=0.699 n=6)
DecodeSlabSize/4096                     64.58k ± 0%       64.71k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/128                  49.73k ± 0%       49.84k ± 0%       ~ (p=0.394 n=6)
EncodeWriteBufSize/512                  49.42k ± 0%       49.43k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/1024                 49.41k ± 0%       49.40k ± 0%       ~ (p=0.699 n=6)
EncodeWriteBufSize/4096                 49.40k ± 0%       49.39k ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                   77.53k ± 0%       77.47k ± 0%       ~ (p=0.818 n=6)
DecodeReadBufSize/512                   69.41k ± 0%       69.57k ± 0%       ~ (p=0.065 n=6)
DecodeReadBufSize/1024                  68.24k ± 1%       68.25k ± 0%       ~ (p=0.818 n=6)
DecodeReadBufSize/4096                  67.92k ± 1%       68.05k ± 1%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                   992.0 ± 2%        980.2 ± 1%       ~ (p=0.288 n=6)
NullableUnionSliceDecode                1.117k ± 1%       1.133k ± 2%       ~ (p=0.169 n=6)
SkipUnionRecordDecode                   1.626k ± 1%       1.638k ± 1%       ~ (p=0.115 n=6)
SkipRecursiveUnionDecode                5.213k ± 0%       5.215k ± 0%       ~ (p=0.082 n=6)
RecursiveRecordDecode                   75.68k ± 1%       75.25k ± 2%       ~ (p=0.589 n=6)
RecursiveReadNext                       2.474M ± 9%       2.480M ± 3%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array             2.597M ± 0%       2.598M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.937 n=6)
LargeBlockDecode/generic_array          83.37M ± 1%       83.39M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/map                    85.72M ± 0%       85.69M ± 0%       ~ (p=0.818 n=6)
UnionConverterEncoderBuild/2            85.30k ± 1%       84.65k ± 2%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32           85.69k ± 3%       84.58k ± 4%       ~ (p=0.310 n=6)
geomean                                 22.43k            22.45k       +0.07%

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
ArrayDecode_Int32_1B/n=1000           835.0 ±  0%       835.0 ±  0%       ~ (p=0.727 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           857.0 ±  1%       857.5 ±  0%       ~ (p=0.604 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         874.0 ±  1%       873.5 ±  0%       ~ (p=0.242 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           862.0 ±  1%       861.0 ±  0%       ~ (p=0.045 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           915.0 ±  1%       911.0 ±  1%       ~ (p=0.606 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000       1.006Ki ±  1%     1.003Ki ±  1%       ~ (p=1.000 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            833.0 ±  0%       834.0 ±  0%       ~ (p=0.177 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            861.5 ±  0%       863.0 ±  0%       ~ (p=0.188 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               820.0 ±  0%       819.5 ±  0%       ~ (p=0.675 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000           9.567Ki ±  1%     9.563Ki ±  0%       ~ (p=0.459 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       73.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.358Ki ±  0%     4.355Ki ±  0%       ~ (p=0.727 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10           646.0 ±  0%       645.0 ±  0%       ~ (p=0.216 n=6)
MapTextUnmarshalerDecode/100        4.884Ki ±  0%     4.892Ki ±  0%       ~ (p=0.253 n=6)
MapTextUnmarshalerDecode/1000       96.79Ki ±  0%     96.80Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.48Ki ± 12%     15.48Ki ±  1%       ~ (p=0.766 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.507Ki ±  0%     2.507Ki ±  0%       ~ (p=0.848 n=6)
MapTimeKeyEncode/1000               31.54Ki ±  2%     31.54Ki ±  0%       ~ (p=0.455 n=6)
SuperheroDecode                       51.00 ±  0%       51.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                       113.0 ±  1%       113.0 ±  0%       ~ (p=1.000 n=6)
PartialSuperheroDecode                9.500 ±  5%      10.000 ± 10%       ~ (p=1.000 n=6)
SuperheroGenericDecode              2.017Ki ±  0%     2.018Ki ±  0%       ~ (p=0.455 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=1.000 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.737Ki ±  0%     2.739Ki ±  0%       ~ (p=0.394 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.677 n=6)
MapDecode/n=200                     54.63Ki ±  0%     54.62Ki ±  0%       ~ (p=0.924 n=6)
MapGenericDecode/n=10               7.766Ki ±  0%     7.769Ki ±  0%       ~ (p=0.104 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=200              149.6Ki ±  0%     149.5Ki ±  0%       ~ (p=0.221 n=6)
DecodeSlabSize/128                  3.180Ki ±  0%     3.181Ki ±  0%       ~ (p=0.879 n=6)
DecodeSlabSize/512                  2.679Ki ±  0%     2.679Ki ±  0%       ~ (p=0.968 n=6)
DecodeSlabSize/1024                 2.612Ki ±  0%     2.616Ki ±  0%       ~ (p=0.056 n=6)
DecodeSlabSize/4096                 2.616Ki ±  0%     2.616Ki ±  0%       ~ (p=0.970 n=6)
EncodeWriteBufSize/128                62.00 ±  8%       64.50 ± 10%       ~ (p=0.128 n=6)
EncodeWriteBufSize/512                50.00 ±  8%       50.00 ±  4%       ~ (p=1.000 n=6)
EncodeWriteBufSize/1024               48.00 ±  2%       48.00 ±  2%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096               12.50 ±  4%       13.00 ±  8%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.129Ki ±  0%     4.130Ki ±  0%       ~ (p=0.045 n=6)
DecodeReadBufSize/512               3.961Ki ±  0%     3.961Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/1024              4.368Ki ±  0%     4.367Ki ±  0%       ~ (p=0.385 n=6)
DecodeReadBufSize/4096              7.337Ki ±  0%     7.336Ki ±  0%       ~ (p=0.714 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ± 50%       2.000 ±  0%       ~ (p=1.000 n=6)
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.645 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.913 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.913 n=6)
UnionConverterEncoderBuild/2        8.042Ki ±  1%     8.041Ki ±  1%       ~ (p=0.937 n=6)
UnionConverterEncoderBuild/32       8.127Ki ±  0%     8.122Ki ±  1%       ~ (p=0.485 n=6)
geomean                                           ²                  +0.12%               ²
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
MapTextMarshalerEncode/1000         1.004k ± 0%     1.004k ± 0%       ~ (p=1.000 n=6)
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
DecodeSlabSize/128                   25.50 ± 2%      25.00 ± 4%       ~ (p=1.000 n=6)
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
LargeBlockDecode/record_array        51.50 ± 3%      52.00 ± 2%       ~ (p=0.913 n=6)
LargeBlockDecode/generic_array      100.0k ± 0%     100.0k ± 0%       ~ (p=0.567 n=6)
LargeBlockDecode/map                100.8k ± 0%     100.8k ± 0%       ~ (p=0.913 n=6)
UnionConverterEncoderBuild/2         201.5 ± 0%      201.5 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        202.0 ± 0%      202.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                -0.01%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.507M ± 2%       1.504M ± 1%       ~ (p=1.000 n=6)
ZstdEncodeDecodeLowEntropyLong        104.3k ± 1%       103.2k ± 2%       ~ (p=0.180 n=6)
ZstdEncodeDecodeHighEntropyLong       67.10k ± 2%       67.33k ± 1%       ~ (p=0.589 n=6)
geomean                               219.3k            218.6k       -0.30%

                                │   base.txt    │              head.txt               │
                                │     B/op      │     B/op       vs base              │
DeflateEncode                     122.8Ki ± 15%   122.8Ki ± 12%       ~ (p=0.545 n=6)
ZstdEncodeDecodeLowEntropyLong    30.70Ki ± 11%   30.25Ki ±  3%       ~ (p=0.855 n=6)
ZstdEncodeDecodeHighEntropyLong   34.92Ki ±  2%   35.03Ki ±  2%       ~ (p=0.513 n=6)
geomean                           50.88Ki         50.68Ki        -0.38%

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
Crc64/64KB             853.0k ± 0%       853.0k ± 0%       ~ (p=0.485 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.240 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.011 n=6)
Sum/BigEndian          53.36k ± 0%       53.35k ± 0%       ~ (p=0.418 n=6)
Sum/LittleEndian       53.35k ± 0%       53.35k ± 0%       ~ (p=0.589 n=6)
geomean                70.45k            70.44k       -0.00%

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
EncodeSmall              1.026k ± 0%       1.027k ± 0%       ~ (p=0.110 n=6)
EncodeRecord             1.290k ± 2%       1.298k ± 4%       ~ (p=0.310 n=6)
AppendEncodeSmall         860.5 ± 3%        860.2 ± 0%       ~ (p=0.145 n=6)
AppendEncodeRecord       1.105k ± 2%       1.106k ± 0%       ~ (p=0.515 n=6)
geomean                  1.059k            1.061k       +0.19%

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
