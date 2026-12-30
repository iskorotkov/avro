## Benchmark report

**Changes over 3%: 1 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `EnumEncode/symbols=100/index=0` | instructions/op | +3.04% |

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
ArrayEncode_Int32_1B/n=10               1.674k ± 1%       1.661k ± 2%       ~ (p=0.485 n=6)
ArrayEncode_Int32_1B/n=100              3.271k ± 0%       3.276k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_1B/n=1000             21.87k ± 0%       21.87k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=10               1.738k ± 1%       1.739k ± 1%       ~ (p=0.485 n=6)
ArrayEncode_Int32_2B/n=100              3.926k ± 0%       3.926k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=1000             28.35k ± 0%       28.39k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int32_Wide/n=10             2.049k ± 1%       2.060k ± 1%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=100            7.037k ± 0%       7.041k ± 0%       ~ (p=0.240 n=6)
ArrayEncode_Int32_Wide/n=1000           59.43k ± 0%       59.46k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=10               1.683k ± 2%       1.688k ± 5%       ~ (p=0.589 n=6)
ArrayEncode_Int64_1B/n=100              3.262k ± 1%       3.263k ± 3%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=1000             21.87k ± 0%       21.92k ± 0%  +0.25% (p=0.004 n=6)
ArrayEncode_Int64_2B/n=10               1.727k ± 2%       1.737k ± 1%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=100              3.923k ± 1%       3.923k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=1000             28.36k ± 0%       28.35k ± 0%       ~ (p=0.485 n=6)
ArrayEncode_Int64_Wide/n=10             2.493k ± 1%       2.501k ± 1%       ~ (p=0.937 n=6)
ArrayEncode_Int64_Wide/n=100            11.25k ± 0%       11.25k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.1k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int32_1B/n=10               3.099k ± 2%       3.082k ± 2%       ~ (p=0.310 n=6)
ArrayDecode_Int32_1B/n=100              5.524k ± 1%       5.531k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int32_1B/n=1000             35.18k ± 1%       35.17k ± 0%       ~ (p=0.619 n=6)
ArrayDecode_Int32_2B/n=10               3.199k ± 1%       3.178k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Int32_2B/n=100              8.556k ± 1%       8.554k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Int32_2B/n=1000             70.99k ± 1%       70.90k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10             3.455k ± 1%       3.461k ± 1%       ~ (p=0.310 n=6)
ArrayDecode_Int32_Wide/n=100            12.10k ± 0%       12.12k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int32_Wide/n=1000           111.1k ± 0%       111.2k ± 0%       ~ (p=0.818 n=6)
ArrayDecode_Int64_1B/n=10               2.928k ± 2%       2.924k ± 1%       ~ (p=0.461 n=6)
ArrayDecode_Int64_1B/n=100              5.524k ± 1%       5.518k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_1B/n=1000             34.52k ± 0%       34.61k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Int64_2B/n=10               3.349k ± 1%       3.327k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Int64_2B/n=100              8.706k ± 1%       8.720k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=1000             73.35k ± 1%       73.23k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=10             4.311k ± 1%       4.312k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Int64_Wide/n=100            20.60k ± 0%       20.60k ± 0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000           196.3k ± 0%       196.3k ± 0%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=10                2.639k ± 1%       2.642k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float32/n=100               4.474k ± 1%       4.451k ± 1%       ~ (p=0.394 n=6)
ArrayDecode_Float32/n=1000              26.29k ± 1%       26.38k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_Float64/n=10                2.737k ± 1%       2.743k ± 1%       ~ (p=0.485 n=6)
ArrayDecode_Float64/n=100               4.805k ± 1%       4.819k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Float64/n=1000              28.94k ± 0%       29.01k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Bool/n=10                   2.906k ± 1%       2.923k ± 1%       ~ (p=0.180 n=6)
ArrayDecode_Bool/n=100                  6.834k ± 1%       6.831k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_Bool/n=1000                 48.62k ± 1%       48.93k ± 1%       ~ (p=0.093 n=6)
ArrayDecode_String/n=10                 4.666k ± 1%       4.643k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_String/n=100                20.12k ± 1%       20.12k ± 1%       ~ (p=0.589 n=6)
ArrayDecode_String/n=1000               183.0k ± 1%       182.8k ± 0%       ~ (p=0.818 n=6)
EmbeddedValDecode                       1.343k ± 2%       1.349k ± 1%       ~ (p=0.310 n=6)
EmbeddedPtrDecode                       1.353k ± 1%       1.350k ± 2%       ~ (p=0.937 n=6)
EmbeddedValEncode                       1.310k ± 6%       1.240k ± 9%       ~ (p=0.180 n=6)
EmbeddedPtrEncode                       1.257k ± 2%       1.235k ± 4%       ~ (p=0.190 n=6)
EnumArrayTextMarshalerEncode/10         5.036k ± 1%       5.044k ± 2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/100        36.87k ± 0%       36.91k ± 0%       ~ (p=0.193 n=6)
EnumArrayTextMarshalerEncode/1000       358.2k ± 0%       358.7k ± 0%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0            1.178k ± 5%       1.200k ± 7%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=2            1.232k ± 5%       1.233k ± 8%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=0          1.127k ± 2%       1.161k ± 8%  +3.04% (p=0.002 n=6)
EnumEncode/symbols=100/index=99         5.382k ± 1%       5.412k ± 1%       ~ (p=0.015 n=6)
MapTextUnmarshalerDecode/10             19.75k ± 1%       19.65k ± 4%       ~ (p=0.937 n=6)
MapTextUnmarshalerDecode/100            173.3k ± 2%       169.0k ± 3%       ~ (p=0.180 n=6)
MapTextUnmarshalerDecode/1000           2.102M ± 1%       2.088M ± 4%       ~ (p=0.818 n=6)
MapTextMarshalerEncode/10               9.324k ± 1%       9.298k ± 1%       ~ (p=0.310 n=6)
MapTextMarshalerEncode/100              69.08k ± 0%       69.01k ± 0%       ~ (p=0.143 n=6)
MapTextMarshalerEncode/1000             755.4k ± 0%       756.9k ± 1%       ~ (p=0.589 n=6)
MapTimeKeyEncode/10                     11.99k ± 1%       11.98k ± 1%       ~ (p=0.699 n=6)
MapTimeKeyEncode/100                    94.67k ± 0%       94.76k ± 0%       ~ (p=0.132 n=6)
MapTimeKeyEncode/1000                   945.4k ± 0%       945.6k ± 0%       ~ (p=0.818 n=6)
SuperheroDecode                         3.921k ± 1%       3.937k ± 0%       ~ (p=0.240 n=6)
SuperheroEncode                         3.261k ± 0%       3.261k ± 0%       ~ (p=0.937 n=6)
PartialSuperheroDecode                  1.711k ± 1%       1.702k ± 2%       ~ (p=0.981 n=6)
SuperheroGenericDecode                  41.53k ± 3%       41.25k ± 1%       ~ (p=0.699 n=6)
SuperheroReadNext                       15.53k ± 1%       15.31k ± 1%       ~ (p=0.026 n=6)
SuperheroGenericEncode                  5.093k ± 1%       5.049k ± 3%       ~ (p=0.310 n=6)
SuperheroWriteFlush                     2.852k ± 0%       2.841k ± 1%       ~ (p=0.310 n=6)
MapDecode/n=10                          41.79k ± 0%       41.65k ± 1%       ~ (p=1.000 n=6)
MapDecode/n=50                          182.1k ± 1%       182.6k ± 1%       ~ (p=0.589 n=6)
MapDecode/n=200                         813.2k ± 1%       812.0k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=10                   125.1k ± 1%       125.4k ± 1%       ~ (p=0.818 n=6)
MapGenericDecode/n=50                   568.6k ± 1%       568.9k ± 2%       ~ (p=1.000 n=6)
MapGenericDecode/n=200                  2.338M ± 1%       2.337M ± 2%       ~ (p=1.000 n=6)
DecodeSlabSize/128                      70.06k ± 1%       70.12k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                      65.57k ± 1%       65.69k ± 1%       ~ (p=0.310 n=6)
DecodeSlabSize/1024                     65.04k ± 1%       65.19k ± 1%       ~ (p=0.394 n=6)
DecodeSlabSize/4096                     64.83k ± 0%       64.76k ± 0%       ~ (p=0.589 n=6)
EncodeWriteBufSize/128                  49.81k ± 0%       49.74k ± 0%       ~ (p=1.000 n=6)
EncodeWriteBufSize/512                  49.43k ± 0%       49.42k ± 0%       ~ (p=0.310 n=6)
EncodeWriteBufSize/1024                 49.43k ± 0%       49.44k ± 0%       ~ (p=0.818 n=6)
EncodeWriteBufSize/4096                 49.40k ± 0%       49.41k ± 0%       ~ (p=0.699 n=6)
DecodeReadBufSize/128                   77.53k ± 0%       77.55k ± 0%       ~ (p=0.818 n=6)
DecodeReadBufSize/512                   69.54k ± 1%       69.76k ± 0%       ~ (p=0.180 n=6)
DecodeReadBufSize/1024                  68.15k ± 1%       68.12k ± 1%       ~ (p=0.699 n=6)
DecodeReadBufSize/4096                  67.84k ± 1%       67.97k ± 1%       ~ (p=0.485 n=6)
NullableUnionPtrDecode                   969.0 ± 3%        968.8 ± 2%       ~ (p=0.329 n=6)
NullableUnionSliceDecode                1.114k ± 2%       1.130k ± 2%       ~ (p=0.669 n=6)
SkipUnionRecordDecode                   1.638k ± 1%       1.637k ± 1%       ~ (p=0.723 n=6)
SkipRecursiveUnionDecode                5.215k ± 0%       5.215k ± 0%       ~ (p=0.558 n=6)
RecursiveRecordDecode                   75.61k ± 1%       75.38k ± 1%       ~ (p=0.589 n=6)
RecursiveReadNext                       2.543M ± 5%       2.569M ± 6%       ~ (p=0.937 n=6)
LargeBlockDecode/long_array             2.598M ± 0%       2.599M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/record_array           28.23M ± 0%       28.23M ± 0%       ~ (p=0.818 n=6)
LargeBlockDecode/generic_array          83.34M ± 0%       83.32M ± 0%       ~ (p=0.699 n=6)
LargeBlockDecode/map                    85.67M ± 0%       85.75M ± 0%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/2            84.19k ± 2%       85.33k ± 1%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32           84.63k ± 3%       85.18k ± 4%       ~ (p=0.485 n=6)
geomean                                 22.45k            22.45k       -0.02%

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
ArrayDecode_Int32_1B/n=1000           836.0 ±  0%       836.0 ±  0%       ~ (p=0.727 n=6)
ArrayDecode_Int32_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           861.0 ±  0%       860.0 ±  0%       ~ (p=0.210 n=6)
ArrayDecode_Int32_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         878.0 ±  0%       877.5 ±  0%       ~ (p=0.716 n=6)
ArrayDecode_Int64_1B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           864.5 ±  0%       864.5 ±  0%       ~ (p=0.773 n=6)
ArrayDecode_Int64_2B/n=10             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           918.0 ±  0%       915.5 ±  0%       ~ (p=0.327 n=6)
ArrayDecode_Int64_Wide/n=10           808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          809.0 ±  0%       809.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000       1.012Ki ±  3%     1.011Ki ±  3%       ~ (p=0.736 n=6)
ArrayDecode_Float32/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            834.0 ±  0%       834.0 ±  0%       ~ (p=0.636 n=6)
ArrayDecode_Float64/n=10              808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            865.0 ±  1%       865.5 ±  0%       ~ (p=0.825 n=6)
ArrayDecode_Bool/n=10                 808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                808.0 ±  0%       808.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               820.0 ±  0%       820.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.789Ki ±  0%     1.789Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.799Ki ±  0%     1.799Ki ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=1000           9.598Ki ±  0%     9.603Ki ±  0%       ~ (p=0.281 n=6)
EmbeddedValDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ±  0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ±  0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.00 ±  0%       74.00 ±  1%       ~ (p=0.061 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ±  0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.360Ki ±  0%     4.360Ki ±  0%       ~ (p=0.729 n=6)
EnumEncode/symbols=3/index=0          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        17.00 ±  0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=99       19.00 ±  0%       19.00 ±  0%       ~ (p=1.000 n=6) ¹
MapTextUnmarshalerDecode/10           645.0 ±  0%       646.0 ±  0%       ~ (p=0.405 n=6)
MapTextUnmarshalerDecode/100        4.896Ki ±  0%     4.889Ki ±  0%       ~ (p=0.190 n=6)
MapTextUnmarshalerDecode/1000       96.80Ki ±  0%     96.79Ki ±  0%       ~ (p=1.000 n=6)
MapTextMarshalerEncode/10             344.0 ±  0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ±  0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.58Ki ±  1%     15.64Ki ±  6%       ~ (p=0.288 n=6)
MapTimeKeyEncode/10                   441.0 ±  0%       441.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTimeKeyEncode/100                2.511Ki ±  0%     2.511Ki ±  0%       ~ (p=0.656 n=6)
MapTimeKeyEncode/1000               32.11Ki ±  2%     32.11Ki ±  2%       ~ (p=1.000 n=6)
SuperheroDecode                       51.00 ±  0%       51.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroEncode                       113.0 ±  0%       113.0 ±  0%       ~ (p=1.000 n=6) ¹
PartialSuperheroDecode                9.000 ± 11%      10.000 ± 10%       ~ (p=0.242 n=6)
SuperheroGenericDecode              2.018Ki ±  0%     2.017Ki ±  0%       ~ (p=0.223 n=6)
SuperheroReadNext                   1.625Ki ±  0%     1.625Ki ±  0%       ~ (p=0.455 n=6)
SuperheroGenericEncode                82.00 ±  0%       82.00 ±  1%       ~ (p=1.000 n=6)
SuperheroWriteFlush                   0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.739Ki ±  0%     2.740Ki ±  0%       ~ (p=1.000 n=6)
MapDecode/n=50                      11.24Ki ±  0%     11.24Ki ±  0%       ~ (p=0.229 n=6)
MapDecode/n=200                     54.64Ki ±  0%     54.64Ki ±  0%       ~ (p=0.273 n=6)
MapGenericDecode/n=10               7.768Ki ±  0%     7.769Ki ±  0%       ~ (p=0.972 n=6)
MapGenericDecode/n=50               34.13Ki ±  0%     34.13Ki ±  0%       ~ (p=0.591 n=6)
MapGenericDecode/n=200              149.5Ki ±  0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                  3.183Ki ±  0%     3.185Ki ±  0%       ~ (p=0.078 n=6)
DecodeSlabSize/512                  2.684Ki ±  0%     2.685Ki ±  0%       ~ (p=0.197 n=6)
DecodeSlabSize/1024                 2.616Ki ±  0%     2.615Ki ±  0%       ~ (p=0.623 n=6)
DecodeSlabSize/4096                 2.620Ki ±  1%     2.619Ki ±  0%       ~ (p=0.911 n=6)
EncodeWriteBufSize/128                68.00 ±  4%       68.00 ±  4%       ~ (p=0.974 n=6)
EncodeWriteBufSize/512                54.00 ±  2%       52.50 ±  7%       ~ (p=0.141 n=6)
EncodeWriteBufSize/1024               52.00 ±  2%       51.00 ±  4%       ~ (p=0.067 n=6)
EncodeWriteBufSize/4096               13.50 ±  4%       13.50 ±  4%       ~ (p=1.000 n=6)
DecodeReadBufSize/128               4.133Ki ±  0%     4.135Ki ±  0%       ~ (p=0.032 n=6)
DecodeReadBufSize/512               3.966Ki ±  0%     3.966Ki ±  0%       ~ (p=0.121 n=6)
DecodeReadBufSize/1024              4.371Ki ±  0%     4.372Ki ±  1%       ~ (p=0.335 n=6)
DecodeReadBufSize/4096              7.340Ki ±  0%     7.340Ki ±  0%       ~ (p=0.987 n=6)
NullableUnionPtrDecode                0.000 ±  0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ±  0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ±  0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ± 50%       3.000 ± 33%       ~ (p=0.567 n=6)
RecursiveRecordDecode               1.562Ki ±  0%     1.562Ki ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   721.6Ki ±  0%     721.6Ki ±  0%       ~ (p=0.567 n=6)
LargeBlockDecode/long_array         784.1Ki ±  0%     784.1Ki ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/record_array       2.292Mi ±  0%     2.292Mi ±  0%       ~ (p=0.158 n=6)
LargeBlockDecode/generic_array      2.295Mi ±  0%     2.295Mi ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                4.565Mi ±  0%     4.565Mi ±  0%       ~ (p=0.896 n=6)
UnionConverterEncoderBuild/2        8.046Ki ±  0%     8.056Ki ±  0%       ~ (p=0.619 n=6)
UnionConverterEncoderBuild/32       8.141Ki ±  0%     8.121Ki ±  1%       ~ (p=0.310 n=6)
geomean                                           ²                  +0.45%               ²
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
MapTextMarshalerEncode/1000         1.004k ±  0%     1.004k ±  0%       ~ (p=1.000 n=6)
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
DecodeSlabSize/128                   26.00 ±  4%      26.00 ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/512                   6.000 ±  0%      6.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/1024                  3.000 ±  0%      3.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeSlabSize/4096                  1.000 ±  0%      1.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/128               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/512               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/1024              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
EncodeWriteBufSize/4096              0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128                29.00 ±  0%      29.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/512                11.00 ±  0%      11.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/1024               8.000 ±  0%      8.000 ± 12%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096               7.000 ± 14%      7.000 ± 14%       ~ (p=1.000 n=6)
NullableUnionPtrDecode               0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode             0.000 ±  0%      0.000 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveRecordDecode                100.0 ±  0%      100.0 ±  0%       ~ (p=1.000 n=6) ¹
RecursiveReadNext                   4.398k ±  0%     4.398k ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/long_array          2.000 ±  0%      2.000 ±  0%       ~ (p=1.000 n=6) ¹
LargeBlockDecode/record_array        53.00 ±  6%      51.50 ±  9%       ~ (p=0.249 n=6)
LargeBlockDecode/generic_array      100.0k ±  0%     100.0k ±  0%       ~ (p=1.000 n=6)
LargeBlockDecode/map                100.8k ±  0%     100.8k ±  0%       ~ (p=0.896 n=6)
UnionConverterEncoderBuild/2         201.5 ±  0%      202.0 ±  0%       ~ (p=0.545 n=6)
UnionConverterEncoderBuild/32        202.0 ±  0%      202.0 ±  0%       ~ (p=1.000 n=6)
geomean                                          ²                 -0.02%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
DeflateEncode                         1.504M ± 1%       1.512M ± 1%       ~ (p=0.240 n=6)
ZstdEncodeDecodeLowEntropyLong        103.4k ± 1%       103.7k ± 1%       ~ (p=0.485 n=6)
ZstdEncodeDecodeHighEntropyLong       67.89k ± 1%       67.35k ± 1%       ~ (p=0.394 n=6)
geomean                               219.4k            219.4k       -0.00%

                                │   base.txt   │               head.txt               │
                                │     B/op     │     B/op      vs base                │
DeflateEncode                     122.8Ki ± 0%   122.8Ki ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeLowEntropyLong    30.65Ki ± 6%   30.04Ki ± 6%       ~ (p=0.558 n=6)
ZstdEncodeDecodeHighEntropyLong   35.07Ki ± 2%   34.96Ki ± 2%       ~ (p=0.394 n=6)
geomean                           50.92Ki        50.53Ki       -0.77%
¹ all samples are equal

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
Crc64/64KB             853.0k ± 0%       853.1k ± 0%  +0.01% (p=0.009 n=6)
Crc64/4KB              53.36k ± 0%       53.36k ± 0%       ~ (p=0.859 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.699 n=6)
Sum/BigEndian          53.35k ± 0%       53.35k ± 0%       ~ (p=0.855 n=6)
Sum/LittleEndian       53.36k ± 0%       53.34k ± 0%       ~ (p=0.180 n=6)
geomean                70.45k            70.44k       -0.01%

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
