## Benchmark report

**Changes over 3%: 1 up, 0 down**

| Benchmark | Metric | Change |
|---|---|--:|
| `ZstdEncodeDecodeLowEntropyLong` | instructions/op | +3.11% |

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
ArrayEncode_Int32_1B/n=10               1.678k ± 1%       1.667k ± 2%       ~ (p=0.937 n=6)
ArrayEncode_Int32_1B/n=100              3.273k ± 0%       3.276k ± 0%       ~ (p=0.394 n=6)
ArrayEncode_Int32_1B/n=1000             21.92k ± 0%       21.88k ± 0%       ~ (p=0.310 n=6)
ArrayEncode_Int32_2B/n=10               1.738k ± 1%       1.755k ± 2%       ~ (p=1.000 n=6)
ArrayEncode_Int32_2B/n=100              3.927k ± 1%       3.932k ± 1%       ~ (p=0.818 n=6)
ArrayEncode_Int32_2B/n=1000             28.38k ± 0%       28.45k ± 0%       ~ (p=0.180 n=6)
ArrayEncode_Int32_Wide/n=10             2.054k ± 1%       2.061k ± 1%       ~ (p=0.394 n=6)
ArrayEncode_Int32_Wide/n=100            7.052k ± 0%       7.046k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int32_Wide/n=1000           59.48k ± 0%       59.43k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_1B/n=10               1.686k ± 3%       1.714k ± 3%       ~ (p=0.310 n=6)
ArrayEncode_Int64_1B/n=100              3.268k ± 0%       3.268k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_1B/n=1000             21.91k ± 0%       21.92k ± 0%       ~ (p=0.589 n=6)
ArrayEncode_Int64_2B/n=10               1.734k ± 1%       1.746k ± 1%       ~ (p=0.180 n=6)
ArrayEncode_Int64_2B/n=100              3.925k ± 0%       3.928k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_2B/n=1000             28.39k ± 0%       28.36k ± 0%       ~ (p=0.818 n=6)
ArrayEncode_Int64_Wide/n=10             2.493k ± 0%       2.504k ± 0%  +0.43% (p=0.009 n=6)
ArrayEncode_Int64_Wide/n=100            11.25k ± 0%       11.24k ± 0%       ~ (p=1.000 n=6)
ArrayEncode_Int64_Wide/n=1000           101.1k ± 0%       101.2k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_1B/n=10               2.729k ± 2%       2.744k ± 4%       ~ (p=0.221 n=6)
ArrayDecode_Int32_1B/n=100              5.140k ± 1%       5.114k ± 1%       ~ (p=0.132 n=6)
ArrayDecode_Int32_1B/n=1000             32.48k ± 0%       32.42k ± 0%       ~ (p=0.180 n=6)
ArrayDecode_Int32_2B/n=10               2.859k ± 1%       2.839k ± 2%       ~ (p=0.240 n=6)
ArrayDecode_Int32_2B/n=100              8.170k ± 0%       8.122k ± 0%  -0.58% (p=0.002 n=6)
ArrayDecode_Int32_2B/n=1000             68.36k ± 1%       68.25k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=10             3.126k ± 1%       3.126k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int32_Wide/n=100            11.72k ± 0%       11.69k ± 0%       ~ (p=0.065 n=6)
ArrayDecode_Int32_Wide/n=1000           108.7k ± 1%       108.5k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_1B/n=10               2.976k ± 1%       2.962k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_1B/n=100              5.423k ± 1%       5.450k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_1B/n=1000             33.26k ± 0%       33.27k ± 0%       ~ (p=0.699 n=6)
ArrayDecode_Int64_2B/n=10               2.962k ± 1%       2.970k ± 1%       ~ (p=0.558 n=6)
ArrayDecode_Int64_2B/n=100              8.299k ± 1%       8.264k ± 0%       ~ (p=0.132 n=6)
ArrayDecode_Int64_2B/n=1000             68.59k ± 1%       68.75k ± 1%       ~ (p=0.699 n=6)
ArrayDecode_Int64_Wide/n=10             3.931k ± 0%       3.919k ± 0%       ~ (p=0.093 n=6)
ArrayDecode_Int64_Wide/n=100            19.89k ± 0%       19.92k ± 0%       ~ (p=0.394 n=6)
ArrayDecode_Int64_Wide/n=1000           187.5k ± 0%       187.2k ± 0%       ~ (p=0.331 n=6)
ArrayDecode_Float32/n=10                2.384k ± 3%       2.405k ± 4%       ~ (p=0.310 n=6)
ArrayDecode_Float32/n=100               4.101k ± 1%       4.082k ± 3%       ~ (p=0.699 n=6)
ArrayDecode_Float32/n=1000              23.63k ± 1%       23.63k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Float64/n=10                2.442k ± 4%       2.477k ± 3%       ~ (p=0.180 n=6)
ArrayDecode_Float64/n=100               4.430k ± 1%       4.448k ± 2%       ~ (p=0.699 n=6)
ArrayDecode_Float64/n=1000              26.24k ± 1%       26.24k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=10                   2.709k ± 1%       2.685k ± 3%       ~ (p=0.065 n=6)
ArrayDecode_Bool/n=100                  6.504k ± 1%       6.512k ± 1%       ~ (p=0.937 n=6)
ArrayDecode_Bool/n=1000                 46.34k ± 1%       46.27k ± 1%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10                 4.586k ± 1%       4.576k ± 1%       ~ (p=0.818 n=6)
ArrayDecode_String/n=100                21.50k ± 1%       21.55k ± 0%       ~ (p=0.240 n=6)
ArrayDecode_String/n=1000               197.2k ± 1%       196.9k ± 0%       ~ (p=0.485 n=6)
EmbeddedValDecode                       1.419k ± 2%       1.427k ± 1%       ~ (p=0.180 n=6)
EmbeddedPtrDecode                       1.393k ± 3%       1.378k ± 3%       ~ (p=0.485 n=6)
EmbeddedValEncode                       1.273k ± 5%       1.271k ± 3%       ~ (p=1.000 n=6)
EmbeddedPtrEncode                       1.238k ± 1%       1.228k ± 2%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/10         5.059k ± 2%       5.038k ± 2%       ~ (p=0.485 n=6)
EnumArrayTextMarshalerEncode/100        36.90k ± 0%       36.90k ± 0%       ~ (p=0.937 n=6)
EnumArrayTextMarshalerEncode/1000       358.9k ± 0%       358.6k ± 0%       ~ (p=0.394 n=6)
EnumEncode/symbols=3/index=0            1.194k ± 6%       1.204k ± 8%       ~ (p=0.589 n=6)
EnumEncode/symbols=3/index=2            1.214k ± 8%       1.245k ± 6%       ~ (p=0.310 n=6)
EnumEncode/symbols=100/index=0          1.166k ± 3%       1.171k ± 4%       ~ (p=0.589 n=6)
EnumEncode/symbols=100/index=99         5.436k ± 0%       5.431k ± 1%       ~ (p=0.485 n=6)
MapTextUnmarshalerDecode/10             18.12k ± 3%       17.73k ± 1%  -2.12% (p=0.002 n=6)
MapTextUnmarshalerDecode/100            151.9k ± 4%       151.0k ± 1%       ~ (p=0.589 n=6)
MapTextUnmarshalerDecode/1000           1.935M ± 2%       1.925M ± 1%       ~ (p=0.394 n=6)
MapTextMarshalerEncode/10               8.819k ± 1%       8.846k ± 1%       ~ (p=0.240 n=6)
MapTextMarshalerEncode/100              64.49k ± 0%       64.64k ± 1%       ~ (p=0.093 n=6)
MapTextMarshalerEncode/1000             710.3k ± 0%       712.6k ± 0%       ~ (p=0.240 n=6)
MapTimeKeyEncode/10                     11.38k ± 1%       11.35k ± 2%       ~ (p=0.818 n=6)
MapTimeKeyEncode/100                    88.76k ± 0%       88.91k ± 0%       ~ (p=0.041 n=6)
MapTimeKeyEncode/1000                   887.4k ± 0%       887.9k ± 0%       ~ (p=0.394 n=6)
SuperheroDecode                         3.654k ± 3%       3.641k ± 1%       ~ (p=0.093 n=6)
SuperheroEncode                         3.212k ± 1%       3.206k ± 1%       ~ (p=0.699 n=6)
PartialSuperheroDecode                  1.660k ± 5%       1.663k ± 2%       ~ (p=0.615 n=6)
SuperheroGenericDecode                  41.12k ± 2%       41.36k ± 2%       ~ (p=0.818 n=6)
SuperheroGenericEncode                  5.103k ± 2%       5.129k ± 2%       ~ (p=0.937 n=6)
SuperheroWriteFlush                     2.790k ± 1%       2.782k ± 1%       ~ (p=0.818 n=6)
MapDecode/n=10                          40.71k ± 1%       40.67k ± 0%       ~ (p=0.937 n=6)
MapDecode/n=50                          177.5k ± 1%       178.7k ± 0%       ~ (p=0.026 n=6)
MapDecode/n=200                         791.2k ± 0%       791.8k ± 1%       ~ (p=0.485 n=6)
MapGenericDecode/n=10                   124.3k ± 1%       123.9k ± 2%       ~ (p=0.699 n=6)
MapGenericDecode/n=50                   566.9k ± 1%       565.8k ± 1%       ~ (p=0.699 n=6)
MapGenericDecode/n=200                  2.328M ± 1%       2.337M ± 1%       ~ (p=0.240 n=6)
DecodeSlabSize/128                      69.99k ± 1%       69.87k ± 1%       ~ (p=0.394 n=6)
DecodeSlabSize/512                      65.33k ± 0%       65.28k ± 0%       ~ (p=0.310 n=6)
DecodeSlabSize/1024                     64.90k ± 1%       64.68k ± 0%       ~ (p=0.310 n=6)
DecodeSlabSize/4096                     64.52k ± 0%       64.56k ± 1%       ~ (p=0.240 n=6)
EncodeWriteBufSize/128                  48.82k ± 0%       48.87k ± 0%       ~ (p=0.240 n=6)
EncodeWriteBufSize/512                  48.38k ± 0%       48.40k ± 0%       ~ (p=0.093 n=6)
EncodeWriteBufSize/1024                 48.40k ± 0%       48.40k ± 0%       ~ (p=0.937 n=6)
EncodeWriteBufSize/4096                 48.34k ± 0%       48.35k ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/128                   76.55k ± 1%       76.59k ± 0%       ~ (p=0.699 n=6)
DecodeReadBufSize/512                   69.10k ± 0%       69.18k ± 1%       ~ (p=0.485 n=6)
DecodeReadBufSize/1024                  67.77k ± 0%       67.82k ± 0%       ~ (p=1.000 n=6)
DecodeReadBufSize/4096                  67.78k ± 0%       67.81k ± 1%       ~ (p=1.000 n=6)
NullableUnionPtrDecode                  1.005k ± 7%       1.019k ± 3%       ~ (p=0.699 n=6)
NullableUnionSliceDecode                1.076k ± 4%       1.121k ± 8%       ~ (p=0.180 n=6)
SkipUnionRecordDecode                   1.603k ± 4%       1.603k ± 2%       ~ (p=0.372 n=6)
SkipRecursiveUnionDecode                3.935k ± 3%       3.959k ± 1%       ~ (p=0.558 n=6)
UnionConverterEncoderBuild/2            81.25k ± 1%       80.56k ± 1%       ~ (p=0.132 n=6)
UnionConverterEncoderBuild/32           84.00k ± 1%       83.69k ± 1%       ~ (p=0.818 n=6)
geomean                                 15.41k            15.42k       +0.08%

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
ArrayDecode_Int32_1B/n=10             696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=100            696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_1B/n=1000           724.0 ± 0%       724.0 ±  0%       ~ (p=0.864 n=6)
ArrayDecode_Int32_2B/n=10             696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=100            696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_2B/n=1000           749.0 ± 1%       749.0 ±  0%       ~ (p=0.900 n=6)
ArrayDecode_Int32_Wide/n=10           696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=100          696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int32_Wide/n=1000         769.0 ± 0%       768.5 ±  0%       ~ (p=0.374 n=6)
ArrayDecode_Int64_1B/n=10             696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=100            696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_1B/n=1000           753.0 ± 0%       752.5 ±  0%       ~ (p=0.472 n=6)
ArrayDecode_Int64_2B/n=10             696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=100            696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_2B/n=1000           802.0 ± 1%       804.0 ±  0%       ~ (p=0.879 n=6)
ArrayDecode_Int64_Wide/n=10           696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Int64_Wide/n=100          696.0 ± 0%       696.5 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_Int64_Wide/n=1000         924.0 ± 1%       922.0 ±  0%       ~ (p=0.102 n=6)
ArrayDecode_Float32/n=10              696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=100             696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float32/n=1000            721.0 ± 0%       721.0 ±  0%       ~ (p=0.688 n=6)
ArrayDecode_Float64/n=10              696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=100             696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Float64/n=1000            750.5 ± 0%       750.5 ±  0%       ~ (p=0.870 n=6)
ArrayDecode_Bool/n=10                 696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=100                696.0 ± 0%       696.0 ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_Bool/n=1000               708.0 ± 0%       708.0 ±  0%       ~ (p=1.000 n=6)
ArrayDecode_String/n=10             1.680Ki ± 0%     1.680Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=100            1.690Ki ± 0%     1.690Ki ±  0%       ~ (p=1.000 n=6) ¹
ArrayDecode_String/n=1000           9.571Ki ± 0%     9.560Ki ±  0%       ~ (p=0.610 n=6)
EmbeddedValDecode                     6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrDecode                     6.000 ± 0%       6.000 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedValEncode                     16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EmbeddedPtrEncode                     16.00 ± 0%       16.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/10       73.50 ± 1%       74.00 ±  1%       ~ (p=1.000 n=6)
EnumArrayTextMarshalerEncode/100      456.0 ± 0%       456.0 ±  0%       ~ (p=1.000 n=6) ¹
EnumArrayTextMarshalerEncode/1000   4.372Ki ± 0%     4.372Ki ±  0%       ~ (p=1.000 n=6)
EnumEncode/symbols=3/index=0          17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=3/index=2          17.00 ± 0%       17.00 ±  0%       ~ (p=1.000 n=6) ¹
EnumEncode/symbols=100/index=0        21.00 ± 5%       21.00 ±  5%       ~ (p=1.000 n=6)
EnumEncode/symbols=100/index=99       37.00 ± 8%       36.50 ± 10%       ~ (p=0.407 n=6)
MapTextUnmarshalerDecode/10           644.0 ± 0%       645.0 ±  0%       ~ (p=0.242 n=6)
MapTextUnmarshalerDecode/100        4.884Ki ± 0%     4.885Ki ±  0%       ~ (p=0.842 n=6)
MapTextUnmarshalerDecode/1000       96.79Ki ± 0%     96.79Ki ±  0%       ~ (p=0.455 n=6)
MapTextMarshalerEncode/10             344.0 ± 0%       344.0 ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/100          1.430Ki ± 0%     1.430Ki ±  0%       ~ (p=1.000 n=6) ¹
MapTextMarshalerEncode/1000         15.69Ki ± 0%     15.69Ki ±  1%       ~ (p=1.000 n=6)
MapTimeKeyEncode/10                   441.0 ± 0%       441.0 ±  0%       ~ (p=1.000 n=6)
MapTimeKeyEncode/100                2.510Ki ± 0%     2.510Ki ±  0%       ~ (p=0.900 n=6)
MapTimeKeyEncode/1000               31.82Ki ± 1%     32.11Ki ±  0%       ~ (p=0.182 n=6)
SuperheroDecode                       51.00 ± 2%       51.00 ±  0%       ~ (p=1.000 n=6)
SuperheroEncode                       114.0 ± 1%       114.0 ±  0%       ~ (p=1.000 n=6)
PartialSuperheroDecode                10.00 ± 0%       10.00 ±  0%       ~ (p=1.000 n=6) ¹
SuperheroGenericDecode              2.050Ki ± 0%     2.048Ki ±  0%       ~ (p=0.370 n=6)
SuperheroGenericEncode                84.00 ± 1%       83.00 ±  1%       ~ (p=0.567 n=6)
SuperheroWriteFlush                   0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
MapDecode/n=10                      2.739Ki ± 0%     2.739Ki ±  0%       ~ (p=0.396 n=6)
MapDecode/n=50                      11.24Ki ± 0%     11.24Ki ±  0%       ~ (p=0.632 n=6)
MapDecode/n=200                     54.62Ki ± 0%     54.64Ki ±  0%       ~ (p=1.000 n=6)
MapGenericDecode/n=10               7.770Ki ± 0%     7.775Ki ±  0%       ~ (p=0.028 n=6)
MapGenericDecode/n=50               34.14Ki ± 0%     34.14Ki ±  0%       ~ (p=0.136 n=6)
MapGenericDecode/n=200              149.5Ki ± 0%     149.5Ki ±  0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                  3.188Ki ± 0%     3.188Ki ±  0%       ~ (p=0.216 n=6)
DecodeSlabSize/512                  2.683Ki ± 0%     2.684Ki ±  0%       ~ (p=0.121 n=6)
DecodeSlabSize/1024                 2.616Ki ± 0%     2.613Ki ±  0%       ~ (p=0.102 n=6)
DecodeSlabSize/4096                 2.617Ki ± 0%     2.620Ki ±  0%       ~ (p=0.279 n=6)
EncodeWriteBufSize/128                85.00 ± 8%       86.00 ±  9%       ~ (p=0.610 n=6)
EncodeWriteBufSize/512                59.00 ± 2%       60.00 ±  5%       ~ (p=0.206 n=6)
EncodeWriteBufSize/1024               57.00 ± 4%       57.00 ±  5%       ~ (p=1.000 n=6)
EncodeWriteBufSize/4096               15.00 ± 0%       15.00 ±  0%       ~ (p=1.000 n=6) ¹
DecodeReadBufSize/128               4.030Ki ± 0%     4.030Ki ±  0%       ~ (p=1.000 n=6)
DecodeReadBufSize/512               3.856Ki ± 0%     3.857Ki ±  0%       ~ (p=0.242 n=6)
DecodeReadBufSize/1024              4.262Ki ± 0%     4.262Ki ±  0%       ~ (p=0.892 n=6)
DecodeReadBufSize/4096              7.231Ki ± 0%     7.231Ki ±  0%       ~ (p=0.952 n=6)
NullableUnionPtrDecode                0.000 ± 0%       0.000 ±  0%       ~ (p=1.000 n=6) ¹
NullableUnionSliceDecode              5.000 ± 0%       5.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipUnionRecordDecode                 2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
SkipRecursiveUnionDecode              2.000 ± 0%       2.000 ±  0%       ~ (p=1.000 n=6) ¹
UnionConverterEncoderBuild/2        7.827Ki ± 0%     7.854Ki ±  0%       ~ (p=0.180 n=6)
UnionConverterEncoderBuild/32       8.083Ki ± 0%     8.099Ki ±  1%       ~ (p=0.418 n=6)
geomean                                          ²                  +0.03%               ²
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
MapGenericDecode/n=200              3.040k ± 0%     3.040k ± 0%       ~ (p=1.000 n=6)
DecodeSlabSize/128                   26.00 ± 0%      26.00 ± 0%       ~ (p=1.000 n=6) ¹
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
UnionConverterEncoderBuild/2         200.0 ± 1%      200.0 ± 0%       ~ (p=1.000 n=6)
UnionConverterEncoderBuild/32        200.0 ± 0%      200.0 ± 0%       ~ (p=1.000 n=6) ¹
geomean                                         ²                +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

pkg: github.com/iskorotkov/avro/v2/ocf
                                │    base.txt     │               head.txt                │
                                │ instructions/op │ instructions/op  vs base              │
ZstdEncodeDecodeLowEntropyLong        101.2k ± 2%       104.4k ± 1%  +3.11% (p=0.002 n=6)
ZstdEncodeDecodeHighEntropyLong       67.75k ± 1%       67.42k ± 3%       ~ (p=0.394 n=6)
geomean                               82.81k            83.88k       +1.30%

                                │   base.txt   │              head.txt              │
                                │     B/op     │     B/op      vs base              │
ZstdEncodeDecodeLowEntropyLong    35.15Ki ± 7%   35.15Ki ± 7%       ~ (p=0.675 n=6)
ZstdEncodeDecodeHighEntropyLong   35.56Ki ± 1%   35.40Ki ± 3%       ~ (p=0.104 n=6)
geomean                           35.36Ki        35.27Ki       -0.23%

                                │  base.txt  │              head.txt              │
                                │ allocs/op  │ allocs/op   vs base                │
ZstdEncodeDecodeLowEntropyLong    2.000 ± 0%   2.000 ± 0%       ~ (p=1.000 n=6) ¹
ZstdEncodeDecodeHighEntropyLong   3.000 ± 0%   3.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                           2.449        2.449       +0.00%
¹ all samples are equal

pkg: github.com/iskorotkov/avro/v2/pkg/crc64
                 │    base.txt     │               head.txt                │
                 │ instructions/op │ instructions/op  vs base              │
Crc64/64KB             853.2k ± 0%       853.1k ± 0%       ~ (p=0.818 n=6)
Crc64/4KB              53.37k ± 0%       53.36k ± 0%       ~ (p=0.416 n=6)
Crc64/1KB              13.39k ± 0%       13.39k ± 0%       ~ (p=0.558 n=6)
Sum/BigEndian          53.36k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
Sum/LittleEndian       53.35k ± 0%       53.36k ± 0%       ~ (p=0.589 n=6)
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
```

</details>

> Instruction counts don't depend on the machine's load, but can't show slower use of memory.
> To measure time, run this workflow by hand with **timing** on.
